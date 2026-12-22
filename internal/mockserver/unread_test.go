package mockserver_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/adapters/grpcstream"
	"github.com/dipjyotimetia/typhon/internal/adapters/ws"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/mockserver"
)

func startMock(t *testing.T, cfg mockserver.Config) *mockserver.Server {
	t.Helper()
	cfg.Listen = mockserver.Listen{HTTP: "127.0.0.1:0", GRPC: "127.0.0.1:0"}
	s, err := mockserver.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

type executor interface {
	Execute(context.Context, string, *adapterv1.Operation) (*adapterv1.Outcome, error)
}

// call runs one op and returns what it counted.
func call(t *testing.T, a executor, session, kind string, payload map[string]any) (*adapterv1.Outcome, *opmeta.Op) {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	op := &opmeta.Op{}
	out, err := a.Execute(opmeta.With(ctx, op), session, &adapterv1.Operation{Kind: kind, Payload: raw})
	if err != nil {
		t.Error(err)
		return &adapterv1.Outcome{}, op
	}
	return out, op
}

func inParallel(n int, f func(i int)) {
	var wg sync.WaitGroup
	var next atomic.Int64
	for range 16 {
		wg.Go(func() {
			for i := int(next.Add(1)); i <= n; i = int(next.Add(1)) {
				f(i)
			}
		})
	}
	wg.Wait()
}

func settle(t *testing.T, s *mockserver.Server) mockserver.Snapshot {
	t.Helper()
	time.Sleep(100 * time.Millisecond) // handlers whose client is gone still record
	return s.Snapshot()
}

// The one frame of 17,909 the round-3 mixed run could not account for: a
// frame the client wrote as the server's reset was on its way is dropped
// by the server's gRPC library, and the handler never sees it. The frames
// missing at the server are exactly those the client counted unconfirmed
// less those the server read without answering.
func TestTalkFramesUnreadAtAReset(t *testing.T) {
	fixed := func(d time.Duration) mockserver.Latency {
		return mockserver.Latency{Kind: "fixed", Fixed: mockserver.Duration(d)}
	}
	for _, mode := range []string{"bidi", "client"} {
		t.Run(mode, func(t *testing.T) {
			s := startMock(t, mockserver.Config{Seed: 3, Endpoints: map[string]mockserver.Endpoint{mockserver.EPGRPCTalk: {
				Latency: fixed(0),
				Errors:  []mockserver.ErrorSpec{{Rate: 0.3, Kind: "reset"}, {Rate: 0.1, Kind: "status", Code: "UNAVAILABLE"}},
			}}})
			a := grpcstream.New()
			defer a.Shutdown(context.Background())
			var sent, recv, unconfirmed atomic.Int64
			inParallel(3000, func(i int) {
				_, op := call(t, a, fmt.Sprint(i), "bidi", map[string]any{"target": s.GRPCAddr, "mode": mode, "messages": []string{"a", "b", "c", "d"}})
				n, r := op.Messages()
				sent.Add(n)
				recv.Add(r)
				unconfirmed.Add(op.Unconfirmed())
			})
			ep := settle(t, s).Endpoints[mockserver.EPGRPCTalk]
			lost := sent.Load() - ep.Count
			t.Logf("client sent %d, server read %d: %d unread; %d unconfirmed, %d read and not answered", sent.Load(), ep.Count, lost, unconfirmed.Load(), *ep.Unanswered)
			if answered := ep.Count - *ep.Unanswered; answered != recv.Load() {
				t.Errorf("the server answered %d frames, the client read %d", answered, recv.Load())
			}
			if lost != unconfirmed.Load()-*ep.Unanswered {
				t.Errorf("%d frames unread, %d unconfirmed less %d unanswered", lost, unconfirmed.Load(), *ep.Unanswered)
			}
			if lost <= 0 {
				t.Error("no frame crossed a reset: the test shows nothing")
			}
		})
	}
}

// Every frame the Feed sent before a scripted reset or error reaches the
// client: the status follows the frames on the same stream.
func TestFeedFramesAllArriveBeforeAReset(t *testing.T) {
	s := startMock(t, mockserver.Config{Seed: 3, Endpoints: map[string]mockserver.Endpoint{mockserver.EPGRPCFeed: {
		Latency: mockserver.Latency{Kind: "fixed"},
		Errors:  []mockserver.ErrorSpec{{Rate: 0.05, Kind: "reset"}, {Rate: 0.02, Kind: "status", Code: "UNAVAILABLE"}},
	}}})
	a := grpcstream.New()
	defer a.Shutdown(context.Background())
	var recv atomic.Int64
	inParallel(2000, func(i int) {
		_, op := call(t, a, fmt.Sprint(i), "bidi", map[string]any{"target": s.GRPCAddr, "method": mockserver.FeedMethod, "mode": "server", "messages": []string{`{"frames":20}`}})
		_, r := op.Messages()
		recv.Add(r)
	})
	f := settle(t, s).Feeds
	t.Logf("feeds %+v, client read %d frames", *f, recv.Load())
	if f.Failed == 0 || f.Frames != recv.Load() {
		t.Errorf("the server sent %d frames (%d streams failed), the client read %d", f.Frames, f.Failed, recv.Load())
	}
}

// A chat message that crosses the server's close is discarded unread: the
// client waits for its reply, sees the close, and counts one request the
// server does not.
func TestChatMessagesUnreadAtAClose(t *testing.T) {
	s := startMock(t, mockserver.Config{Seed: 3,
		WS: &mockserver.WSConn{MaxSession: &mockserver.Latency{Kind: "uniform", Min: mockserver.Duration(5 * time.Millisecond), Max: mockserver.Duration(15 * time.Millisecond)}},
		Endpoints: map[string]mockserver.Endpoint{
			mockserver.EPWSConnect: {Latency: mockserver.Latency{Kind: "fixed"}},
			mockserver.EPWSMessage: {Latency: mockserver.Latency{Kind: "fixed"}, Errors: []mockserver.ErrorSpec{{Rate: 0.002, Kind: "close", Code: "1011"}}},
		}})
	a := ws.New()
	defer a.Shutdown(context.Background())
	var asked, unconfirmed atomic.Int64
	inParallel(1500, func(i int) {
		key := fmt.Sprint(i)
		if out, _ := call(t, a, key, ws.KindConnect, map[string]any{"url": "ws://" + s.HTTPAddr + "/ws/chat"}); out.Status != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
			t.Errorf("connect: %s", out.ErrorMessage)
			return
		}
		for {
			if out, _ := call(t, a, key, ws.KindSend, map[string]any{"message": "hi"}); out.Status != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
				break
			}
			out, op := call(t, a, key, ws.KindReceive, map[string]any{"match": "ack"})
			asked.Add(1)
			unconfirmed.Add(op.Unconfirmed())
			if out.Status != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
				break
			}
		}
		_ = a.CloseSession(context.Background(), key)
	})
	ep := settle(t, s).Endpoints[mockserver.EPWSMessage]
	lost := asked.Load() - ep.Count
	t.Logf("client waited on %d messages, server read %d: %d unread; %d unconfirmed, %d read and not answered", asked.Load(), ep.Count, lost, unconfirmed.Load(), *ep.Unanswered)
	if lost < 0 || lost > unconfirmed.Load()-*ep.Unanswered {
		t.Errorf("%d messages unread, %d unconfirmed less %d unanswered", lost, unconfirmed.Load(), *ep.Unanswered)
	}
	if lost == 0 {
		t.Error("no message crossed a close: the test shows nothing")
	}
}
