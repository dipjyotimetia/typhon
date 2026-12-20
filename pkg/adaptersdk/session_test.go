package adaptersdk_test

import (
	"context"
	"errors"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	sdk "github.com/dipjyotimetia/typhon/pkg/adaptersdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestServeRejectsMissingArguments(t *testing.T) {
	lis := bufconn.Listen(1024)
	t.Cleanup(func() { _ = lis.Close() })
	tests := []struct {
		name string
		ctx  context.Context
		lis  *bufconn.Listener
		h    sdk.Handler
	}{
		{name: "nil context", lis: lis, h: echoHandler{}},
		{name: "nil listener", ctx: t.Context(), h: echoHandler{}},
		{name: "nil handler", ctx: t.Context(), lis: lis},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var err error
			if tt.lis == nil {
				err = sdk.Serve(tt.ctx, nil, tt.h)
			} else {
				err = sdk.Serve(tt.ctx, tt.lis, tt.h)
			}
			if err == nil {
				t.Fatal("Serve accepted a missing argument")
			}
		})
	}
}

type failingShutdown struct{ echoHandler }

func (failingShutdown) Shutdown(context.Context, *adapterv1.ShutdownRequest) (*adapterv1.ShutdownResponse, error) {
	return nil, errors.New("shutdown failed")
}

func TestServeJoinsShutdownError(t *testing.T) {
	lis := bufconn.Listen(1024)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := sdk.Serve(ctx, lis, failingShutdown{})
	if !errors.Is(err, context.Canceled) || err.Error() != "context canceled; shutdown: shutdown failed" {
		t.Fatalf("Serve = %v", err)
	}
}

func TestSessionsAndSubscribe(t *testing.T) {
	conn := serveBuf(t, echoHandler{})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cli := adapterv1.NewAdapterServiceClient(conn)

	stream, err := cli.ManageSessions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	send := func(c *adapterv1.ManageSessionsRequest) {
		t.Helper()
		if err := stream.Send(c); err != nil {
			t.Fatal(err)
		}
	}
	send(&adapterv1.ManageSessionsRequest{Command: &adapterv1.ManageSessionsRequest_Open{Open: &adapterv1.SessionOpen{SessionKey: "k1"}}})
	ev, err := stream.Recv()
	if err != nil || ev.GetReady().GetSessionKey() != "k1" {
		t.Fatalf("open: %v %v", ev, err)
	}
	send(&adapterv1.ManageSessionsRequest{Command: &adapterv1.ManageSessionsRequest_Ping{Ping: &adapterv1.SessionPing{SendTimeUnixNano: 1234}}})
	ev, err = stream.Recv()
	if err != nil || ev.GetPong() == nil || ev.GetPong().GetPingSendTimeUnixNano() != 1234 {
		t.Fatalf("ping: %v %v", ev, err)
	}
	send(&adapterv1.ManageSessionsRequest{Command: &adapterv1.ManageSessionsRequest_Close{Close: &adapterv1.SessionClose{SessionKey: "k1"}}})
	if _, err := stream.Recv(); err == nil {
		t.Fatal("stream still open after close")
	}

	sub, err := cli.Subscribe(ctx, &adapterv1.SubscribeRequest{Channel: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sub.Recv(); status.Code(err) != codes.Unimplemented {
		t.Fatalf("subscribe = %v, want Unimplemented", err)
	}
}

// Ops queued without credit are answered CANCELLED when a cancel frame
// names them, without ever reaching the handler.
func TestCancelDropsQueuedOps(t *testing.T) {
	tests := []struct {
		name      string
		cancel    *adapterv1.Cancel
		wantIDs   []uint64
		remaining int
	}{
		{name: "by id", cancel: &adapterv1.Cancel{Target: &adapterv1.Cancel_OpId{OpId: 2}}, wantIDs: []uint64{2}},
		{name: "by bound", cancel: &adapterv1.Cancel{Target: &adapterv1.Cancel_UpToOpId{UpToOpId: 2}}, wantIDs: []uint64{1, 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := serveBuf(t, blockHandler{})
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			stream, err := adapterv1.NewAdapterServiceClient(conn).Execute(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for id := uint64(1); id <= 3; id++ {
				if err := stream.Send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Operation{Operation: &adapterv1.Operation{OpId: id, Kind: "echo"}}}); err != nil {
					t.Fatal(err)
				}
			}
			if err := stream.Send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Cancel{Cancel: tt.cancel}}); err != nil {
				t.Fatal(err)
			}
			got := map[uint64]bool{}
			for len(got) < len(tt.wantIDs) {
				fr, err := stream.Recv()
				if err != nil {
					t.Fatal(err)
				}
				out := fr.GetOutcome()
				if out == nil {
					continue
				}
				if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED {
					t.Fatalf("op %d status %s", out.GetOpId(), out.GetStatus())
				}
				got[out.GetOpId()] = true
			}
			for _, id := range tt.wantIDs {
				if !got[id] {
					t.Fatalf("op %d not cancelled; got %v", id, got)
				}
			}
			_ = stream.CloseSend()
		})
	}
}
