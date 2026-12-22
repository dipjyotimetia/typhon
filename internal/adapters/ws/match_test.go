package ws

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
)

// Regression (round 2, finding 7): match takes a list of alternatives, and
// a message matching failOn ends the receive at once as error_frame
// instead of waiting out the timeout as a timeout.
func TestReceiveMatchAnyAndFailOn(t *testing.T) {
	srv := &sessionServer{}
	hs := httptest.NewServer(srv.handler())
	defer hs.Close()
	ctx := context.Background()
	a := New()
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	defer a.Shutdown(ctx)
	mustOK(t, wsExec(t, a, ctx, "vu", KindConnect, map[string]any{"url": "ws" + strings.TrimPrefix(hs.URL, "http")}))

	// Any of a list; the old single string still works.
	mustOK(t, wsExec(t, a, ctx, "vu", KindSend, map[string]any{"message": "pong"}))
	if c := mustOK(t, wsExec(t, a, ctx, "vu", KindReceive, map[string]any{"match": []string{"ack", "pong"}})); c.Body != "pong" {
		t.Fatalf("list match %+v", c)
	}
	mustOK(t, wsExec(t, a, ctx, "vu", KindSend, map[string]any{"message": "ack 1"}))
	if c := mustOK(t, wsExec(t, a, ctx, "vu", KindReceive, map[string]any{"match": "ack"})); c.Body != "ack 1" {
		t.Fatalf("string match %+v", c)
	}

	// An error frame fails the op at once, with its body captured.
	tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	mustOK(t, wsExec(t, a, ctx, "vu", KindSend, map[string]any{"message": `{"type":"error","code":"busy"}`}))
	start := time.Now()
	out := wsExec(t, a, tctx, "vu", KindReceive, map[string]any{"match": "ack", "failOn": []string{"nack", `"type":"error"`}})
	if time.Since(start) > time.Second {
		t.Fatalf("error frame waited %v", time.Since(start))
	}
	if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR || out.GetErrorClass() != "error_frame" {
		t.Fatalf("got %s %s %s", out.GetStatus(), out.GetErrorClass(), out.GetErrorMessage())
	}
	if !strings.Contains(out.GetErrorMessage(), `"code":"busy"`) {
		t.Fatalf("message %q", out.GetErrorMessage())
	}
	var c captured
	if err := json.Unmarshal(out.GetCapturesJson(), &c); err != nil || !strings.Contains(c.Body, "busy") {
		t.Fatalf("captures %s", out.GetCapturesJson())
	}
	if ph := out.GetPhasesNano(); ph["receiving"] != 0 {
		t.Fatalf("an error frame is one message, nothing to receive after it: %v", ph)
	}

	// failOn as a single string; a frame that is neither is dropped.
	mustOK(t, wsExec(t, a, ctx, "vu", KindSend, map[string]any{"message": "burst"}))
	out = wsExec(t, a, tctx, "vu", KindReceive, map[string]any{"match": "nothing", "failOn": "done"})
	if out.GetErrorClass() != "error_frame" {
		t.Fatalf("single failOn: %s %s", out.GetErrorClass(), out.GetErrorMessage())
	}

	// A bad shape is rejected, not run.
	if out := wsExec(t, a, ctx, "vu", KindReceive, map[string]any{"match": 3}); out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
		t.Fatalf("bad match: %s", out.GetStatus())
	}
}

func TestPatternsJSON(t *testing.T) {
	for raw, want := range map[string]int{`"a"`: 1, `""`: 0, `["a","","b"]`: 2, `[]`: 0, `null`: 0} {
		var p patterns
		if err := json.Unmarshal([]byte(raw), &p); err != nil || len(p) != want {
			t.Fatalf("%s: %v %v", raw, p, err)
		}
	}
	var p patterns
	if err := json.Unmarshal([]byte(`3`), &p); err == nil {
		t.Fatal("number accepted")
	}
	if clip("héllo", 2) != "h..." {
		t.Fatalf("clip %q", clip("héllo", 2))
	}
}

// ws_send and ws_receive report their messages, dropped ones included, as
// the run's messages.sent and messages.received.
func TestMessageCounts(t *testing.T) {
	srv := &sessionServer{}
	hs := httptest.NewServer(srv.handler())
	defer hs.Close()
	ctx := context.Background()
	a := New()
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	defer a.Shutdown(ctx)
	mustOK(t, wsExec(t, a, ctx, "vu", KindConnect, map[string]any{"url": "ws" + strings.TrimPrefix(hs.URL, "http")}))
	meta := &opmeta.Op{}
	mustOK(t, wsExec(t, a, opmeta.With(ctx, meta), "vu", KindSend, map[string]any{"message": "burst"}))
	if s, r := meta.Messages(); s != 1 || r != 0 {
		t.Fatalf("send %d/%d", s, r)
	}
	meta = &opmeta.Op{}
	mustOK(t, wsExec(t, a, opmeta.With(ctx, meta), "vu", KindReceive, map[string]any{"match": "done"}))
	if s, r := meta.Messages(); s != 0 || r != 3 {
		t.Fatalf("receive %d/%d", s, r)
	}
}

// A receive that fails after dropping messages it did not match, with no
// failOn, says so: one of them may have been the server's error reply.
func TestUnrecognisedReply(t *testing.T) {
	srv := &sessionServer{}
	hs := httptest.NewServer(srv.handler())
	defer hs.Close()
	ctx := context.Background()
	a := New()
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	defer a.Shutdown(ctx)
	mustOK(t, wsExec(t, a, ctx, "vu", KindConnect, map[string]any{"url": "ws" + strings.TrimPrefix(hs.URL, "http")}))
	receive := func(payload map[string]any) bool {
		meta := &opmeta.Op{}
		tctx, cancel := context.WithTimeout(opmeta.With(ctx, meta), 200*time.Millisecond)
		defer cancel()
		wsExec(t, a, tctx, "vu", KindReceive, payload)
		return meta.Unrecognised()
	}
	for _, tc := range []struct {
		name    string
		payload map[string]any
		want    bool
	}{
		{"no failOn", map[string]any{"match": "nothing"}, true},
		{"nothing was dropped", map[string]any{"match": "nothing"}, false},
		{"failOn matched none", map[string]any{"match": "nothing", "failOn": "no"}, false},
		{"it matched", map[string]any{"match": "done"}, false},
	} {
		if tc.name != "nothing was dropped" {
			mustOK(t, wsExec(t, a, ctx, "vu", KindSend, map[string]any{"message": "burst"}))
		}
		if got := receive(tc.payload); got != tc.want {
			t.Errorf("%s: %v", tc.name, got)
		}
	}
}

// A message is unconfirmed when its session closed before anything came
// back. One answered with a frame that match drops was read.
func TestAnsweredMessageIsNotUnconfirmed(t *testing.T) {
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		if _, msg, err := c.Read(r.Context()); err == nil && string(msg) == "answer" {
			_ = c.Write(r.Context(), websocket.MessageText, []byte(`{"type":"error"}`))
		}
		_ = c.Close(websocket.StatusInternalError, "")
	}))
	defer hs.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a := New()
	defer a.Shutdown(ctx)
	for msg, want := range map[string]int64{"answer": 0, "drop": 1} {
		mustOK(t, wsExec(t, a, ctx, msg, KindConnect, map[string]any{"url": "ws" + strings.TrimPrefix(hs.URL, "http")}))
		mustOK(t, wsExec(t, a, ctx, msg, KindSend, map[string]any{"message": msg}))
		meta := &opmeta.Op{}
		out := wsExec(t, a, opmeta.With(ctx, meta), msg, KindReceive, map[string]any{"match": "ack"})
		if out.GetErrorClass() != opmeta.ClassClosed || meta.Unconfirmed() != want {
			t.Errorf("%s: %s, %d unconfirmed, want %d", msg, out.GetErrorClass(), meta.Unconfirmed(), want)
		}
	}
}
