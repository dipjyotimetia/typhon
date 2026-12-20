package ws

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
)

// Regression (round 2, finding 6): WebSocket failures get the classes and
// codes the http and grpc adapters use, not the catch-all "error": a
// refused connection is transport, an upgrade answered 503 is
// http_status 503 with its Retry-After, and a close frame is closed with
// its close code, also when the next send finds the connection closed.
func TestFailureClassesAndCodes(t *testing.T) {
	ctx := context.Background()
	a := New()
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	defer a.Shutdown(ctx)

	// Refused: nothing listens.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	for _, kind := range []string{KindConnect, KindOneShot} {
		out := wsExec(t, a, ctx, "r", kind, map[string]any{"url": "ws://" + addr + "/", "message": "x"})
		if out.GetErrorClass() != "transport" || out.GetNativeCode() != 0 {
			t.Fatalf("%s refused: %s %s %d %s", kind, out.GetStatus(), out.GetErrorClass(), out.GetNativeCode(), out.GetErrorMessage())
		}
	}

	// Upgrade refused with 503 and a Retry-After.
	busy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer busy.Close()
	for _, kind := range []string{KindConnect, KindOneShot} {
		out := wsExec(t, a, ctx, "b", kind, map[string]any{"url": busy.URL, "message": "x"})
		if out.GetErrorClass() != "http_status" || out.GetNativeCode() != 503 || out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR {
			t.Fatalf("%s 503: %s %s %d %s", kind, out.GetStatus(), out.GetErrorClass(), out.GetNativeCode(), out.GetErrorMessage())
		}
		if got := out.GetPhasesNano()["retry_after"]; got != int64(7*time.Second) {
			t.Fatalf("%s retry_after %d", kind, got)
		}
		if _, ok := out.GetPhasesNano()["connect"]; !ok {
			t.Fatalf("%s lost the handshake phases: %v", kind, out.GetPhasesNano())
		}
	}

	// The server restarts (1012) after the first message, and closes
	// with 1011 on "crash".
	restart := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		_, msg, err := c.Read(ctx)
		if err != nil {
			return
		}
		if string(msg) == "crash" {
			_ = c.Close(websocket.StatusInternalError, "boom")
			return
		}
		_ = c.Close(websocket.StatusServiceRestart, "restarting")
	}))
	defer restart.Close()
	url := "ws" + strings.TrimPrefix(restart.URL, "http")

	mustOK(t, wsExec(t, a, ctx, "c", KindConnect, map[string]any{"url": url}))
	mustOK(t, wsExec(t, a, ctx, "c", KindSend, map[string]any{"message": "hi"}))
	s := a.session("c", "")
	select {
	case <-s.done:
	case <-time.After(5 * time.Second):
		t.Fatal("reader did not see the close")
	}
	out := wsExec(t, a, ctx, "c", KindSend, map[string]any{"message": "again"})
	if out.GetErrorClass() != "closed" || out.GetNativeCode() != 1012 {
		t.Fatalf("send after 1012: %s %s %d %s", out.GetStatus(), out.GetErrorClass(), out.GetNativeCode(), out.GetErrorMessage())
	}
	out = wsExec(t, a, ctx, "c", KindReceive, map[string]any{})
	if out.GetErrorClass() != "closed" || out.GetNativeCode() != 1012 {
		t.Fatalf("receive after 1012: %s %d", out.GetErrorClass(), out.GetNativeCode())
	}

	mustOK(t, wsExec(t, a, ctx, "d", KindConnect, map[string]any{"url": url}))
	mustOK(t, wsExec(t, a, ctx, "d", KindSend, map[string]any{"message": "crash"}))
	out = wsExec(t, a, ctx, "d", KindReceive, map[string]any{})
	if out.GetErrorClass() != "closed" || out.GetNativeCode() != 1011 {
		t.Fatalf("receive 1011: %s %d", out.GetErrorClass(), out.GetNativeCode())
	}

	// One-shot: the reply read meets the close frame.
	out = wsExec(t, a, ctx, "e", KindOneShot, map[string]any{"url": url, "message": "crash"})
	if out.GetErrorClass() != "closed" || out.GetNativeCode() != 1011 {
		t.Fatalf("one-shot 1011: %s %d %s", out.GetErrorClass(), out.GetNativeCode(), out.GetErrorMessage())
	}
}
