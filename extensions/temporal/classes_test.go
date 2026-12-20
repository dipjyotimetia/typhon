package temporal

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
)

// Regression (round 2, finding 6): a 503 or 429 from the Temporal HTTP API
// is classed http_status with its status and Retry-After, and a refused
// connection is transport, instead of "error" with no code.
func TestHTTPFailureClasses(t *testing.T) {
	for _, code := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "2")
			http.Error(w, `{"message":"busy"}`, code)
		}))
		a := New(&HTTPClient{BaseURL: srv.URL, Namespace: "n", TaskQueue: "q"})
		out, err := a.Execute(context.Background(), "s", &adapterv1.Operation{Kind: "start_workflow", Payload: []byte(`{"workflow":"W"}`)})
		if err != nil {
			t.Fatal(err)
		}
		if out.GetErrorClass() != "http_status" || out.GetNativeCode() != int32(code) || out.GetPhasesNano()["retry_after"] != int64(2*time.Second) {
			t.Fatalf("%d: %s %d %v", code, out.GetErrorClass(), out.GetNativeCode(), out.GetPhasesNano())
		}
		if _, ok := out.GetPhasesNano()["waiting"]; !ok {
			t.Fatalf("lost the request phases: %v", out.GetPhasesNano())
		}
		srv.Close()
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	a := New(&HTTPClient{BaseURL: "http://" + addr, Namespace: "n", TaskQueue: "q"})
	out, _ := a.Execute(context.Background(), "s", &adapterv1.Operation{Kind: "start_workflow", Payload: []byte(`{"workflow":"W"}`)})
	if out.GetErrorClass() != "transport" || out.GetNativeCode() != 0 {
		t.Fatalf("refused: %s %d %s", out.GetErrorClass(), out.GetNativeCode(), out.GetErrorMessage())
	}
}
