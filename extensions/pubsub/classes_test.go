package pubsub

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
)

// Regression (round 2, finding 6): a 429 or 503 from Pub/Sub is classed
// http_status with the status as the native code and Retry-After as the
// retry_after phase, and a refused connection is transport, as the http
// adapter classes them, instead of "error" with no code.
func TestHTTPFailureClasses(t *testing.T) {
	for _, code := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "3")
			http.Error(w, `{"error":{"message":"slow down"}}`, code)
		}))
		a := New()
		a.SetBackend(&GCPBackend{Project: "p", Endpoint: srv.URL})
		for _, kind := range []string{"publish", "pull"} {
			out, err := a.Execute(context.Background(), "s", &adapterv1.Operation{Kind: kind, Payload: []byte(`{"topic":"t","group":"g","body":"x"}`)})
			if err != nil {
				t.Fatal(err)
			}
			if out.GetErrorClass() != "http_status" || out.GetNativeCode() != int32(code) || out.GetPhasesNano()["retry_after"] != int64(3*time.Second) {
				t.Fatalf("%d %s: %s %d %v", code, kind, out.GetErrorClass(), out.GetNativeCode(), out.GetPhasesNano())
			}
		}
		srv.Close()
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	a := New()
	a.SetBackend(&GCPBackend{Project: "p", Endpoint: "http://" + addr})
	out, _ := a.Execute(context.Background(), "s", &adapterv1.Operation{Kind: "publish", Payload: []byte(`{"topic":"t","body":"x"}`)})
	if out.GetErrorClass() != "transport" || out.GetNativeCode() != 0 {
		t.Fatalf("refused: %s %d %s", out.GetErrorClass(), out.GetNativeCode(), out.GetErrorMessage())
	}
}
