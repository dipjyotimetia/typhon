package httpadapter

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// Regression (round 2, finding 11): a 429 or 503's Retry-After hint is
// reported as the retry_after phase; other responses report none.
func TestRetryAfterPhase(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/429":
			w.Header().Set("Retry-After", "4")
			w.WriteHeader(http.StatusTooManyRequests)
		case "/503":
			w.Header().Set("Retry-After", time.Now().Add(time.Hour).UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/500":
			w.Header().Set("Retry-After", "4")
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusTooManyRequests)
		}
	}))
	t.Cleanup(srv.Close)
	a := New()
	prep(t, a, map[string]string{"allow_hosts": "127.0.0.1"})
	out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL + "/429"})
	if out.GetNativeCode() != 429 || out.GetErrorClass() != "http_status" || out.GetPhasesNano()["retry_after"] != int64(4*time.Second) {
		t.Fatalf("429: %d %s %v", out.GetNativeCode(), out.GetErrorClass(), out.GetPhasesNano())
	}
	out = mustExec(t, a, "", "get", map[string]any{"url": srv.URL + "/503"})
	if got := time.Duration(out.GetPhasesNano()["retry_after"]); got < 59*time.Minute || got > time.Hour {
		t.Fatalf("503 date: %v", got)
	}
	for _, p := range []string{"/500", "/none"} {
		if _, ok := mustExec(t, a, "", "get", map[string]any{"url": srv.URL + p}).GetPhasesNano()["retry_after"]; ok {
			t.Fatalf("%s reported retry_after", p)
		}
	}
}
