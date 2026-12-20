package httpadapter

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
)

// failingServer answers the first request on each connection and fails the
// second one after reading it: reset sends a TCP RST, otherwise it holds
// the request briefly and closes (a hang that ends in a close). It counts
// every request it reads, which is what the target would count.
type failingServer struct {
	ln       net.Listener
	reset    bool
	requests atomic.Int64
	mu       sync.Mutex
	keys     []string
}

func newFailingServer(t *testing.T, reset bool) *failingServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &failingServer{ln: ln, reset: reset}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serve(c)
		}
	}()
	return s
}

func (s *failingServer) serve(c net.Conn) {
	defer c.Close()
	br := bufio.NewReader(c)
	for n := 0; ; n++ {
		req, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, req.Body)
		s.requests.Add(1)
		s.mu.Lock()
		s.keys = append(s.keys, req.Header.Get("Idempotency-Key"))
		s.mu.Unlock()
		if n == 1 {
			if s.reset {
				_ = c.(*net.TCPConn).SetLinger(0)
			} else {
				time.Sleep(20 * time.Millisecond)
			}
			return
		}
		_, _ = io.WriteString(c, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
	}
}

func execCtx(t *testing.T, a *Adapter, ctx context.Context, kind string, payload map[string]any) *adapterv1.Outcome {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	out, err := a.Execute(ctx, "", &adapterv1.Operation{OpId: 1, Kind: kind, Payload: raw})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// Regression (campaign R1, finding 2): a request that fails on a reused
// connection before the response is an error of class transport, and is
// not resent: before, the run's Idempotency-Key made net/http resend even
// POSTs, so the target counted requests that Typhon reported once, as
// successes.
func TestResetOnReusedConnectionIsReportedNotResent(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reset bool
		kind  string
		body  string
		hdr   string
	}{
		{"post reset", true, "post", `{"sku":1}`, ""},
		{"post hang then close", false, "post", `{"sku":1}`, ""},
		{"post with its own key", true, "post", `{"sku":1}`, "Idempotency-Key"},
		{"post with X-Idempotency-Key", true, "post", `{"sku":1}`, "X-Idempotency-Key"},
		{"empty post", true, "post", "", ""},
		{"get reset", true, "get", "", ""},
		{"get hang then close", false, "get", "", ""},
		{"options reset", true, "request", "", "OPTIONS"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newFailingServer(t, tc.reset)
			a := New()
			prep(t, a, map[string]string{"allow_hosts": "127.0.0.1"})
			url := "http://" + srv.ln.Addr().String() + "/cart"
			payload := map[string]any{"url": url}
			if tc.body != "" {
				payload["body"] = tc.body
			}
			if tc.kind == "request" {
				payload["method"] = tc.hdr
			} else if tc.hdr != "" {
				payload["headers"] = map[string]string{tc.hdr: "mine"}
			}
			ctx := opmeta.WithIdempotencyKey(context.Background(), "run-key")

			if out := execCtx(t, a, ctx, tc.kind, payload); out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
				t.Fatalf("first request %s: %s", out.GetStatus(), out.GetErrorMessage())
			}
			out := execCtx(t, a, ctx, tc.kind, payload)
			if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR || out.GetErrorClass() != opmeta.ClassTransport {
				t.Fatalf("failed request on a reused connection: %s %q (%s)", out.GetStatus(), out.GetErrorClass(), out.GetErrorMessage())
			}
			// Give a resend, if any, time to reach the server.
			time.Sleep(50 * time.Millisecond)
			if n := srv.requests.Load(); n != 2 {
				t.Fatalf("server read %d requests, want 2 (the client resent)", n)
			}
			srv.mu.Lock()
			defer srv.mu.Unlock()
			if tc.hdr == "Idempotency-Key" {
				if srv.keys[0] != "mine" {
					t.Fatalf("Idempotency-Key %q, want the step's own", srv.keys[0])
				}
			} else if srv.keys[0] != "run-key" {
				t.Fatalf("Idempotency-Key %q, want the run's key on the wire", srv.keys[0])
			}
		})
	}
}

// The resend guard keeps the request otherwise as it was: a GET has no
// body and no Content-Length, a POST its body, and 307/308 redirects are
// followed with the body.
func TestNoResendKeepsRequestsAndRedirects(t *testing.T) {
	type seen struct {
		method, body, te string
		cl               int64
	}
	var mu sync.Mutex
	var got []seen
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		got = append(got, seen{r.Method, string(b), strings.Join(r.TransferEncoding, ","), r.ContentLength})
		mu.Unlock()
		switch r.URL.Path {
		case "/307":
			http.Redirect(w, r, "/land", http.StatusTemporaryRedirect)
		case "/302":
			http.Redirect(w, r, "/land", http.StatusFound)
		default:
			_, _ = w.Write([]byte("landed"))
		}
	}))
	defer srv.Close()
	a := New()
	prep(t, a, map[string]string{"allow_hosts": hostOf(t, srv.URL)})
	ctx := opmeta.WithIdempotencyKey(context.Background(), "run-key")
	for _, c := range []struct {
		kind, path, body string
		want             []seen
	}{
		{"get", "/x", "", []seen{{"GET", "", "", 0}}},
		{"post", "/x", "abc", []seen{{"POST", "abc", "", 3}}},
		{"post", "/x", "", []seen{{"POST", "", "", 0}}},
		{"get", "/307", "", []seen{{"GET", "", "", 0}, {"GET", "", "", 0}}},
		{"get", "/302", "", []seen{{"GET", "", "", 0}, {"GET", "", "", 0}}},
		{"post", "/307", "abc", []seen{{"POST", "abc", "", 3}, {"POST", "abc", "", 3}}},
	} {
		mu.Lock()
		got = nil
		mu.Unlock()
		payload := map[string]any{"url": srv.URL + c.path}
		if c.body != "" {
			payload["body"] = c.body
		}
		out := execCtx(t, a, ctx, c.kind, payload)
		if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
			t.Fatalf("%s %s: %s %s", c.kind, c.path, out.GetStatus(), out.GetErrorMessage())
		}
		mu.Lock()
		if len(got) != len(c.want) {
			t.Fatalf("%s %s: server saw %+v, want %+v", c.kind, c.path, got, c.want)
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Fatalf("%s %s: server saw %+v, want %+v", c.kind, c.path, got, c.want)
			}
		}
		mu.Unlock()
	}
}

// Over HTTP/2 the guard leaves GET-family requests alone once the host is
// known to answer HTTP/2, so net/http still retries the requests the
// server refused unprocessed.
func TestNoResendLearnsHTTP2(t *testing.T) {
	srv, pki := tlsServer(t, false, func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > 0 || len(r.TransferEncoding) > 0 {
			t.Errorf("GET with a body: cl %d te %v", r.ContentLength, r.TransferEncoding)
		}
		_, _ = w.Write([]byte("ok"))
	})
	a := New()
	prep(t, a, map[string]string{"allow_hosts": "127.0.0.1", "tls.ca_file": pki.CAFile})
	host := strings.TrimPrefix(srv.URL, "https://")
	if a.protos.h2(host) {
		t.Fatal("unknown host taken as HTTP/2")
	}
	for range 2 {
		if out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL}); out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
			t.Fatalf("%s %s", out.GetStatus(), out.GetErrorMessage())
		}
	}
	if !a.protos.h2(host) {
		t.Fatal("host that answered HTTP/2 not remembered")
	}
}
