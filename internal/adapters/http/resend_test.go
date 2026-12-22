package httpadapter

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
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

// A GET over HTTP/2 goes out without a body (no empty DATA frame), on the
// host's first request too, and a TRACE over HTTP/1.1 is not chunked.
func TestGuardSendsNoBodyForGetFamily(t *testing.T) {
	srv, pki := tlsServer(t, false, func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > 0 || len(r.TransferEncoding) > 0 || r.ProtoMajor != 2 {
			t.Errorf("%s: proto %d cl %d te %v", r.Method, r.ProtoMajor, r.ContentLength, r.TransferEncoding)
		}
		_, _ = w.Write([]byte("ok"))
	})
	a := New()
	prep(t, a, map[string]string{"allow_hosts": "127.0.0.1", "tls.ca_file": pki.CAFile})
	for range 2 {
		if out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL}); out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
			t.Fatalf("%s %s", out.GetStatus(), out.GetErrorMessage())
		}
	}

	var te atomic.Value
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		te.Store(fmt.Sprint(r.Method, r.ContentLength, r.TransferEncoding))
	}))
	defer plain.Close()
	b := New()
	prep(t, b, map[string]string{"allow_hosts": "127.0.0.1"})
	if out := mustExec(t, b, "", "request", map[string]any{"url": plain.URL, "method": "TRACE"}); out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
		t.Fatalf("%s %s", out.GetStatus(), out.GetErrorMessage())
	}
	if got := te.Load(); got != "TRACE0 []" {
		t.Fatalf("TRACE arrived as %v, want no body and no Transfer-Encoding", got)
	}
}

// Regression (review of the no-resend change): a server whose keep-alive
// timeout matches the request interval closes connections as the client
// reuses them. Those requests never reached the server, so they are sent
// again and counted in http.retried_unsent, not reported as errors; every
// request the run reports as a success reached the server exactly once.
//
// Not every race can be told: a request written just before the close
// reaches a socket whose server is about to close it, which resets the
// connection like a server that read it, and stays an error. How many do
// depends on how late a busy machine runs the server, so the test judges the
// others, whose connection the server had closed before the client took it:
// each of those must be sent again. It goes on until it has seen enough.
func TestIdleCloseRaceIsResentAndCounted(t *testing.T) {
	if testing.Short() {
		t.Skip("timing test")
	}
	const idle, enough, limit = 20 * time.Millisecond, 20, 20 * time.Second
	var served atomic.Int64
	var closed sync.Map // client address -> time.Time, taken once the server closed it
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { served.Add(1) }))
	srv.Config.IdleTimeout = idle
	srv.Config.ConnState = func(c net.Conn, s http.ConnState) {
		switch s {
		case http.StateNew:
			closed.Delete(c.RemoteAddr().String()) // a port used again
		case http.StateClosed:
			closed.Store(c.RemoteAddr().String(), time.Now())
		}
	}
	srv.Start()
	defer srv.Close()
	var resent, ok, failed, late, lateFailed atomic.Int64
	a := New(WithRetriedUnsent(func() { resent.Add(1) }))
	prep(t, a, map[string]string{"allow_hosts": "127.0.0.1"})
	var wg sync.WaitGroup
	end := time.Now().Add(limit)
	for w := range 8 {
		wg.Go(func() {
			for i := 0; (i < 40 || late.Load() < enough) && time.Now().Before(end); i++ {
				// Whether the server had closed the connection the request was
				// given last. A resend can meet a second one that closes.
				var tooLate bool
				ctx := httptrace.WithClientTrace(opmeta.WithIdempotencyKey(t.Context(), "run-key"), &httptrace.ClientTrace{
					GotConn: func(info httptrace.GotConnInfo) {
						now := time.Now()
						if c := tracked(info.Conn); c != nil && c.poisoned.Load() {
							// The connection of a resend the guard refused:
							// the request failed on the one before.
							return
						}
						at, gone := closed.Load(info.Conn.LocalAddr().String())
						if tooLate = info.Reused && gone && at.(time.Time).Before(now); tooLate {
							late.Add(1)
						}
					},
				})
				out := execCtxSession(t, a, ctx, fmt.Sprintf("s-%d", w), srv.URL+"/x")
				switch {
				case out.GetStatus() == adapterv1.OutcomeStatus_OUTCOME_STATUS_OK:
					ok.Add(1)
				case tooLate:
					lateFailed.Add(1)
					fallthrough
				default:
					failed.Add(1)
				}
				time.Sleep(idle)
			}
		})
	}
	wg.Wait()
	t.Logf("%d requests: %d resent unsent, %d failed; the server had closed %d of the connections first", ok.Load()+failed.Load(), resent.Load(), failed.Load(), late.Load())
	if served.Load() != ok.Load() {
		t.Fatalf("server served %d requests, run reported %d successes: a request was sent twice or lost", served.Load(), ok.Load())
	}
	if late.Load() == 0 {
		t.Skip("no request raced the idle close on this machine")
	}
	if lateFailed.Load() > 0 || resent.Load() < late.Load() {
		t.Fatalf("of %d requests on a connection the server had closed, %d failed; %d requests were resent", late.Load(), lateFailed.Load(), resent.Load())
	}
}

// The guard's decision, attempt by attempt.
func TestResendGuardPermitsOnlyUnsent(t *testing.T) {
	conn := func(written, finAcked int64) *trackedConn {
		c := track(nil)
		c.written.Store(written)
		c.finAcked.Store(finAcked)
		return c
	}
	for _, tc := range []struct {
		name            string
		before, written int64 // bytes on the connection before the attempt, and after it
		finAcked        int64
		h2              bool
		resend          bool
	}{
		{"nothing written", 100, 100, -1, false, true},
		{"written, closed acknowledging none of it", 100, 160, 100, false, true},
		{"written, closed acknowledging part of it", 100, 160, 101, false, false},
		{"written, reset", 100, 160, -1, false, false},
		{"http2", 100, 160, -1, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var counted int
			var cause error
			g := &resendGuard{onSent: func() { counted++ }, cancel: func(err error) { cause = err }}
			g.getConn("h")
			c := conn(tc.before, -1)
			g.gotConn(httptrace.GotConnInfo{Conn: c, Reused: true})
			g.h2 = tc.h2
			c.written.Store(tc.written)
			c.finAcked.Store(tc.finAcked)
			if tc.written > tc.before {
				g.wroteHeaders() // as net/http reports it
			}
			g.getConn("h") // net/http resends
			if tc.resend != (cause == nil) || tc.resend != (counted == 1) || g.refused() == tc.resend {
				t.Fatalf("resend %v: cancel %v, counted %d", tc.resend, cause, counted)
			}
			if !tc.resend {
				// The refused resend got a connection anyway: nothing
				// may be written to it.
				next := conn(0, -1)
				g.gotConn(httptrace.GotConnInfo{Conn: next})
				if n, err := next.Write([]byte("GET")); n != 0 || !errors.Is(err, errNotResent) {
					t.Fatalf("write on the refused resend's connection: %d %v", n, err)
				}
			}
		})
	}
	// Over HTTP/2, a connection with no stream left for the request sends it
	// to another before anything went out: permitted, and no resend.
	var counted int
	unsent := &resendGuard{onSent: func() { counted++ }, cancel: func(error) {}}
	unsent.getConn("h")
	unsent.gotConn(httptrace.GotConnInfo{Conn: conn(0, -1)})
	unsent.h2 = true
	unsent.getConn("h")
	if unsent.refused() || counted != 0 {
		t.Fatalf("moved on unsent: refused %v, counted %d", unsent.refused(), counted)
	}
	// A redirect hop follows a response: not a resend.
	var cause error
	g := &resendGuard{cancel: func(err error) { cause = err }}
	g.getConn("h")
	g.gotConn(httptrace.GotConnInfo{Conn: conn(0, -1)})
	g.firstByte()
	g.getConn("h")
	if cause != nil || g.refused() {
		t.Fatalf("redirect hop refused: %v", cause)
	}
}
