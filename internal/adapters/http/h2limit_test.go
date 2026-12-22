package httpadapter

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
)

// h2Target is a TLS server whose HTTP/2 connections take limit streams.
func h2Target(t *testing.T, limit int, h nethttp.HandlerFunc) (*httptest.Server, string) {
	t.Helper()
	srv := httptest.NewUnstartedServer(h)
	srv.EnableHTTP2 = true
	srv.Config.HTTP2 = &nethttp.HTTP2Config{MaxConcurrentStreams: limit}
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, caFile(t, srv)
}

// A burst on an HTTP/2 target with a low stream limit fails no request and
// has none refused: none but the first is sent on a new connection before
// the server's SETTINGS say how many it takes. Nor does a request that finds
// new connections full wait for net/http's back-off of 1 s and more, which
// would read as the target's latency.
func TestBurstKeepsToTheStreamLimit(t *testing.T) {
	srv, ca := h2Target(t, 10, func(nethttp.ResponseWriter, *nethttp.Request) { time.Sleep(20 * time.Millisecond) })
	backedOff := watchBackOff()
	for _, pending := range []string{"", "0"} {
		var resent atomic.Int64
		for range 5 {
			a := New(WithRetriedUnsent(func() { resent.Add(1) }))
			cfg := map[string]string{"allow_hosts": "127.0.0.1", "max_idle_per_host": "4096", "tls.ca_file": ca}
			if pending != "" {
				cfg["max_pending_dials"] = pending
			}
			if err := a.Prepare(t.Context(), nil, cfg); err != nil {
				t.Fatal(err)
			}
			burst(t, a, srv.URL, 600)
			_ = a.Shutdown(context.Background())
		}
		if n := resent.Load(); n != 0 {
			t.Errorf("maxPendingDials %q: %d requests refused and sent again", pending, n)
		}
	}
	if n := backedOff(); n != 0 {
		t.Errorf("up to %d requests at once waited in net/http's back-off", n)
	}
}

// watchBackOff samples how many requests wait in net/http's HTTP/2 back-off
// (1 s at least, so no wait is missed); the function it returns stops it and
// gives the most seen at once. A burst's duration would not tell: it depends
// on the machine.
func watchBackOff() (most func() int) {
	stop, done := make(chan struct{}), make(chan int)
	go func() {
		n, buf := 0, make([]byte, 32<<20)
		for {
			select {
			case <-stop:
				done <- n
				return
			case <-time.After(250 * time.Millisecond):
			}
			k := 0
			for g := range strings.SplitSeq(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
				// Its own frame on top: elsewhere it waits in a callee.
				if l := strings.SplitN(g, "\n", 3); len(l) > 1 && strings.Contains(l[1], ".RoundTripOpt(") {
					k++
				}
			}
			n = max(n, k)
		}
	}()
	return func() int { close(stop); return <-done }
}

// Users in a closed loop keep to the limit too, and every request the
// client counts reached the server once.
func TestClosedLoopKeepsToTheStreamLimit(t *testing.T) {
	var got atomic.Int64
	srv, ca := h2Target(t, 10, func(nethttp.ResponseWriter, *nethttp.Request) {
		got.Add(1)
		time.Sleep(2 * time.Millisecond)
	})
	a := prepared(t, &connCounts{}, map[string]string{"tls.ca_file": ca})
	const users, each = 200, 20
	var wg sync.WaitGroup
	for u := range users {
		wg.Go(func() {
			for range each {
				out := mustExec(t, a, fmt.Sprintf("u-%d", u), "post", map[string]any{"url": srv.URL, "body": "{}"})
				if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
					t.Errorf("status %s (%s)", out.GetStatus(), out.GetErrorMessage())
				}
			}
		})
	}
	wg.Wait()
	if n := got.Load(); n != users*each {
		t.Errorf("the server got %d requests, the client sent %d", n, users*each)
	}
}

// The first request on a new connection does not wait for the server's
// SETTINGS; the second does, as long as they are outstanding.
func TestH2ConnHoldsUntilSettings(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	certs := httptest.NewUnstartedServer(nil)
	certs.StartTLS()
	defer certs.Close()
	cert := certs.TLS.Certificates[0]
	go func() {
		s := tls.Server(server, &tls.Config{Certificates: []tls.Certificate{cert}})
		// SETTINGS {MAX_CONCURRENT_STREAMS: 10}, in pieces.
		for _, b := range [][]byte{{0, 0}, {6, 4, 0, 0, 0, 0, 0, 0, 3}, {0, 0, 0, 10}} {
			_, _ = s.Write(b)
		}
	}()
	c := newH2Conn(tls.Client(client, &tls.Config{InsecureSkipVerify: true})) //nolint:gosec // the test's own pipe
	c.hold(nil)                                                               // the first: returns at once
	held := make(chan struct{})
	go func() { c.hold(nil); close(held) }()
	b := make([]byte, 64)
	for n := 0; n < 15; {
		k, err := c.Read(b)
		if err != nil {
			t.Fatal(err)
		}
		n += k
	}
	select {
	case <-held:
		t.Fatal("released before the reader came back for more: the frame may not be handled yet")
	case <-time.After(20 * time.Millisecond):
	}
	go func() { _, _ = c.Read(b) }()
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("still held after the SETTINGS")
	}
	ended := make(chan struct{})
	close(ended)
	other := newH2Conn(c.Conn)
	other.hold(nil)
	other.hold(ended) // returns: its request ended
}
