package httpadapter

import (
	"context"
	"crypto/tls"
	"fmt"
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

// h2Limit is how many streams an h2Target's connection takes.
const h2Limit = 10

// h2Target is a TLS server whose HTTP/2 connections take h2Limit streams.
func h2Target(t *testing.T, h nethttp.HandlerFunc) (srv *httptest.Server, ca string, starved *starvedConns) {
	t.Helper()
	starved = &starvedConns{}
	srv = httptest.NewUnstartedServer(h)
	srv.EnableHTTP2 = true
	srv.Config.HTTP2 = &nethttp.HTTP2Config{MaxConcurrentStreams: h2Limit}
	srv.Config.ErrorLog = log.New(starved, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, caFile(t, srv), starved
}

// starvedConns is a server's log. It counts the connections Go's HTTP/2
// server gave up because it had not handled the client's SETTINGS within
// its fixed 2 s: it sent them right behind the handshake, so the machine had
// no CPU for one of the two. Such a connection is reset with all its
// requests, which says nothing about the adapter.
type starvedConns struct{ n atomic.Int64 }

func (s *starvedConns) Write(line []byte) (int, error) {
	if strings.Contains(string(line), "timeout waiting for SETTINGS frames") {
		s.n.Add(1)
	}
	return len(line), nil
}

// excuse reports whether the n connections the server gave up on account for
// every failed request: each lost its connection, and there are no more than
// those connections could carry.
func (s *starvedConns) excuse(n int64, failed []string) bool {
	lost := 0
	for _, f := range failed {
		for _, how := range []string{"connection reset by peer", "broken pipe", "EOF", "client connection lost", "client conn could not be established"} {
			if strings.Contains(f, how) {
				lost++
				break
			}
		}
	}
	return lost == len(failed) && int64(lost) <= n*h2Limit
}

// burstSize is the requests of one burst. The race detector makes each
// handshake several times as dear, and a burst several seconds of CPU.
func burstSize() int {
	if raceEnabled {
		return 100
	}
	return 600
}

// burstTries is how often a burst is made when the server starved.
const burstTries = 5

// limitBurst makes a burst on a target that takes h2Limit streams with a
// client from fresh, given its option to count resends. No request may fail,
// be refused and sent again, or wait in net/http's back-off. Only a burst in
// which the server gave up on starved connections, and whose failures those
// explain, is made again, with a new client.
func limitBurst(t *testing.T, starved *starvedConns, url string, fresh func(resends Option) *Adapter) {
	t.Helper()
	for try := 1; ; try++ {
		var resent atomic.Int64
		before, backedOff := starved.n.Load(), watchBackOff()
		a := fresh(WithRetriedUnsent(func() { resent.Add(1) }))
		_, _, failed := tryBurst(t, a, url, burstSize())
		_ = a.Shutdown(context.Background())
		waited, gaveUp := backedOff(), starved.n.Load()-before
		if len(failed) == 0 && resent.Load() == 0 && waited == 0 {
			return
		}
		msg := fmt.Sprintf("%d requests failed %q, %d were refused and sent again, up to %d at once backed off; the server gave up on %d starved connections",
			len(failed), failed[:min(3, len(failed))], resent.Load(), waited, gaveUp)
		if try == burstTries || gaveUp == 0 || !starved.excuse(gaveUp, failed) {
			t.Fatal(msg)
		}
		t.Logf("try %d: %s", try, msg)
	}
}

// A burst on an HTTP/2 target with a low stream limit fails no request and
// has none refused: none but the first is sent on a new connection before
// the server's SETTINGS say how many it takes. Nor does a request that finds
// new connections full wait for net/http's back-off of 1 s and more, which
// would read as the target's latency.
func TestBurstKeepsToTheStreamLimit(t *testing.T) {
	srv, ca, starved := h2Target(t, func(nethttp.ResponseWriter, *nethttp.Request) { time.Sleep(20 * time.Millisecond) })
	for _, pending := range []string{"", "0"} {
		for range 5 {
			limitBurst(t, starved, srv.URL, func(resends Option) *Adapter {
				a := New(resends)
				cfg := map[string]string{"allow_hosts": "127.0.0.1", "max_idle_per_host": "4096", "tls.ca_file": ca}
				if pending != "" {
					cfg["max_pending_dials"] = pending
				}
				if err := a.Prepare(t.Context(), nil, cfg); err != nil {
					t.Fatal(err)
				}
				return a
			})
		}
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
				// Its own frame on top, in its select: elsewhere it waits in
				// a callee, or for a CPU.
				if l := strings.SplitN(g, "\n", 3); len(l) > 1 && strings.Contains(l[0], "[select") && strings.Contains(l[1], ".RoundTripOpt(") {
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
	srv, ca, _ := h2Target(t, func(nethttp.ResponseWriter, *nethttp.Request) {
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
