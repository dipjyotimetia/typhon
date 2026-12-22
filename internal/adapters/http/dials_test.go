package httpadapter

import (
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/adapters/connobs"
	"github.com/dipjyotimetia/typhon/internal/adapters/httpobs"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
)

// connCounts collects an adapter's connection events by name.
type connCounts struct {
	mu sync.Mutex
	n  map[string]int
}

func (c *connCounts) counter() connobs.Counter {
	return func(name string) {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.n == nil {
			c.n = map[string]int{}
		}
		c.n[name]++
	}
}

func (c *connCounts) get(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[name]
}

// tlsTarget is a TLS server that counts the connections it accepted, and
// the path of its CA file.
func tlsTarget(t *testing.T, h nethttp.HandlerFunc) (*httptest.Server, *atomic.Int64, string) {
	t.Helper()
	var conns atomic.Int64
	srv := httptest.NewUnstartedServer(h)
	srv.EnableHTTP2 = true
	srv.Config.ConnState = func(_ net.Conn, s nethttp.ConnState) {
		if s == nethttp.StateNew {
			conns.Add(1)
		}
	}
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, &conns, caFile(t, srv)
}

// caFile writes srv's certificate to a file.
func caFile(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return ca
}

func prepared(t *testing.T, c *connCounts, config map[string]string) *Adapter {
	t.Helper()
	a := New(WithConnCounter(c.counter()))
	cfg := map[string]string{"allow_hosts": "127.0.0.1", "max_idle_per_host": "4096"}
	maps.Copy(cfg, config)
	if err := a.Prepare(context.Background(), nil, cfg); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Shutdown(context.Background()) })
	return a
}

// burst sends n requests at once and returns the longest blocked phase and
// the time they all took. Every one must succeed.
func burst(t *testing.T, a *Adapter, url string, n int) (blocked, took time.Duration) {
	t.Helper()
	blocked, took, failed := tryBurst(t, a, url, n)
	for _, f := range failed {
		t.Error(f)
	}
	return blocked, took
}

// tryBurst is burst, but returns the requests that failed.
func tryBurst(t *testing.T, a *Adapter, url string, n int) (blocked, took time.Duration, failed []string) {
	t.Helper()
	var longest atomic.Int64
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := time.Now()
	for i := range n {
		wg.Go(func() {
			out := mustExec(t, a, fmt.Sprintf("s-%d", i), "get", map[string]any{"url": url})
			if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
				mu.Lock()
				failed = append(failed, fmt.Sprintf("status %s (%s)", out.GetStatus(), out.GetErrorMessage()))
				mu.Unlock()
			}
			b := out.GetPhasesNano()["blocked"]
			for cur := longest.Load(); b > cur && !longest.CompareAndSwap(cur, b); cur = longest.Load() {
			}
		})
	}
	wg.Wait()
	return time.Duration(longest.Load()), time.Since(start), failed
}

// A burst on an empty pool of a fast TLS target reuses the first few
// connections instead of shaking hands once per request, and the dials it
// queued are abandoned and counted.
func TestColdStartOverTLSReusesFirstConnections(t *testing.T) {
	srv, conns, ca := tlsTarget(t, func(nethttp.ResponseWriter, *nethttp.Request) {})
	const n = 400
	run := func(extra map[string]string) (int64, *connCounts) {
		conns.Store(0)
		c := &connCounts{}
		cfg := map[string]string{"tls.ca_file": ca, "http2": "false", "transport_shards": "1"}
		maps.Copy(cfg, extra)
		a := prepared(t, c, cfg)
		burst(t, a, srv.URL, n)
		// Dials in progress finish after the last request.
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			if o := c.get(connobs.Opened); int64(o) == conns.Load() && o == c.get(connobs.Handshakes) {
				break
			}
		}
		return conns.Load(), c
	}
	bounded, c := run(nil)
	// A few dozen on an idle machine; under the race detector handshakes are
	// slow enough for the bound to grow (dialMaxWait).
	t.Logf("%d connections for a burst of %d", bounded, n)
	if bounded >= n {
		t.Errorf("%d connections for a burst of %d on a fast target", bounded, n)
	}
	if got := c.get(connobs.Abandoned); got == 0 {
		t.Error("no abandoned dials counted")
	}
	if got := int64(c.get(connobs.Opened)); got != bounded {
		t.Errorf("counted %d opened, the server accepted %d", got, bounded)
	}
	if o, h := c.get(connobs.Opened), c.get(connobs.Handshakes); h != o {
		t.Errorf("%d handshakes for %d connections", h, o)
	}
	// An explicit bound holds as written.
	if one, _ := run(map[string]string{"max_pending_dials": "1"}); one >= n {
		t.Errorf("%d connections with max_pending_dials 1 for a burst of %d", one, n)
	}
	// 0 turns the bound off: nothing is abandoned.
	if _, off := run(map[string]string{"max_pending_dials": "0"}); off.get(connobs.Abandoned) != 0 {
		t.Errorf("%d dials abandoned with max_pending_dials 0", off.get(connobs.Abandoned))
	}
}

// HTTP/2 is still negotiated through the adapter's own TLS dial, and one
// handshake is counted once.
func TestTLSDialNegotiatesHTTP2(t *testing.T) {
	var proto atomic.Value
	srv, _, ca := tlsTarget(t, func(_ nethttp.ResponseWriter, r *nethttp.Request) { proto.Store(r.Proto) })
	for http2, want := range map[string]string{"true": "HTTP/2.0", "false": "HTTP/1.1"} {
		c := &connCounts{}
		a := prepared(t, c, map[string]string{"tls.ca_file": ca, "http2": http2})
		out := mustExec(t, a, "s", "get", map[string]any{"url": srv.URL})
		if proto.Load() != want || out.GetPhasesNano()["tls"] <= 0 || out.GetPhasesNano()["connect"] <= 0 {
			t.Errorf("http2 %s: proto %v, want %s; phases %v", http2, proto.Load(), want, out.GetPhasesNano())
		}
		if c.get(connobs.Opened) != 1 || c.get(connobs.Handshakes) != 1 || c.get(connobs.Failed) != 0 {
			t.Errorf("http2 %s: counts %v, want 1 opened, 1 handshake", http2, c.n)
		}
	}
	// A certificate the client does not trust is a failed handshake.
	c := &connCounts{}
	out := mustExec(t, prepared(t, c, nil), "s", "get", map[string]any{"url": srv.URL})
	if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR || c.get(connobs.Failed) != 1 || c.get(connobs.Handshakes) != 0 {
		t.Errorf("untrusted: status %s, counts %v", out.GetStatus(), c.n)
	}
}

// A slow target needs a connection per request in flight: the bound is on
// dials in progress, so it gets them.
func TestSlowTLSTargetReachesFullConcurrency(t *testing.T) {
	const n = 300
	var in, peak atomic.Int64
	srv, _, ca := tlsTarget(t, func(nethttp.ResponseWriter, *nethttp.Request) {
		cur := in.Add(1)
		defer in.Add(-1)
		for p := peak.Load(); cur > p && !peak.CompareAndSwap(p, cur); p = peak.Load() {
		}
		time.Sleep(3 * time.Second)
	})
	a := prepared(t, &connCounts{}, map[string]string{"tls.ca_file": ca, "http2": "false"})
	burst(t, a, srv.URL, n)
	if peak.Load() != n {
		t.Errorf("peak %d requests at the target, want all %d at once", peak.Load(), n)
	}
}

// delayProxy passes every connection through after a delay, as a distant
// target's round trips would; hang > 0 never answers the first hang ones.
func delayProxy(t *testing.T, target string, delay time.Duration, hang int64) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	var seen atomic.Int64
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			if seen.Add(1) <= hang {
				t.Cleanup(func() { _ = c.Close() })
				continue
			}
			go func() {
				defer c.Close()
				time.Sleep(delay)
				up, err := net.Dial("tcp", target)
				if err != nil {
					return
				}
				defer up.Close()
				go func() { _, _ = io.Copy(up, c); _ = up.Close() }()
				_, _ = io.Copy(c, up)
			}()
		}
	}()
	return "https://" + ln.Addr().String()
}

// Dials that take long are not held back for ever: with a 200 ms handshake
// a burst that needs a connection per request does not get only one bound's
// worth per handshake (20 s here on one CPU).
func TestSlowHandshakesDoNotHoldBackDials(t *testing.T) {
	const n = 200
	srv, _, ca := tlsTarget(t, func(nethttp.ResponseWriter, *nethttp.Request) { time.Sleep(time.Second) })
	a := prepared(t, &connCounts{}, map[string]string{"tls.ca_file": ca, "http2": "false"})
	blocked, _ := burst(t, a, delayProxy(t, srv.Listener.Addr().String(), 200*time.Millisecond, 0), n)
	// The proxy connects at once, so only the wait tells: dialMaxWait, then
	// a doubling every dialForceGap (a distant target grows at once, see
	// TestDialBoundGrowth).
	if blocked > 5*time.Second {
		t.Errorf("longest wait to dial %s", blocked)
	}
	if blocked < dialTick/2 {
		t.Errorf("longest blocked phase %s: the wait for a dial must show", blocked)
	}
}

// delayConnects makes a's TCP connects take delay; the first hang of them
// never finish (a SYN nobody answers).
func delayConnects(a *Adapter, delay time.Duration, hang int64) {
	var seen atomic.Int64
	a.dialTCP = func(ctx context.Context, d *net.Dialer, network, addr string) (net.Conn, error) {
		if seen.Add(1) <= hang {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		select {
		case <-time.After(delay):
			return d.DialContext(ctx, network, addr)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// A distant target (100 ms to connect, 100 ms to shake hands) that answers
// in a second gets the connections an open-loop load needs almost as fast
// as with no bound; the wait for a dial is in the blocked phase.
func TestDistantTarget(t *testing.T) {
	const n = 500
	srv, _, ca := tlsTarget(t, func(nethttp.ResponseWriter, *nethttp.Request) { time.Sleep(time.Second) })
	plain := httptest.NewServer(srv.Config.Handler)
	t.Cleanup(plain.Close)
	overTLS := delayProxy(t, srv.Listener.Addr().String(), 100*time.Millisecond, 0)
	total := map[string]time.Duration{}
	const connect = 100 * time.Millisecond // counted as blocked here: no connect hook fires during it
	for _, c := range []struct {
		name, url, pending string
	}{
		{"tls", overTLS, ""},
		{"tls, no bound", overTLS, "0"}, // for comparison
		{"cleartext", plain.URL, ""},
	} {
		cfg := map[string]string{"tls.ca_file": ca, "http2": "false"}
		if c.pending != "" {
			cfg["max_pending_dials"] = c.pending
		}
		a := prepared(t, &connCounts{}, cfg)
		delayConnects(a, connect, 0)
		blocked, took := burst(t, a, c.url, n)
		t.Logf("%s: longest wait to dial %s, %d requests in %s", c.name, blocked, n, took)
		total[c.name] = took
	}
	// Compared as totals: where handshakes are slow (the race detector)
	// their time is blocked with a bound and tls without one. One bound's
	// worth of dials per handshake would take 50 s on two CPUs.
	if d := total["tls"] - total["tls, no bound"]; d > 3*time.Second {
		t.Errorf("the bound made a distant target %s slower", d)
	}
}

// distance is a relay to target that holds everything back for half of rtt
// in each direction, however much of it is on its way: what a network does,
// but for the connect, which delayConnects adds.
func distance(t *testing.T, target string, rtt time.Duration) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	type chunk struct {
		due  time.Time
		data []byte
	}
	carry := func(dst, src net.Conn) {
		way := make(chan chunk, 1024)
		go func() {
			defer close(way)
			for {
				b := make([]byte, 16<<10)
				n, err := src.Read(b)
				if err != nil {
					return
				}
				way <- chunk{time.Now().Add(rtt / 2), b[:n]}
			}
		}()
		for c := range way {
			time.Sleep(time.Until(c.due))
			_, _ = dst.Write(c.data) // on an error the reader ends as well
		}
		_ = dst.Close()
	}
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				out, err := net.Dial("tcp", target)
				if err != nil {
					_ = in.Close()
					return
				}
				go carry(out, in)
				carry(in, out)
			}()
		}
	}()
	return "https://" + l.Addr().String()
}

// An open-loop load on a target a real round trip away, which answers at
// once: with the bound it opens about as many connections as without, soon
// has all it needs, and from then on reports the round trip and nothing else.
func TestLoadOnADistantTarget(t *testing.T) {
	const rtt, settle = 50 * time.Millisecond, 1200 * time.Millisecond
	rate := 600
	if raceEnabled {
		rate = 100 // what the detector leaves of two CPUs
	}
	n := 2 * rate // 2 s
	srv, conns, ca := tlsTarget(t, func(nethttp.ResponseWriter, *nethttp.Request) {})
	url := distance(t, srv.Listener.Addr().String(), rtt)
	// slow is what one measurement holds against the bound. The machine may
	// be busy with something else, so only one that every attempt finds counts.
	measure := func(http2 string) (slow []string) {
		opened := map[string]int64{}
		for _, pending := range []string{"", "0"} {
			cfg := map[string]string{"tls.ca_file": ca, "http2": http2}
			if pending != "" {
				cfg["max_pending_dials"] = pending
			}
			a := prepared(t, &connCounts{}, cfg)
			delayConnects(a, rtt, 0)
			before := conns.Load()
			took := make([]time.Duration, n)
			var wg sync.WaitGroup
			start := time.Now()
			for i := range n {
				time.Sleep(time.Until(start.Add(time.Duration(i) * time.Second / time.Duration(rate))))
				wg.Go(func() {
					out := mustExec(t, a, fmt.Sprintf("s-%d", i), "get", map[string]any{"url": url})
					if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
						t.Errorf("status %s (%s)", out.GetStatus(), out.GetErrorMessage())
					}
					took[i] = time.Duration(out.GetCompleteTimeUnixNano() - out.GetDispatchTimeUnixNano())
				})
			}
			wg.Wait()
			opened[pending] = conns.Load() - before
			late := took[int(settle.Seconds()*float64(rate)):]
			slices.Sort(late)
			p50 := late[len(late)/2]
			t.Logf("http2 %s, bound %q: %d connections; after %s p50 %s, p90 %s", http2, pending, opened[pending], settle, p50, late[len(late)*9/10])
			if p50 < rtt {
				t.Errorf("p50 %s is less than the round trip: the relay does not delay", p50)
			}
			if pending == "" && p50 > rtt+rtt/2 {
				slow = append(slow, fmt.Sprintf("p50 %s still %s after the start, want about the round trip of %s", p50, settle, rtt))
			}
		}
		if on, off := opened[""], opened["0"]; on > off+off/2+4 {
			slow = append(slow, fmt.Sprintf("%d connections with a bound, %d without", on, off))
		}
		return slow
	}
	for _, http2 := range []string{"false", "true"} {
		var slow []string
		for range 5 {
			if slow = measure(http2); len(slow) == 0 {
				break
			}
			t.Logf("http2 %s: %v, measuring again", http2, slow)
		}
		if len(slow) != 0 {
			t.Errorf("http2 %s, in every attempt: %v", http2, slow)
		}
	}
}

// Connects nobody answers do not block the others: none has connected, so
// the bound grows at once.
func TestHungConnectsDoNotBlockOthers(t *testing.T) {
	srv, _, ca := tlsTarget(t, func(nethttp.ResponseWriter, *nethttp.Request) {})
	a := prepared(t, &connCounts{}, map[string]string{"tls.ca_file": ca, "http2": "false", "transport_shards": "1"})
	hang := a.transport().gate.mode.base
	delayConnects(a, 0, int64(hang))
	if _, took := burst(t, a, srv.URL, 4*hang); took > 3*time.Second {
		t.Errorf("the burst took %s with every slot hung", took)
	}
}

// Dials that hang do not block the others.
func TestHungDialsDoNotBlockOthers(t *testing.T) {
	srv, _, ca := tlsTarget(t, func(nethttp.ResponseWriter, *nethttp.Request) {})
	c := &connCounts{}
	a := prepared(t, c, map[string]string{"tls.ca_file": ca, "http2": "false", "transport_shards": "1"})
	hang := int64(a.transport().gate.mode.base)
	url := delayProxy(t, srv.Listener.Addr().String(), 0, hang)
	_, took := burst(t, a, url, int(hang)*3)
	if took > 3*time.Second {
		t.Errorf("the burst took %s with every slot hung", took)
	}
}

// With connectionMode perUser no user can take another's connection, so
// no dial waits, unless the plan sets a bound; then forked requests of one
// user and more users than the bound still all finish.
func TestPerUserDials(t *testing.T) {
	srv, conns, ca := tlsTarget(t, func(nethttp.ResponseWriter, *nethttp.Request) { time.Sleep(20 * time.Millisecond) })
	for _, c := range []struct {
		bound string
		gated bool
	}{{"", false}, {"2", true}} {
		conns.Store(0)
		cfg := map[string]string{"tls.ca_file": ca, "http2": "false", "connection_mode": "per_user"}
		if c.bound != "" {
			cfg["max_pending_dials"] = c.bound
		}
		counts := &connCounts{}
		a := prepared(t, counts, cfg)
		if got := a.transport().gate.mode.covers(true); got != c.gated {
			t.Fatalf("bound %q: gated %v", c.bound, got)
		}
		var wg sync.WaitGroup
		for u := range 40 {
			ctx := opmeta.WithConnGroup(context.Background(), fmt.Sprintf("u-%d", u))
			for range 3 { // a fork's branches
				wg.Go(func() {
					out, err := a.Execute(ctx, "j", &adapterv1.Operation{OpId: 1, Kind: "get", Payload: []byte(`{"url":"` + srv.URL + `"}`)})
					if err != nil || out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
						t.Errorf("out %v err %v", out, err)
					}
				})
			}
		}
		wg.Wait()
		if n := conns.Load(); n < 40 {
			t.Errorf("bound %q: %d connections for 40 users", c.bound, n)
		}
	}
}

// Cleartext dials are bounded only by an explicit max_pending_dials.
func TestDialMode(t *testing.T) {
	for _, c := range []struct {
		raw        string
		perUser    bool
		tls, plain bool
	}{
		{"", false, true, false},
		{"", true, false, false},
		{"5", false, true, true},
		{"5", true, true, true},
		{"0", false, false, false},
	} {
		m, err := dialModeFor(map[string]string{"max_pending_dials": c.raw}, c.perUser)
		if err != nil || m.covers(true) != c.tls || m.covers(false) != c.plain {
			t.Errorf("%q perUser %v: %+v err %v", c.raw, c.perUser, m, err)
		}
	}
	if _, err := dialModeFor(map[string]string{"max_pending_dials": "-1"}, false); err == nil {
		t.Error("a negative bound was accepted")
	}
}

// A handshake the target never answers is started and neither completed nor
// failed when the run ends before its 10 s are up.
func TestHungHandshakesAreCounted(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		// Held: the garbage collector closes a connection nobody has.
		var held []net.Conn
		for {
			conn, err := ln.Accept()
			if err != nil {
				for _, conn := range held {
					_ = conn.Close()
				}
				return
			}
			held = append(held, conn)
		}
	}()
	c := &connCounts{}
	a := prepared(t, c, map[string]string{"max_pending_dials": "0"})
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			out := execCtxSession(t, a, ctx, fmt.Sprintf("s-%d", i), "https://"+ln.Addr().String())
			if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT {
				t.Errorf("status %s", out.GetStatus())
			}
		})
	}
	wg.Wait()
	if s, h, f := c.get(connobs.Started), c.get(connobs.Handshakes), c.get(connobs.Failed); s != 20 || h != 0 || f != 0 {
		t.Errorf("%d started, %d completed, %d failed, want 20, 0 and 0", s, h, f)
	}
	// A handshake that completes is started once.
	srv, _, ca := tlsTarget(t, func(nethttp.ResponseWriter, *nethttp.Request) {})
	c = &connCounts{}
	burst(t, prepared(t, c, map[string]string{"tls.ca_file": ca}), srv.URL, 1)
	if s, h := c.get(connobs.Started), c.get(connobs.Handshakes); s != 1 || h != 1 {
		t.Errorf("%d started, %d completed, want 1 and 1", s, h)
	}
}

func execCtxSession(t *testing.T, a *Adapter, ctx context.Context, session, url string) *adapterv1.Outcome {
	t.Helper()
	out, err := a.Execute(ctx, session, &adapterv1.Operation{OpId: 1, Kind: "get", Payload: []byte(`{"url":"` + url + `"}`)})
	if err != nil {
		t.Error(err)
	}
	return out
}

// Against a target that closes every connection the bound gives way, for
// no dial it holds back is ever saved.
func TestNoReuseIsNotPaced(t *testing.T) {
	srv, _, ca := tlsTarget(t, func(nethttp.ResponseWriter, *nethttp.Request) { time.Sleep(5 * time.Millisecond) })
	srv.Config.SetKeepAlivesEnabled(false)
	a := prepared(t, &connCounts{}, map[string]string{"tls.ca_file": ca, "http2": "false", "transport_shards": "1"})
	h := a.transport().gate.host(srv.Listener.Addr().String())
	var wg sync.WaitGroup
	end := time.Now().Add(1500 * time.Millisecond)
	for u := range 100 {
		wg.Go(func() {
			for time.Now().Before(end) {
				mustExec(t, a, fmt.Sprintf("u-%d", u), "get", map[string]any{"url": srv.URL})
			}
		})
	}
	wg.Wait()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.limit < 4*h.mode.base {
		t.Errorf("bound %d from %d, want it out of the way", h.limit, h.mode.base)
	}
}

// tickHost is a hostDials whose ticks the test runs by hand.
type tickHost struct {
	*hostDials
	now time.Time
}

func newTickHost(limit int) *tickHost {
	now := time.Now()
	return &tickHost{hostDials: &hostDials{mode: dialMode{base: limit}, limit: limit, window: now, ticks: true}, now: now}
}

// after runs a tick d after the last one.
func (h *tickHost) after(d time.Duration) int {
	h.now = h.now.Add(d)
	h.due = h.now
	h.tickAt(h.now)
	return h.limit
}

// The bound grows only while waiting does not pay off.
func TestDialBoundGrowth(t *testing.T) {
	// No dial connected yet: the network is slow or nothing answers.
	h := newTickHost(2)
	h.join()
	h.join()
	w := h.join()
	h.join()
	if n := h.after(2 * dialTick); n != 4 || !w.granted {
		t.Errorf("bound %d, granted %v after a tick with nothing connected, want 4 and true", n, w.granted)
	}

	// A distant target: dials take a few round trips, however many run.
	h = newTickHost(2)
	h.rtt, h.fastest = 50*time.Millisecond, 100*time.Millisecond
	for range 50 {
		h.join()
	}
	if n := h.after(2 * dialTick); n != 4 {
		t.Errorf("bound %d for a distant target, want 4", n)
	}

	// Dials slowed by each other: more would not help, until the wait is
	// long; then every dialForceGap.
	h = newTickHost(2)
	h.rtt, h.fastest = 100*time.Microsecond, time.Millisecond
	for range 50 {
		h.join()
	}
	if n := h.after(2 * dialTick); n != 2 {
		t.Errorf("bound %d while dials contend, want 2", n)
	}
	if n := h.after(dialMaxWait); n != 4 {
		t.Errorf("bound %d after a wait of %s, want 4", n, dialMaxWait)
	}
	if n := h.after(dialTick); n != 4 {
		t.Errorf("bound %d a tick later, want 4", n)
	}
	if n := h.after(dialForceGap); n != 8 {
		t.Errorf("bound %d after %s more, want 8", n, dialForceGap)
	}

	// Waits shorter than a tick, but nobody is served by a connection
	// another request freed (the target closes each one): pacing only
	// delays, so the bound grows until nobody waits.
	unreused := func(served int) *tickHost {
		h := newTickHost(2)
		h.rtt, h.fastest = 100*time.Microsecond, time.Millisecond
		now := time.Now()
		for i := range 200 {
			h.joinAt(now)
			h.joinAt(now)
			waiting := h.joinAt(now)
			if i < served {
				h.quit(waiting, false)
			}
			for h.active.Len() > 0 {
				(&dialSlot{h: h.hostDials, el: h.active.Front(), start: now}).leaveAt(now.Add(time.Millisecond), true)
			}
			now = now.Add(2 * time.Millisecond)
		}
		return h
	}
	if h = unreused(0); h.limit < 3 {
		t.Errorf("bound %d though no connection was ever reused, want it to grow", h.limit)
	}
	if h = unreused(200); h.limit != 2 {
		t.Errorf("bound %d while waiting requests get freed connections, want 2", h.limit)
	}

	// A late tick says this process is short of CPU.
	h = newTickHost(2)
	for range 4 {
		h.join()
	}
	h.due = h.now
	if h.tickAt(h.now.Add(100 * time.Millisecond)); h.limit != 2 {
		t.Errorf("bound %d after a late tick, want 2", h.limit)
	}

	// Requests that give up while waiting count as waiting in vain.
	h = newTickHost(1)
	h.join()
	h.quit(h.join(), true)
	if n := h.after(dialTick); n != 2 {
		t.Errorf("bound %d after a request ended waiting, want 2", n)
	}

	// Once the need is over the bound comes back down.
	h = newTickHost(2)
	h.limit, h.peak, h.window = 1024, 3, time.Now().Add(-dialWindow)
	h.join()
	if h.limit != 6 {
		t.Errorf("bound %d a window after a peak of 3, want 6", h.limit)
	}
}

// Dials that wait for the network show nothing until they are back, so the
// bound stops where they would keep a quarter of the CPUs busy.
func TestDialBoundStopsAtItsCPUShare(t *testing.T) {
	distant := func(last time.Duration) *tickHost {
		h := newTickHost(2)
		h.rtt, h.fastest = 50*time.Millisecond, 101*time.Millisecond
		h.wait, h.compute = 100*time.Millisecond, time.Millisecond-dialCPU
		for range 1000 {
			h.join()
		}
		h.last = h.now.Add(last)
		return h
	}
	// Each keeps a CPU for 1 ms of the 101 it takes.
	const want = 2 * 101 / dialCPUShare
	h := distant(0)
	for range 10 {
		h.after(dialTick)
	}
	if h.limit != want {
		t.Errorf("bound %d for a target 50 ms away, want %d", h.limit, want)
	}
	// Dials that contend, so that the oldest is old while others finish, do
	// not make room for more; a long wait does, a few at a time.
	h.last = h.now.Add(dialMaxWait)
	h.after(dialMaxWait)
	h.after(dialForceGap)
	if h.limit > want+3*h.mode.base {
		t.Errorf("bound %d while dials contend, want at most %d", h.limit, want+3*h.mode.base)
	}
	// When none finishes any more they hang, and the bound goes on.
	h = distant(-time.Minute)
	for range 40 {
		h.after(dialForceGap)
	}
	if h.limit < 8*want {
		t.Errorf("bound %d after two seconds of dials that hang, want at least %d", h.limit, 8*want)
	}
}

// A dial whose request got a connection or ended is given up, and its slot
// passes on.
func TestQueuedDialAbandoned(t *testing.T) {
	c := &connCounts{}
	g := newDialGate(dialMode{base: 1, fixed: true}, c.counter())
	slot, err := g.enter(context.Background(), "h:443")
	if err != nil {
		t.Fatal(err)
	}
	for name, finish := range map[string]func(*connWait){"served": (*connWait).serve, "ended": (*connWait).end} {
		w := &connWait{}
		w.want()
		got := make(chan error, 1)
		go func() {
			_, err := g.enter(context.WithValue(context.Background(), connWaitKey{}, w), "h:443")
			got <- err
		}()
		time.Sleep(10 * time.Millisecond)
		finish(w)
		select {
		case err := <-got:
			if !errors.Is(err, errDialAbandoned) {
				t.Errorf("%s: err %v", name, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s: the dial still waits", name)
		}
	}
	if n := c.get(connobs.Abandoned); n != 2 {
		t.Errorf("%d abandoned, want 2", n)
	}
	slot.leave(true)
	if slot, err = g.enter(context.Background(), "h:443"); err != nil {
		t.Fatal(err)
	}
	slot.leave(true)
	if n := g.host("h:443").active.Len(); n != 0 {
		t.Errorf("%d dials still count as in progress", n)
	}
}

// A steady load on a distant, slow target needs a connection per request at
// first. All that wait start while they leave the CPUs room; a storm, or a
// target whose connections come free, gets no more than the bound.
func TestDialsThatFitStartAtOnce(t *testing.T) {
	distant := func(waiting int) *tickHost {
		h := newTickHost(2)
		h.rtt, h.fastest, h.wait, h.compute = 20*time.Millisecond, 41*time.Millisecond, 40*time.Millisecond, time.Millisecond
		h.last, h.review = h.now, h.now
		for range waiting {
			h.join()
		}
		return h
	}
	// Each computes 1.3 ms of the 41.3 it takes: 63 keep two CPUs busy.
	if h := distant(47); h.active.Len() != 47 || h.limit != 2 {
		t.Errorf("%d of 47 dials started, bound %d; want all, and a bound of 2", h.active.Len(), h.limit)
	}
	if h := distant(300); h.active.Len() > 47 || h.queue.Len() < 253 {
		t.Errorf("%d of a storm of 300 dials started, want at most the 47 that fit", h.active.Len())
	}
	h := distant(0)
	h.served, h.own = 5, 10
	for range 10 {
		h.join()
	}
	if h.active.Len() != 2 {
		t.Errorf("%d dials started though waiting pays off, want 2", h.active.Len())
	}
	// A target next door whose handshakes are slow for want of a CPU is not a
	// distant one, whether one has finished or none has yet.
	for _, done := range []time.Duration{0, 200 * time.Millisecond} {
		h = newTickHost(2)
		h.rtt, h.fastest, h.wait, h.review = 100*time.Microsecond, done, done, h.now
		h.joinAt(h.now)
		for range 10 {
			h.joinAt(h.now.Add(200 * time.Millisecond))
		}
		if h.active.Len() != 2 {
			t.Errorf("%d dials started on a starved target next door, want 2", h.active.Len())
		}
	}
	// A plan's own number holds.
	h = newTickHost(2)
	h.mode.fixed, h.fastest, h.wait = true, time.Second, time.Second
	for range 10 {
		h.join()
	}
	if h.active.Len() != 2 {
		t.Errorf("%d dials started with maxPendingDials 2", h.active.Len())
	}
}

// What a request waited because of the bound is reported as its paced phase,
// within the blocked one: all of the wait for a dial of its own, and for a
// connection another request freed only what a dial would not have taken. With
// no bound there is none.
func TestPacedPhase(t *testing.T) {
	const service, n = 60 * time.Millisecond, 4
	srv, _, ca := tlsTarget(t, func(nethttp.ResponseWriter, *nethttp.Request) { time.Sleep(service) })
	for pending, want := range map[string]int{"1": n - 1, "0": 0, "8": 0} {
		// Dials take 100 ms and one is made at a time, so the others wait.
		a := prepared(t, &connCounts{}, map[string]string{"tls.ca_file": ca, "http2": "false", "transport_shards": "1", "max_pending_dials": pending})
		delayConnects(a, 100*time.Millisecond, 0)
		var mu sync.Mutex
		var paced int
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() {
				ph := mustExec(t, a, fmt.Sprintf("s-%d", i), "get", map[string]any{"url": srv.URL}).GetPhasesNano()
				mu.Lock()
				defer mu.Unlock()
				p, ok := ph[httpobs.PhasePaced]
				if ok {
					paced++
				}
				if p > ph[httpobs.PhaseBlocked] || ok && p < int64(20*time.Millisecond) {
					t.Errorf("max_pending_dials %s: paced %s, blocked %s", pending, time.Duration(p), time.Duration(ph[httpobs.PhaseBlocked]))
				}
			})
		}
		wg.Wait()
		if paced != want {
			t.Errorf("max_pending_dials %s: %d of %d requests paced, want %d", pending, paced, n, want)
		}
	}
	// One that gives up while its dial waits was paced too.
	a := prepared(t, &connCounts{}, map[string]string{"tls.ca_file": ca, "max_pending_dials": "1"})
	delayConnects(a, 0, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	var given atomic.Int64
	for i := range 2 {
		wg.Go(func() {
			if execCtxSession(t, a, ctx, fmt.Sprintf("s-%d", i), srv.URL).GetPhasesNano()[httpobs.PhasePaced] > 0 {
				given.Add(1)
			}
		})
	}
	wg.Wait()
	if given.Load() != 1 {
		t.Errorf("%d of 2 requests that timed out were paced, want the one whose dial waited", given.Load())
	}
}
