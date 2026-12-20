package httpadapter

import (
	"context"
	"fmt"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
)

// A per-host limit is the adapter's, split over the shards, with room
// for a shard that carries more than its even share.
func TestShardShare(t *testing.T) {
	for _, c := range []struct{ n, shards, want int }{
		{0, 4, 0}, // no limit stays none
		{12500, 1, 12500},
		{12500, 2, 6566}, // 6250 + 5% + 4: room for uneven hashing
		{12500, 3, 4379}, // 4167 (rounded up) + 5% + 4
		{1000, 8, 135},   // 125 + 5% + 4
		{200, 8, 128},    // two shards' worth of load at least
		{4000, 8, 529},   // 500 + 5% + 4
		{40, 8, 40},      // a small run: never below its own concurrency
		{100, 2, 100},    // never above n
	} {
		if got := shardShare(c.n, c.shards); got != c.want {
			t.Errorf("shardShare(%d, %d) = %d, want %d", c.n, c.shards, got, c.want)
		}
	}
}

// The run's conn_budget caps every shard's connections per host at its
// share, as does max_idle_per_host its idle pool; an explicit
// max_conns_per_host wins. Idle connections close after 10 s, or after
// idle_conn_timeout.
func TestConnBudgetPerShard(t *testing.T) {
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1", "transport_shards": "4", "conn_budget": "1000", "max_idle_per_host": "1000"}); err != nil {
		t.Fatal(err)
	}
	for i, tr := range a.transport().shards {
		if tr.MaxConnsPerHost != 266 || tr.MaxIdleConnsPerHost != 266 || tr.IdleConnTimeout != 10*time.Second {
			t.Fatalf("shard %d: max conns %d, max idle %d, idle timeout %s; want 266, 266, 10s", i, tr.MaxConnsPerHost, tr.MaxIdleConnsPerHost, tr.IdleConnTimeout)
		}
	}
	b := New()
	if err := b.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1", "conn_budget": "1000", "max_conns_per_host": "10", "idle_conn_timeout": "3s"}); err != nil {
		t.Fatal(err)
	}
	if tr := b.transport().shards[0]; tr.MaxConnsPerHost != 10 || tr.IdleConnTimeout != 3*time.Second {
		t.Fatalf("max conns %d, idle timeout %s; want 10, 3s", tr.MaxConnsPerHost, tr.IdleConnTimeout)
	}
	// max_conns_per_host 0 is no limit: it switches the run's budget off.
	c := New()
	if err := c.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1", "transport_shards": "2", "conn_budget": "1000", "max_conns_per_host": "0"}); err != nil {
		t.Fatal(err)
	}
	for i, tr := range c.transport().shards {
		if tr.MaxConnsPerHost != 0 {
			t.Fatalf("shard %d: max conns %d with max_conns_per_host 0, want 0 (no limit)", i, tr.MaxConnsPerHost)
		}
	}
	for _, bad := range []string{"0s", "-1s", "soon"} {
		if err := New().Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1", "idle_conn_timeout": bad}); err == nil {
			t.Fatalf("idle_conn_timeout %q accepted", bad)
		}
	}
}

// A burst above the budget opens no more connections than the budget,
// and the time a request waits for one is reported, as the blocked
// phase, not hidden.
func TestConnBudgetBurstWaitsAsBlocked(t *testing.T) {
	var conns atomic.Int64
	srv := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(nethttp.ResponseWriter, *nethttp.Request) {
		time.Sleep(50 * time.Millisecond)
	}))
	srv.Config.ConnState = func(_ net.Conn, s nethttp.ConnState) {
		if s == nethttp.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1", "transport_shards": "1", "conn_budget": "4"}); err != nil {
		t.Fatal(err)
	}
	const n = 12
	var wg sync.WaitGroup
	var maxBlocked atomic.Int64
	for i := range n {
		wg.Go(func() {
			out := mustExec(t, a, fmt.Sprintf("s-%d", i), "get", map[string]any{"url": srv.URL})
			if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
				t.Errorf("status %s (%s)", out.GetStatus(), out.GetErrorMessage())
			}
			b := out.GetPhasesNano()["blocked"]
			for {
				cur := maxBlocked.Load()
				if b <= cur || maxBlocked.CompareAndSwap(cur, b) {
					break
				}
			}
		})
	}
	wg.Wait()
	if c := conns.Load(); c > 4 {
		t.Fatalf("%d connections for a budget of 4", c)
	}
	if b := time.Duration(maxBlocked.Load()); b < 40*time.Millisecond {
		t.Fatalf("longest blocked phase %s; a request that waited for a connection must show the wait", b)
	}
}
