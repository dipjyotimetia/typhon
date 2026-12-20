package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// A journey that forks has a request in flight per branch at once, on one
// session. The default HTTP connection cap is sized by journeys, so it
// made the branches wait for each other's connections, and the wait was
// reported as the target's latency in a passing run (40 journeys of a
// main request and two branches against a 100 ms server: p99 204 ms,
// blocked 39 ms on average). A plan with a fork gets no default cap.
func TestForkedBranchesAreNotCappedByJourneys(t *testing.T) {
	var inFlight, peak atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := inFlight.Add(1)
		for {
			cur := peak.Load()
			if n <= cur || peak.CompareAndSwap(cur, n) {
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
		inFlight.Add(-1)
	}))
	t.Cleanup(srv.Close)
	get := func(name string) string {
		return "      - name: " + name + "\n        op: http\n        kind: get\n        url: " + srv.URL + "/" + name + "\n        timeout: 5s\n"
	}
	// One pool, so a cap would be exactly the run's concurrency (40).
	plan := compileYAML(t, "name: forkconns\nseed: 1\nhardEnd: 1500ms\nallowHosts: [127.0.0.1]\n"+
		"adapters:\n  http: {transportShards: 1}\n"+
		"scenarios:\n"+
		"  - name: s\n    workload: constant:350/s\n    overload: Drop\n    slots: 1\n    inFlight: 40\n    steps:\n"+
		"      - fork: {entry: a}\n      - fork: {entry: b}\n"+
		get("main")+
		"      - join: true\n      - end: true\n"+
		get("a")+"      - end: true\n"+
		get("b")+"      - end: true\n"+
		"metrics:\n  - {scenario: s, step: main, measure: latency_nano}\n")
	if !planForks(plan) {
		t.Fatal("planForks: false for a plan that forks")
	}
	out := filepath.Join(t.TempDir(), "out")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: out, AllowHosts: []string{"127.0.0.1"}, Executors: 40})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Dispatched == 0 {
		t.Fatal("nothing ran")
	}
	if p := peak.Load(); p <= 40 {
		t.Fatalf("server saw at most %d requests at once for 40 journeys of 3 requests each: the branches were capped by the journey count", p)
	}
	if _, p50 := readHist(t, out, "s.main.latency_nano"); p50 > int64(150*time.Millisecond) {
		t.Fatalf("main p50 %s against a 100 ms server: a connection wait was counted as latency", time.Duration(p50))
	}
}
