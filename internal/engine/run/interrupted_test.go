package run

import (
	"context"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dipjyotimetia/typhon/internal/engine/interp"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// hung2 is step h under the name a fork enters, b.
func hung2(step string) string { return strings.Replace(step, "name: h", "name: b", 1) }

// Journeys cut in think time do not make a run invalid (round 3, R1); ones
// cut with a request in flight, for whatever reason it is unanswered, do.
func TestInterruptedGateCountsJourneysInFlight(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/ok", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("/fail", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) })
	mux.HandleFunc("/hang", func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	mux.HandleFunc("/reset", func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) })
	srv := httptest.NewUnstartedServer(mux)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.Start()
	t.Cleanup(srv.Close)
	get := func(name, path string) string {
		return "      - {name: " + name + ", op: http, kind: get, url: '" + srv.URL + path + "', onError: continue}\n"
	}
	hung := strings.Replace(get("h", "/hang"), "op: http", "op: http, timeout: 200ms", 1)
	refused := "      - {name: r, op: http, kind: get, url: 'http://127.0.0.1:1/', onError: continue}\n"
	think := "      - pause: 30s\n"
	for _, tc := range []struct {
		name, options, steps string
		idle                 bool
	}{
		{"think time", "", get("a", "/ok") + think, true},
		{"think time before the first request", "", think + get("a", "/ok"), true},
		{"think time after a tolerated failure", "", get("a", "/fail") + think, true},
		// The last request got no answer: the target hangs or is gone, and
		// the pause after it does not change that.
		{"think time after a timeout", "", hung + think, false},
		{"think time after a refused connection", "", refused + think, false},
		{"think time after a reset", "", get("x", "/reset") + think, false},
		{"answered after a timeout", "", hung + get("a", "/ok") + think, true},
		{"a branch ends on a timeout", "", "      - fork: {entry: b}\n      - pause: 30s\n      - join: true\n      - end: true\n" + hung2(hung) + "      - end: true\n", false},
		{"a joined branch ended on a timeout", "", "      - fork: {entry: b}\n      - join: true\n" + think + "      - end: true\n" + hung2(hung) + "      - end: true\n", false},
		{"a branch answered after the journey's timeout", "", hung + "      - fork: {entry: b}\n      - join: true\n" + think + "      - end: true\n" + get("b", "/ok") + "      - end: true\n", true},
		{"hung request", "", get("a", "/ok") + get("b", "/hang"), false},
		// One user holds the only connection; the rest wait for it.
		{"waiting for a connection", "adapters: {http: {maxConnsPerHost: 1}}\n", get("b", "/hang"), false},
		{"one branch thinks, one hangs", "", "      - fork: {entry: b}\n      - pause: 30s\n      - join: true\n      - end: true\n" + get("b", "/hang") + "      - end: true\n", false},
		{"every branch thinks", "", "      - fork: {entry: b}\n      - pause: 30s\n      - join: true\n      - end: true\n" + get("b", "/ok") + think + "      - end: true\n", true},
		{"waiting for a correlated reply", "", get("a", "/ok") + "      - awaitReg: {key: never, slot: 0}\n      - await: {slot: 0, timeout: 30s}\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			plan := compileYAML(t, "name: cut\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\n"+tc.options+"scenarios:\n"+
				"  - name: s\n    workload: vus:10\n    slots: 1\n    gracefulStop: 200ms\n    steps:\n"+tc.steps)
			sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}})
			if err != nil {
				t.Fatal(err)
			}
			c := sum.Counters
			if sum.Interrupted != 10 || c["interrupted"] != 10 {
				t.Fatalf("interrupted %d (counter %d), want all 10 users", sum.Interrupted, c["interrupted"])
			}
			between, ok := c[verdict.InterruptedBetweenRequests]
			rate, passed, _ := validity(sum.Report, "interrupted_journey_rate")
			if tc.idle && (between != 10 || rate != 0 || !passed) {
				t.Fatalf("between requests %d, gate %v passed %v: nothing was in flight", between, rate, passed)
			}
			if !tc.idle && (!ok || between != 0 || rate != 1 || passed || sum.ExitCode != 2) {
				t.Fatalf("between requests %d (written %v), gate %v passed %v, exit %d: every journey was waiting for the target", between, ok, rate, passed, sum.ExitCode)
			}
		})
	}
}

// A journey that had already failed an assertion and was waiting for a
// branch when the cut came failed; it was not interrupted.
func TestFailedBeforeTheCutIsFailed(t *testing.T) {
	var tally journeyTally
	tally.op(&interp.OpSample{OK: true, Completed: 5}, false)
	tally.op(&interp.OpSample{ErrorClass: interp.CutOffClass, Completed: 100}, true)
	ok, interrupted := tally.classify(interp.Result{Status: interp.StatusFailed, Reason: "assert"}, nil, true, func() int64 { return 100 })
	if ok || interrupted {
		t.Fatalf("ok %v interrupted %v, want failed", ok, interrupted)
	}
	if ok, interrupted = tally.classify(interp.Result{Status: interp.StatusAborted}, nil, true, func() int64 { return 100 }); ok || !interrupted {
		t.Fatalf("aborted: ok %v interrupted %v", ok, interrupted)
	}
}
