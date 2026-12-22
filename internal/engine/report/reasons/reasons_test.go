package reasons

import (
	"strings"
	"testing"

	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
)

func TestCompute(t *testing.T) {
	lag := func() evidencev1.ValidityRecord {
		return evidencev1.ValidityRecord{Signal: "p99_scheduler_lag", Observed: 3_244_031, Limit: 2_000_000, Comparison: "lte"}
	}
	okSignal := func() evidencev1.ValidityRecord {
		return evidencev1.ValidityRecord{Signal: "missed_arrival_rate", Observed: 0, Limit: 0.001, Comparison: "lte", Passed: true}
	}
	p95 := func() evidencev1.ObjectiveRecord {
		return evidencev1.ObjectiveRecord{MetricKey: "browse.home.latency_nano", Statistic: "p95", Observed: 78_700_000, Limit: 50_000_000, Comparison: "lte"}
	}
	journeys := map[string]uint64{
		"journeys.browse.completed": 8157, "journeys.browse.failed": 415,
		"journey.failed.op_failed": 415, "journey.failed.op_failed@pay (demo.yaml:31)": 300, "journey.failed.op_failed@cart": 115,
	}
	tests := []struct {
		name  string
		in    Input
		kinds []string
		sev   []Severity
		text  []string
	}{
		{name: "pass", in: Input{Validity: []evidencev1.ValidityRecord{okSignal()}}},
		{
			// The case that motivated this: every threshold passed, the
			// run failed on journeys, and the report must say so.
			name: "journeys only", in: Input{ExitCode: 1, Counters: journeys},
			kinds: []string{KindJourneys}, sev: []Severity{Fail},
			text: []string{"415 journeys failed (4.84% of 8,572); most often op_failed at pay (demo.yaml:31) (300)."},
		},
		{
			name: "objective then journeys", in: Input{ExitCode: 1, Objectives: []evidencev1.ObjectiveRecord{p95()}, Counters: journeys},
			kinds: []string{KindObjective, KindJourneys}, sev: []Severity{Fail, Fail},
			text: []string{"browse / home p95 was 78.7 ms, limit ≤ 50 ms."},
		},
		{
			name: "invalid first", in: Input{ExitCode: 2, Validity: []evidencev1.ValidityRecord{okSignal(), lag()}, Objectives: []evidencev1.ObjectiveRecord{p95()}},
			kinds: []string{KindValidity, KindObjective}, sev: []Severity{Invalid, Fail},
			text: []string{"Scheduler lag p99 was 3.24 ms, limit ≤ 2 ms"},
		},
		{
			name: "warnings on a pass", in: Input{Counters: map[string]uint64{"journeys.a.completed": 10, "journeys.a.interrupted": 2, "journeys.a.failed": 1}, Failovers: 1},
			kinds: []string{KindJourneys, KindInterrupted, KindFailover}, sev: []Severity{Warn, Warn, Warn},
			text: []string{"1 journey failed", "2 journeys were cut off", "1 worker failed over"},
		},
		{
			name: "missing worker", in: Input{ExitCode: 2, MissingWorkers: []string{"w-3"}},
			kinds: []string{KindWorker}, sev: []Severity{Invalid}, text: []string{"Worker w-3 uploaded no evidence"},
		},
		{
			name: "tool error", in: Input{ExitCode: 3},
			kinds: []string{KindToolError}, sev: []Severity{Error},
		},
		{
			name: "unexplained exit", in: Input{ExitCode: 1},
			kinds: []string{KindUnexplained}, sev: []Severity{Fail},
		},
		{
			name: "run totals win", in: Input{ExitCode: 1, JourneysStarted: 100, JourneysFailed: 7},
			kinds: []string{KindJourneys}, sev: []Severity{Fail}, text: []string{"7 journeys failed (7% of 100)."},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Compute(tt.in)
			if len(got) != len(tt.kinds) {
				t.Fatalf("got %d reasons %+v, want kinds %v", len(got), got, tt.kinds)
			}
			for i, r := range got {
				if r.Kind != tt.kinds[i] || r.Severity != tt.sev[i] {
					t.Errorf("reason %d: %s/%s, want %s/%s", i, r.Kind, r.Severity, tt.kinds[i], tt.sev[i])
				}
			}
			for i, want := range tt.text {
				if !strings.Contains(got[i].Message, want) {
					t.Errorf("reason %d: %q lacks %q", i, got[i].Message, want)
				}
			}
		})
	}
}

func TestObservedAndLimitCarried(t *testing.T) {
	rs := Compute(Input{ExitCode: 1, Objectives: []evidencev1.ObjectiveRecord{{MetricKey: "a.b.latency_nano", Statistic: "p99", Observed: 3, Limit: 2, Comparison: "lte"}}})
	if len(rs) != 1 || rs[0].Observed == nil || *rs[0].Observed != 3 || *rs[0].Limit != 2 || rs[0].Subject != "a.b.latency_nano" || rs[0].Statistic != "p99" {
		t.Fatalf("%+v", rs)
	}
}

func TestTopFailure(t *testing.T) {
	f, ok := TopFailure(map[string]uint64{"journey.failed.timeout": 9, "journey.failed.timeout@a": 4, "journey.failed.timeout@b": 5})
	if !ok || f.Step != "b" || f.Count != 5 || f.Reason != "timeout" {
		t.Errorf("%+v", f)
	}
	f, ok = TopFailure(map[string]uint64{"journey.failed.check": 3})
	if !ok || f.Step != "" || f.Count != 3 {
		t.Errorf("%+v", f)
	}
	if _, ok := TopFailure(nil); ok {
		t.Error("top failure of nothing")
	}
}

// A latency objective that failed because every request failed says so,
// and a queue-wait failure names the fix.
func TestReasonTextNamesTheCause(t *testing.T) {
	key := "s.get.latency_nano"
	rs := Compute(Input{ExitCode: 2,
		Validity:   []evidencev1.ValidityRecord{{Signal: "p99_queue_wait", Observed: 3e9, Limit: 2e6, Comparison: "lte"}},
		Objectives: []evidencev1.ObjectiveRecord{{MetricKey: key, Statistic: "p95", Observed: 400_000, Limit: 50e6, Comparison: "lt"}},
		Counters:   map[string]uint64{key + ".total": 10, key + ".errors": 10},
	})
	if len(rs) != 2 {
		t.Fatalf("reasons %+v", rs)
	}
	if !strings.Contains(rs[0].Message, "--executors") || !strings.Contains(rs[0].Message, "inFlight") {
		t.Fatalf("queue wait reason %q does not name the fix", rs[0].Message)
	}
	if !strings.Contains(rs[1].Message, "every request failed") {
		t.Fatalf("objective reason %q does not say every request failed", rs[1].Message)
	}
}

// Queue wait and scheduler lag delay arrivals; they do not by themselves
// lower the rate the target saw, and lag appears from contention below
// full CPU use, so the advice must not claim fewer requests or ask only
// for more CPU.
func TestTimingHintsSayLateNotFewer(t *testing.T) {
	q := SignalHint("p99_queue_wait")
	for _, want := range []string{"sent late", "may still have seen the planned rate", "in_flight_ceiling_hit", "spare CPU"} {
		if !strings.Contains(q, want) {
			t.Errorf("queue wait hint lacks %q: %s", want, q)
		}
	}
	if strings.Contains(q, "less than the planned rate") {
		t.Errorf("queue wait hint claims a lower rate: %s", q)
	}
	l := SignalHint("p99_scheduler_lag")
	for _, want := range []string{"woke late", "below full CPU use", "spare cores", "fewer processes"} {
		if !strings.Contains(l, want) {
			t.Errorf("scheduler lag hint lacks %q: %s", want, l)
		}
	}
	if strings.Contains(l, "more CPU") {
		t.Errorf("scheduler lag hint asks for more CPU: %s", l)
	}
}

// A wake delay p99 over 2 ms is a warning while the p99_wake_delay gate
// did not fail the run: under the gate's limit, or with the gate off. A
// failed gate's own record speaks for it, and a delay under 2 ms says
// nothing.
func TestWakeDelayWarning(t *testing.T) {
	over := float64(3_000_000)
	gated := []evidencev1.ValidityRecord{{Signal: "p99_wake_delay", Observed: over, Limit: 5_000_000, Comparison: "lte", Passed: true}}
	rs := Compute(Input{WakeDelayP99: over, Validity: gated})
	if len(rs) != 1 || rs[0].Kind != KindWakeDelay || rs[0].Severity != Warn {
		t.Fatalf("reasons %+v", rs)
	}
	for _, want := range []string{"3 ms", "over 2 ms", "valid up to the p99_wake_delay gate (5 ms)", "spare cores"} {
		if !strings.Contains(rs[0].Message, want) {
			t.Errorf("warning lacks %q: %s", want, rs[0].Message)
		}
	}
	rs = Compute(Input{WakeDelayP99: over})
	if len(rs) != 1 || !strings.Contains(rs[0].Message, "gate, off here") {
		t.Fatalf("gate off: %+v", rs)
	}
	if rs := Compute(Input{WakeDelayP99: 1_000_000, Validity: gated}); len(rs) != 0 {
		t.Fatalf("under 2 ms: %+v", rs)
	}
	gated[0].Observed, gated[0].Passed = 8_000_000, false
	rs = Compute(Input{ExitCode: 2, WakeDelayP99: 8_000_000, Validity: gated})
	if len(rs) != 1 || rs[0].Severity != Invalid || !strings.Contains(rs[0].Message, "Generator wake delay p99") || !strings.Contains(rs[0].Message, "its own delay") {
		t.Fatalf("gate failed: %+v", rs)
	}
}

// A p99_wake_delay gate set with --gate that failed because nothing was
// measured says so, instead of "was -1 ns, limit <= 5 ms". The default
// gate passes then, and gives no reason.
func TestWakeDelayNotMeasured(t *testing.T) {
	for _, obs := range []float64{-1, 0} { // 0: bundles from before the marker
		v := []evidencev1.ValidityRecord{{Signal: "p99_wake_delay", Observed: obs, Limit: 5_000_000, Comparison: "lte", Passed: false}}
		rs := Compute(Input{ExitCode: 2, Validity: v})
		if len(rs) != 1 || rs[0].Severity != Invalid || rs[0].Observed != nil {
			t.Fatalf("reasons %+v", rs)
		}
		for _, want := range []string{"not measured", "Linux", "the gate set for it"} {
			if !strings.Contains(rs[0].Message, want) {
				t.Errorf("reason lacks %q: %s", want, rs[0].Message)
			}
		}
	}
	v := []evidencev1.ValidityRecord{{Signal: "p99_wake_delay", Observed: -1, Limit: 5_000_000, Comparison: "lte", Passed: true}}
	if rs := Compute(Input{Validity: v}); len(rs) != 0 {
		t.Fatalf("default gate, not measured: %+v", rs)
	}
}

// In a fleet the warning reads the worst worker's wake delay, not the
// merged series, where one saturated worker is diluted by the rest.
func TestWakeDelayWarningWorstWorker(t *testing.T) {
	in := Input{}.WithWakeDelay(400_000, map[string]int64{"w1": 300_000, "w2": 30_000_000, "w3": 200_000})
	rs := Compute(in)
	if len(rs) != 1 || rs[0].Kind != KindWakeDelay || rs[0].Subject != "worker:w2:p99_wake_delay" {
		t.Fatalf("reasons %+v", rs)
	}
	for _, want := range []string{"30 ms on worker w2", "that worker"} {
		if !strings.Contains(rs[0].Message, want) {
			t.Errorf("warning lacks %q: %s", want, rs[0].Message)
		}
	}
	if rs := Compute(Input{}.WithWakeDelay(400_000, nil)); len(rs) != 0 {
		t.Fatalf("standalone under the limit: %+v", rs)
	}
	if in := (Input{}).WithWakeDelay(5_000_000, nil); in.WakeDelayP99 != 5_000_000 || in.WakeDelayWorker != "" {
		t.Fatalf("standalone: %+v", in)
	}
}

// The gate's reason says what was cut and blames the target only for what
// it left unanswered; journeys cut in think time are reported apart.
func TestInterruptedReasons(t *testing.T) {
	failed := []evidencev1.ValidityRecord{{Signal: "interrupted_journey_rate", Observed: 0.4, Limit: 0.05, Comparison: "lte"}}
	for _, tc := range []struct {
		name      string
		in        Input
		want, not []string
	}{
		{"think time only", Input{Counters: map[string]uint64{"started": 3067, "interrupted": 1178, "interrupted.between_requests": 1172, "ops.cut_off": 6}},
			[]string{"1,178 journeys were cut off at the hard end", "1,172 of them between requests", "gracefulStop longer than the journey", "6 with a request in flight"}, []string{"left unanswered"}},
		{"in flight, target answering", Input{ExitCode: 2, Validity: failed, Counters: map[string]uint64{"started": 100, "interrupted": 40, "interrupted.between_requests": 0, "ops.cut_off": 40}},
			[]string{"40 journeys were cut off with a request in flight"}, []string{"The target left", "between requests"}},
		{"hung target", Input{ExitCode: 2, Validity: failed, Counters: map[string]uint64{"started": 100, "interrupted": 40, "interrupted.between_requests": 0, "ops.failed.cut_off": 40}},
			[]string{"The target left 40 requests unanswered through the whole graceful stop"}, nil},
		{"old evidence", Input{ExitCode: 2, Validity: failed, Counters: map[string]uint64{"started": 100, "interrupted": 40}},
			[]string{"do not record whether they were waiting"}, []string{"with a request in flight", "The target left"}},
	} {
		var all string
		for _, r := range Compute(tc.in) {
			all += r.Message + "\n"
		}
		for _, w := range tc.want {
			if !strings.Contains(all, w) {
				t.Errorf("%s: no %q in\n%s", tc.name, w, all)
			}
		}
		for _, w := range tc.not {
			if strings.Contains(all, w) {
				t.Errorf("%s: %q in\n%s", tc.name, w, all)
			}
		}
	}
}
