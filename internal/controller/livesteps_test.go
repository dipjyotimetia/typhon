package controller

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

func stepBuckets(vals map[int64]uint64) map[int]uint64 {
	b := map[int]uint64{}
	for v, n := range vals {
		b[iev.LiveBucket(v)] += n
	}
	return b
}

// A worker sends at most its limit of steps, those with the most ops, and
// says how many it left out.
func TestWorkerSendsTopStepsAndCountsOmitted(t *testing.T) {
	s := &workerSession{}
	s.stepLimit.Store(2)
	s.pendingSteps = map[uint32]map[int]uint64{
		1: stepBuckets(map[int64]uint64{1e6: 5}),
		2: stepBuckets(map[int64]uint64{2e6: 50}),
		3: stepBuckets(map[int64]uint64{3e6: 20}),
	}
	steps, omitted := s.takeStepLatency()
	if len(steps) != 2 || steps[0].GetMetricIndex()+1 != 2 || steps[1].GetMetricIndex()+1 != 3 || omitted != 1 {
		t.Fatalf("steps %v omitted %d", steps, omitted)
	}
	if steps, omitted := s.takeStepLatency(); steps != nil || omitted != 0 {
		t.Fatal("per-step latency sent twice")
	}
}

func stepPlan() *planv1.Plan {
	return &planv1.Plan{
		Header:    &planv1.Header{Name: "demo", HardEndOffsetNano: int64(time.Minute)},
		Scenarios: []*planv1.Scenario{{WorkloadModel: "constant:10/s", InFlightCeiling: 4}},
		Metrics: []*planv1.MetricDef{
			{Scenario: "shop", Step: "login", Measure: planv1.Measure_MEASURE_ARRIVAL_LATENCY},
			{Scenario: "shop", Step: "browse", Measure: planv1.Measure_MEASURE_ARRIVAL_LATENCY},
			{Scenario: "shop", Step: "pay", Measure: planv1.Measure_MEASURE_ARRIVAL_LATENCY},
		},
	}
}

// The controller merges the workers' per-step windows into fleet
// percentiles, ranks steps by run-long volume, shows at most --live-steps
// of them, marks the window partial when a worker left steps out, and
// exports them with bounded labels.
func TestLiveStepPercentiles(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2, LiveSteps: 2})
	if err := m.Open(operator(), stepPlan()); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	send := func(omitted uint32, steps map[uint32]map[int64]uint64) {
		var out []*workerv1.StepLatency
		for id, vals := range steps {
			out = append(out, &workerv1.StepLatency{MetricIndex: id - 1, Latency: encodeBuckets(stepBuckets(vals))})
		}
		m.mu.Lock()
		m.liveSteps.add(out, omitted, len(m.plan.GetMetrics()), m.liveStepsN*liveStepHeadroom, now)
		m.mu.Unlock()
	}
	// Two workers: login is fast on one and slow on the other; browse has
	// the most ops; pay the fewest; id 9 is not in the plan.
	send(0, map[uint32]map[int64]uint64{1: {10e6: 90}, 2: {5e6: 500}, 3: {1e6: 1}, 9: {1: 1}})
	send(0, map[uint32]map[int64]uint64{1: {500e6: 10}, 2: {5e6: 500}})
	m.mu.Lock()
	steps := m.fleetStepsLocked(now)
	m.mu.Unlock()
	if len(steps) != 2 || steps[0].GetStep() != "browse" || steps[1].GetStep() != "login" {
		t.Fatalf("steps %v", steps)
	}
	login := steps[1]
	if login.GetSampleCount() != 100 || login.GetTotalSampleCount() != 100 || login.GetPartial() {
		t.Fatalf("login %+v", login)
	}
	// 90 of 100 at 10 ms: p50 is 10 ms (merged), not either worker's alone;
	// p99 sees the slow worker.
	if d := time.Duration(login.GetP50Nano()); d < 9*time.Millisecond || d > 11*time.Millisecond {
		t.Fatalf("login p50 %s", d)
	}
	if d := time.Duration(login.GetP99Nano()); d < 450*time.Millisecond {
		t.Fatalf("login p99 %s", d)
	}
	// A worker that left a step out marks the window partial.
	send(1, map[uint32]map[int64]uint64{2: {5e6: 1}})
	rec := httptest.NewRecorder()
	m.statusCache.Store(nil)
	m.serveMetrics(rec, nil)
	body := rec.Body.String()
	for _, want := range []string{
		`typhon_controller_fleet_step_latency_seconds{scenario="shop",step="login",quantile="0.5"}`,
		`typhon_controller_fleet_step_latency_samples{scenario="shop",step="browse"} 1001`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics lack %s:\n%s", want, body)
		}
	}
	if strings.Contains(body, `step="pay"`) {
		t.Fatal("a step past --live-steps was exported")
	}
	m.mu.Lock()
	steps = m.fleetStepsLocked(now)
	m.mu.Unlock()
	if !steps[0].GetPartial() {
		t.Fatal("window not marked partial after a worker left steps out")
	}
	// The binding asks workers for headroom over the shown steps.
	reg, err := registerAs(t, m, m.plan, "w1")
	if err != nil {
		t.Fatal(err)
	}
	if got := reg.GetBinding().GetLiveStepLimit(); got != 2*liveStepHeadroom {
		t.Fatalf("live_step_limit %d", got)
	}
	off := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2, LiveSteps: -1})
	if err := off.Open(operator(), stepPlan()); err != nil {
		t.Fatal(err)
	}
	if reg, err := registerAs(t, off, off.plan, "w1"); err != nil || reg.GetBinding().GetLiveStepLimit() != 0 {
		t.Fatalf("live steps off: %v %v", reg, err)
	}
}

// Only liveStepHeadroom times the shown steps keep rolling windows; a
// step with more ops takes over the window of the tracked one with fewest.
func TestLiveStepTrackingIsBounded(t *testing.T) {
	var l liveSteps
	now := time.Now()
	add := func(id uint32, n uint64) {
		l.add([]*workerv1.StepLatency{{MetricIndex: id - 1, Latency: encodeBuckets(map[int]uint64{100: n})}}, 0, 10, 2, now)
	}
	add(1, 5)
	add(2, 3)
	add(3, 1)
	if l.tracked != 2 || l.steps[3].lat != nil {
		t.Fatalf("tracked %d, step 3 window %v", l.tracked, l.steps[3].lat)
	}
	add(3, 10)
	if l.steps[3].lat == nil || l.steps[2].lat != nil || l.steps[1].lat == nil {
		t.Fatal("the busier step did not take the quietest step's window")
	}
}
