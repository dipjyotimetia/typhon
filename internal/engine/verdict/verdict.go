// Package verdict judges a run: it evaluates the plan's thresholds and the
// validity gates against the run's counters and histograms, and folds them
// into the run's verdict (pass, fail or invalid) and exit code. It also
// renders a verdict as JSON records and as a verdict-only HTML page.
package verdict

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/slo"
	"github.com/dipjyotimetia/typhon/internal/plantoken"
)

// Gate is a validity limit on one counter signal.
type Gate struct {
	Comparison string
	Limit      float64
	// Explicit marks a gate the operator set (--gate signal=...). It
	// matters only for a signal the run could not measure (the wake-delay
	// probe on a platform without it): a default gate then passes and is
	// recorded as not measured, an explicit one fails, since the operator
	// asked for a judgement that cannot be made.
	Explicit bool `json:",omitempty"`
}

// Input is a finished run plus the gates and objective plan to judge.
type Input struct {
	Plan       *planv1.Plan
	Counters   map[string]uint64
	Histograms map[string]*hdr.Histogram
	Gates      map[string]Gate
	// Partial marks counters and histograms read while the run is still
	// going (abortOnFail checks them every second). Rules that only hold
	// for a finished run are not applied then: NoSuccesses would read a
	// series whose first request failed as "every request failed" and
	// abort the run on its first error.
	Partial bool
}

// Report is the validity-then-objective verdict.
// Exit codes: 0 pass, 1 objective fail, 2 invalid, 3 tool error.
type Report struct {
	Validity   []evidencev1.ValidityRecord
	Objectives []evidencev1.ObjectiveRecord
	ExitCode   int
	Invalid    bool
	// ObjectiveFail is true when an objective (a threshold, an enforced
	// SLO or an abortOnFail threshold) failed.
	ObjectiveFail bool
	// JourneyFail is true when failed journeys that no SLO covers failed
	// an otherwise passing run (exit 1 with every objective met).
	JourneyFail bool
}

// DefaultGates are the TIMING.md starting limits. Misses are per arrival,
// interruptions per started journey, and backpressure per worker runtime.
//
// p99_queue_wait bounds how long arrivals wait for a free executor after
// the scheduler hands them over. An executor pool that cannot keep up
// queues arrivals instead of dropping them, so the rate the target sees
// falls below the plan while no arrival counts as missed; this gate makes
// such a run invalid (ADR-022). Its budget (5 ms) is wider than the
// scheduler lag's (2 ms): the timing thread spins to its deadline, while a
// queued arrival needs a goroutine hand-off that the Go scheduler can
// delay by a few milliseconds on a busy machine, and a pool that cannot
// keep up queues for tens of milliseconds and more.
func DefaultGates() map[string]Gate {
	return map[string]Gate{
		"missed_arrival_rate":                {Comparison: "lte", Limit: 0.001},
		"p99_scheduler_lag":                  {Comparison: "lte", Limit: 2_000_000},
		"p99_queue_wait":                     {Comparison: "lte", Limit: QueueWaitLimit},
		"p99_wake_delay":                     {Comparison: "lte", Limit: WakeDelayGateLimit},
		"in_flight_ceiling_hit":              {Comparison: "lte", Limit: 0},
		"adapter_backpressure_time_fraction": {Comparison: "lte", Limit: 0.01},
		"interrupted_journey_rate":           {Comparison: "lte", Limit: 0.05},
		GeneratorResourceFaults:              {Comparison: "lte", Limit: 0},
	}
}

// GeneratorTimingSignals are the default gates that judge the generator's
// own timing rather than the target: scheduler lag, queue wait and wake
// delay. They read how busy the machine running Typhon is, so a run on a
// machine shared with other CPU-bound work (a test suite under the race
// detector) can fail them while the target was measured correctly.
var GeneratorTimingSignals = []string{"p99_scheduler_lag", "p99_queue_wait", "p99_wake_delay"}

// WithoutGeneratorTiming returns a copy of gates without the generator
// timing gates (GeneratorTimingSignals). It is for tests and embedders
// whose run is not about generator health; a gate test keeps the defaults.
func WithoutGeneratorTiming(gates map[string]Gate) map[string]Gate {
	out := maps.Clone(gates)
	if out == nil {
		out = map[string]Gate{}
	}
	for _, s := range GeneratorTimingSignals {
		delete(out, s)
	}
	return out
}

// GeneratorResourceFaults is the validity signal for operations that failed
// because the generator ran out of its own resources (open files, local
// ports: error class generator_fault). Those failures are not the target's,
// so a run with any is invalid, not failed.
const GeneratorResourceFaults = "generator_resource_faults"

// CIGates are DefaultGates loosened for shared CI runners and laptops,
// where timer jitter of a few milliseconds is normal: scheduler lag p99 up
// to 10 ms, queue wait p99 up to 20 ms, wake delay p99 up to 10 ms and up
// to 1% missed arrivals. The other gates are unchanged.
func CIGates() map[string]Gate {
	g := DefaultGates()
	g["p99_scheduler_lag"] = Gate{Comparison: "lte", Limit: 10_000_000}
	g["p99_queue_wait"] = Gate{Comparison: "lte", Limit: CIQueueWaitLimit}
	g["p99_wake_delay"] = Gate{Comparison: "lte", Limit: CIWakeDelayGateLimit}
	g["missed_arrival_rate"] = Gate{Comparison: "lte", Limit: 0.01}
	return g
}

// Evaluate judges validity gates first, then objective thresholds.
// A failed validity gate forces exit code 2 even when an objective also fails.
// An unknown objective statistic forces exit code 3 when validity passed.
func Evaluate(in Input) Report {
	validity := make([]evidencev1.ValidityRecord, 0)
	signals := make([]string, 0, len(in.Gates))
	for sig := range in.Gates {
		signals = append(signals, sig)
	}
	slices.Sort(signals)

	invalid := false
	for _, sig := range signals {
		g := in.Gates[sig]
		observed := gateObserved(sig, in)
		cmp := normalizeComparison(g.Comparison)
		passed := compare(cmp, observed, g.Limit) || smallSampleAllowance(sig, cmp, g.Limit, in)
		if unmeasured(sig, in) {
			// Not measured: an empty series would read as 0, a value it
			// never had. The record says not measured (NotMeasuredValue).
			// A default gate passes on it, as other default gates do
			// where a run has no data (scheduler lag in a closed-loop
			// run); one the operator set fails, since it would pass on
			// nothing. While the run is still going no verdict is made.
			observed = NotMeasuredValue
			passed = in.Partial || !g.Explicit
		}
		if !passed {
			invalid = true
		}
		validity = append(validity, evidencev1.ValidityRecord{
			Signal:     sig,
			Observed:   observed,
			Limit:      g.Limit,
			Comparison: cmp,
			Passed:     passed,
		})
	}

	objectives := make([]evidencev1.ObjectiveRecord, 0)
	objectiveFail := false
	toolError := false
	var thresholds []*planv1.Threshold
	if in.Plan != nil {
		thresholds = in.Plan.GetThresholds()
	}
	for i := range thresholds {
		th := thresholds[i]
		if th == nil {
			toolError = true
			continue
		}
		key, keyOK := metricKey(in.Plan, th.GetMetricIndex())
		cmp := normalizeComparison(plantoken.ComparisonToken(th.GetComparison()))
		stat := plantoken.ThresholdStatistic(th)
		if !keyOK {
			toolError = true
			objectives = append(objectives, evidencev1.ObjectiveRecord{
				ThresholdId: uint32(i),
				Statistic:   stat,
				Limit:       th.GetLimit(),
				Comparison:  cmp,
				Passed:      false,
			})
			continue
		}
		series := SeriesName(key, th.GetWindow())
		counter := series
		if m := in.Plan.Metrics[th.GetMetricIndex()]; m.GetMeasure() == planv1.Measure_MEASURE_CHECKS {
			series = CheckSeries(m.GetStep(), th.GetWindow())
			counter = series
			if stat == "count" {
				counter += ".total"
			}
		}
		observed, known, empty := statistic(stat, counter, in)
		if _, werr := ParseWindow(th.GetWindow()); werr != nil {
			known = false
		}
		// A report-only SLO is evaluated and recorded, never a gate: its
		// record passes whatever it observed (the SLO report shows whether
		// it was met).
		reportOnly := false
		if spec, ok := slo.Parse(stat); ok && !spec.Enforced {
			reportOnly = true
		}
		if !known || !KnownComparison(cmp) {
			toolError = true
			objectives = append(objectives, evidencev1.ObjectiveRecord{
				ThresholdId: uint32(i),
				MetricKey:   series,
				Statistic:   stat,
				Limit:       th.GetLimit(),
				Comparison:  cmp,
				Passed:      false,
			})
			continue
		}
		if empty && reportOnly {
			objectives = append(objectives, evidencev1.ObjectiveRecord{
				ThresholdId: uint32(i),
				MetricKey:   series,
				Statistic:   stat,
				Limit:       th.GetLimit(),
				Comparison:  cmp,
				Passed:      true,
			})
			continue
		}
		if empty {
			// No samples: a latency objective cannot pass on nothing.
			objectiveFail = true
			objectives = append(objectives, evidencev1.ObjectiveRecord{
				ThresholdId: uint32(i),
				MetricKey:   series,
				Statistic:   stat,
				Limit:       th.GetLimit(),
				Comparison:  cmp,
				Passed:      false,
			})
			continue
		}
		passed := compare(cmp, observed, th.GetLimit()) || reportOnly
		// A latency objective over a series whose every op failed has
		// only fail-fast samples (a refused connection, an immediate
		// error): a fast p95 there says nothing about the target, so it
		// fails rather than passing on them (ADR-022).
		if passed && !reportOnly && !in.Partial && NoSuccesses(stat, counter, in.Counters) {
			passed = false
		}
		if !passed {
			objectiveFail = true
		}
		objectives = append(objectives, evidencev1.ObjectiveRecord{
			ThresholdId: uint32(i),
			MetricKey:   series,
			Statistic:   stat,
			Observed:    observed,
			Limit:       th.GetLimit(),
			Comparison:  cmp,
			Passed:      passed,
		})
	}

	exit := 0
	switch {
	case invalid:
		exit = 2
	case toolError:
		exit = 3
	case objectiveFail:
		exit = 1
	}
	return Report{
		Validity:      validity,
		Objectives:    objectives,
		ExitCode:      exit,
		Invalid:       invalid,
		ObjectiveFail: objectiveFail,
	}
}

// JourneyMeasure is the MetricDef measure of a scenario's journeys, which
// only SLOs read: the compiler adds such a metric for a slos: entry
// without a step. The engine records journeys whatever the metrics say.
const JourneyMeasure = "journeys"

// Statistics lists the threshold statistics Evaluate understands.
// Percentiles, min, max and mean read the metric's histogram (nanoseconds
// for time measures). count is operations measured, errors is failed
// operations and error_rate is errors over all operations of the step.
//
// rate is the pass fraction of soft checks (metric measure "checks").
var Statistics = []string{"count", "errors", "error_rate", "rate", "min", "max", "mean", "p50", "p75", "p90", "p95", "p99", "p999"}

// KnownStatistic reports whether stat is in Statistics, or is an SLO
// statistic (see package slo) the compiler writes for a slos: entry.
func KnownStatistic(stat string) bool {
	if _, ok := slo.Parse(stat); ok {
		return true
	}
	return slices.Contains(Statistics, stat)
}

// KnownComparison reports whether a (normalized) comparison is supported.
func KnownComparison(cmp string) bool {
	switch normalizeComparison(cmp) {
	case "lte", "lt", "gte", "gt":
		return true
	}
	return false
}

// SeriesName is the recorder series a threshold reads: the metric key, or
// the key restricted to a time window ("key@10s..").
func SeriesName(key, window string) string {
	if window == "" {
		return key
	}
	return key + "@" + window
}

// CheckSeries keeps windowed checks outside the namespace of arbitrary check names.
func CheckSeries(name, window string) string {
	key := "checks"
	if window != "" {
		key = "window." + window + ".checks"
	}
	if name != "" {
		key += "." + name
	}
	return key
}

// NoSuccesses reports whether stat is a latency statistic (a percentile,
// min, max or mean) over a series that ran operations and none of them
// succeeded. The series' samples then time failures only.
func NoSuccesses(stat, series string, counters map[string]uint64) bool {
	switch stat {
	case "min", "max", "mean":
	default:
		if _, ok := percentiles[stat]; !ok {
			return false
		}
	}
	total, ok := counters[series+".total"]
	return ok && total > 0 && counters[series+".errors"] >= total
}

var percentiles = map[string]float64{"p50": 50, "p75": 75, "p90": 90, "p95": 95, "p99": 99, "p999": 99.9}

// statistic computes stat over series. known is false for an unsupported
// statistic; empty is true when there is nothing to compute it over.
func statistic(stat, series string, in Input) (observed float64, known, empty bool) {
	var h *hdr.Histogram
	if in.Histograms != nil {
		h = in.Histograms[series]
	}
	switch stat {
	case "count":
		// Every operation of the step, failures without a latency sample
		// included (.total). The bare series counter counts only timed
		// samples; bundles from before .total fall back to it.
		if n, ok := in.Counters[series+".total"]; ok {
			return float64(n), true, false
		}
		return float64(in.Counters[series]), true, false
	case "errors":
		// Like error_rate and the latency statistics: a step that ran no
		// operation has no error count to judge, so the threshold fails
		// rather than passing on "0 errors".
		if in.Counters[series+".total"] == 0 {
			return 0, true, true
		}
		return float64(in.Counters[series+".errors"]), true, false
	case "error_rate":
		total := in.Counters[series+".total"]
		if total == 0 {
			return 0, true, true
		}
		return float64(in.Counters[series+".errors"]) / float64(total), true, false
	case "rate":
		total := in.Counters[series+".total"]
		if total == 0 {
			return 0, true, true
		}
		return float64(in.Counters[series+".pass"]) / float64(total), true, false
	}
	if slo.IsStatistic(stat) {
		spec, ok := slo.Parse(stat)
		if !ok {
			return 0, false, false
		}
		good, valid := slo.Count(spec, series, slo.Source{Counters: in.Counters, Histograms: in.Histograms})
		if valid == 0 {
			return 0, true, true
		}
		return float64(good) / float64(valid), true, false
	}
	if !KnownStatistic(stat) {
		return 0, false, false
	}
	if h == nil || h.TotalCount() == 0 {
		return 0, true, true
	}
	switch stat {
	case "min":
		return float64(h.Min()), true, false
	case "max":
		return float64(h.Max()), true, false
	case "mean":
		return h.Mean(), true, false
	}
	return float64(h.ValueAtPercentile(percentiles[stat])), true, false
}

// KnownSignal reports whether sig is a validity signal Evaluate can judge:
// one of the computed signals, or a counter the engine writes. Any other
// signal would read an absent counter as zero and always pass.
func KnownSignal(sig string) bool {
	switch sig {
	case "missed_arrival_rate", "p99_scheduler_lag", "p99_queue_wait", "p99_wake_delay", "adapter_backpressure_time_fraction", "interrupted_journey_rate", GeneratorResourceFaults:
		return true
	}
	if slices.Contains(gateCounters, sig) {
		return true
	}
	if code, ok := strings.CutPrefix(sig, "ops.status."); ok {
		n, err := strconv.ParseInt(code, 10, 32)
		return err == nil && n != 0 && strconv.FormatInt(n, 10) == code
	}
	if cause, ok := strings.CutPrefix(sig, "missed_arrival."); ok {
		return slices.Contains([]string{"hard_end", "cancelled", "queue_full", "drop_policy", "executor_stalled", "in_flight_ceiling", "queue_blocked"}, cause)
	}
	if class, ok := strings.CutPrefix(sig, "ops.failed."); ok {
		return slices.Contains(failureClasses, class)
	}
	return false
}

// gateCounters are counters a validity gate may name.
var gateCounters = []string{
	"in_flight_ceiling_hit", "credit_starvation", "socket_errors", "missed", "missed_arrival",
	"dropped", "paused", "interrupted", InterruptedBetweenRequests, "started", "arrivals.truncated", "arrivals.beyond_end", "vu_iterations_not_run", "ops.failed", "ops.errors", "ops.ok", "journey.failed",
	"scheduled", "dispatched", "completed", "ops.cut_off", "ops.completed_after_timeout",
}

// failureClasses are the error classes a gate may name as ops.failed.<class>.
var failureClasses = opmeta.FailureClasses()

// QueueWaitLimit is the default p99_queue_wait gate, in nanoseconds, and
// CIQueueWaitLimit the CI profile's.
const (
	QueueWaitLimit   = 5_000_000
	CIQueueWaitLimit = 20_000_000
)

// QueueWaitSeries is the histogram of how long arrivals waited in the
// executor queue before an executor picked them up.
const QueueWaitSeries = "queue_wait_nano"

// WakeDelaySeries is the histogram of the generator's wake delay: how
// late a probe goroutine ran after a kernel timer it waited on in the
// network poller expired, as a response would wait for its executor (see
// run.wakeDelaySeries). The p99_wake_delay gate reads its p99.
const WakeDelaySeries = "wake_delay_nano"

// WakeDelayLimit, in nanoseconds, is where a run's summary warns about
// the generator's wake delay: above it the latency tail carries a
// noticeable share of the generator's own delay, though the run is still
// valid until the p99_wake_delay gate's limit.
const WakeDelayLimit = 2_000_000

// WakeDelayGateLimit is the default p99_wake_delay gate, in nanoseconds,
// and CIWakeDelayGateLimit the CI profile's (ADR-037).
//
// On a machine that runs nothing else the p99 stayed at 0.1-0.7 ms from
// 1,000 to 15,000 req/s on 1 to 3 cores, and a saturated generator (1,000
// closed-loop users with no think time on 2 cores) read 37-55 ms. At
// 2 ms, the scheduler lag's limit, the gate also failed healthy runs while
// other processes took the CPU: Typhon's own test suite run in parallel
// made eight valid runs invalid on it alone. The default sits at 5 ms,
// like the queue wait's, which other processes' load does not reach on a
// busy machine (see ADR-037 for the measurements) and a starved
// generator passes by an order of magnitude. A p99 between
// WakeDelayLimit and the gate is a warning.
const (
	WakeDelayGateLimit   = 5_000_000
	CIWakeDelayGateLimit = 10_000_000
)

// NotMeasuredValue is the observed value of a validity record whose signal
// the run could not measure (p99_wake_delay without wake_delay_nano
// samples): no measurement can be negative, so it cannot be read as one.
const NotMeasuredValue = -1

// LagSeries is the histogram a p99 timing gate reads: scheduler lag,
// queue wait or wake delay. ok is false for any other signal.
func LagSeries(sig string) (series string, ok bool) {
	switch sig {
	case "p99_scheduler_lag":
		return "scheduler_lag_nano", true
	case "p99_queue_wait":
		return QueueWaitSeries, true
	case "p99_wake_delay":
		return WakeDelaySeries, true
	}
	return "", false
}

// MinLagSamples is the sample count from which the p99 scheduler lag is a
// real 99th percentile. Below it the nearest-rank p99 is the largest sample,
// so one descheduling blip on a light or short run would decide the gate.
const MinLagSamples = 100

// MinInterruptedJourneys is how many journeys may be cut off at the hard end
// with a request in flight before interrupted_journey_rate is judged: one
// journey caught by the cut is an edge effect, not evidence that the
// target stopped answering.
const MinInterruptedJourneys = 1

// SchedulerLagP99 is the p99 scheduler lag the gate reports: the
// histogram's 99th percentile, the same value a summary shows for the
// scheduler_lag_nano series. Zero for an empty histogram.
func SchedulerLagP99(h *hdr.Histogram) float64 {
	if h == nil || h.TotalCount() == 0 {
		return 0
	}
	return float64(h.ValueAtPercentile(99))
}

// countAbove is how many recorded values exceed limit.
func countAbove(h *hdr.Histogram, limit float64) int64 {
	if h == nil {
		return 0
	}
	var n int64
	for _, b := range h.Distribution() {
		if float64(b.From) > limit {
			n += b.Count
		}
	}
	return n
}

// smallSampleAllowance passes an "lte" gate whose statistic is not yet
// meaningful at the sample size. The observed value is still the one
// reported, so summary and gate agree; only the pass rule is relaxed:
//
//   - p99_scheduler_lag with fewer than MinLagSamples samples passes when
//     at most one sample is over the limit. Two or more is systematic lag
//     and fails, so short runs are still guarded.
//   - p99_queue_wait and p99_wake_delay follow the same rule over
//     queue_wait_nano and wake_delay_nano.
//   - interrupted_journey_rate passes while no more than
//     MinInterruptedJourneys journeys were cut with a request in flight.
func smallSampleAllowance(sig, cmp string, limit float64, in Input) bool {
	if cmp != "lte" {
		return false
	}
	switch sig {
	case "p99_scheduler_lag", "p99_queue_wait", "p99_wake_delay":
		series, _ := LagSeries(sig)
		h := in.Histograms[series]
		if h == nil || h.TotalCount() >= MinLagSamples {
			return false
		}
		return countAbove(h, limit) <= 1
	case "interrupted_journey_rate":
		n, _ := InterruptedInFlight(in.Counters)
		return n <= MinInterruptedJourneys
	}
	return false
}

// StartedFinalWindow and InterruptedFinalWindow count the journeys started
// in the run's final window (the op timeout plus the graceful stop before
// the hard end), and those of them the hard end cut off while a request
// was outstanding through the whole graceful stop (a request the target
// left hanging: a counted cut_off op). Only journeys started in that
// window can still be in flight at the cut, so a long run's earlier
// journeys do not dilute that rate.
//
// A journey cut with a request sent late in the graceful stop is an edge
// effect of where the hard end fell: it counts in the run-wide rate only.
//
// InterruptedBetweenRequests counts the interrupted journeys that had
// nothing outstanding at the cut and whose last request was answered: they
// were in think time or a pause, or between two steps. They say nothing
// about the target and neither rate counts them (ADR-038): a closed-loop
// run whose users mostly think was invalid at 38% with 6 requests in
// flight. Every other interrupted journey counts. The counter is written,
// possibly as 0, by every journey the end cuts, so a bundle that has
// interrupted journeys without it predates it.
const (
	StartedFinalWindow         = "started.final_window"
	InterruptedFinalWindow     = "interrupted.final_window"
	InterruptedBetweenRequests = "interrupted.between_requests"
)

// InterruptedInFlight is how many of the interrupted journeys count
// against the target: those cut with a request in flight, waiting for a
// reply, or after a last request that got no answer. It subtracts the journeys known to be between requests, so one
// that no engine classified (a bundle, or a worker's share of a merge,
// from before the counter) counts, as it always did: an unknown must not
// pass a hung target. known is false when journeys were interrupted and
// nothing in c classifies them.
func InterruptedInFlight(c map[string]uint64) (n uint64, known bool) {
	idle, ok := c[InterruptedBetweenRequests]
	total := c["interrupted"]
	return total - min(idle, total), ok || total == 0
}

// interruptedRate is interrupted_journey_rate: the larger of the run-wide
// rate of journeys cut with a request in flight and, when the engine
// records the final window, the window's rate of journeys cut with a
// request left hanging.
func interruptedRate(c map[string]uint64) float64 {
	var rate float64
	if started := journeysStarted(c); started > 0 {
		n, _ := InterruptedInFlight(c)
		rate = float64(n) / float64(started)
	}
	if n := c[StartedFinalWindow]; n > 0 {
		rate = max(rate, float64(c[InterruptedFinalWindow])/float64(n))
	}
	return rate
}

// journeysStarted is the interrupted_journey_rate denominator: the
// "started" counter, or for bundles that predate it the journeys that
// ended one way or another.
func journeysStarted(c map[string]uint64) uint64 {
	if n := c["started"]; n > 0 {
		return n
	}
	failed, ok := c["journey.failed"]
	if !ok {
		failed = c["ops.errors"] // bundles before journey.failed
	}
	return c["completed"] + c["interrupted"] + failed
}

// unmeasured reports whether sig is a gate that needs a series the run
// did not record: p99_wake_delay without wake_delay_nano samples (no
// probe on this platform, or the probe could not start). Scheduler lag
// and queue wait are not: a closed-loop run has neither by design.
func unmeasured(sig string, in Input) bool {
	if sig != "p99_wake_delay" {
		return false
	}
	h := in.Histograms[WakeDelaySeries]
	return h == nil || h.TotalCount() == 0
}

// NotMeasured reports whether a validity record's signal was not
// measured: its observed value is NotMeasuredValue. A default gate passes
// so, an explicit one fails. A fleet's per-worker record
// (worker:<id>:p99_wake_delay) counts too. Bundles written before the
// marker existed recorded a failed record whose observed value (0) met
// its limit; those count as well.
func NotMeasured(rec *evidencev1.ValidityRecord) bool {
	sig := rec.GetSignal()
	if rec == nil || (sig != "p99_wake_delay" && !strings.HasSuffix(sig, ":p99_wake_delay")) {
		return false
	}
	return rec.GetObserved() < 0 ||
		(!rec.GetPassed() && compare(normalizeComparison(rec.GetComparison()), rec.GetObserved(), rec.GetLimit()))
}

func gateObserved(sig string, in Input) float64 {
	switch sig {
	case "missed_arrival_rate":
		sched := in.Counters["scheduled"]
		if sched == 0 {
			return 0
		}
		return float64(in.Counters["missed"]) / float64(sched)
	case "p99_scheduler_lag", "p99_queue_wait", "p99_wake_delay":
		series, _ := LagSeries(sig)
		var h *hdr.Histogram
		if in.Histograms != nil {
			h = in.Histograms[series]
		}
		return SchedulerLagP99(h)
	case "interrupted_journey_rate":
		return interruptedRate(in.Counters)
	case GeneratorResourceFaults:
		return float64(in.Counters["ops.failed.generator_fault"])
	case "adapter_backpressure_time_fraction":
		if elapsed := in.Counters["credit_window_nano"]; elapsed > 0 {
			return float64(in.Counters["credit_wait_nano"]) / float64(elapsed)
		}
		// Older bundles only tracked starvation events.
		sched := in.Counters["scheduled"]
		if sched == 0 {
			return 0
		}
		if v, ok := in.Counters["adapter_backpressure_time_fraction"]; ok {
			return float64(v) / float64(sched)
		}
		return float64(in.Counters["credit_starvation"]) / float64(sched)
	default:
		return float64(in.Counters[sig])
	}
}

func metricKey(plan *planv1.Plan, id uint32) (string, bool) {
	if plan == nil || int(id) >= len(plan.GetMetrics()) {
		return "", false
	}
	m := plan.Metrics[id]
	if m == nil {
		return "", false
	}
	measure := plantoken.MeasureToken(m.GetMeasure())
	if measure == JourneyMeasure {
		// A scenario-scoped SLO: the scenario's journeys.
		return slo.JourneyPrefix + m.GetScenario(), true
	}
	if measure == "checks" {
		// Soft checks: "checks" for all of them, "checks.<name>" for one.
		if m.GetStep() == "" {
			return "checks", true
		}
		return "checks." + m.GetStep(), true
	}
	return m.GetScenario() + "." + m.GetStep() + "." + measure, true
}

func normalizeComparison(s string) string {
	switch s {
	case "<=", "lte":
		return "lte"
	case "<", "lt":
		return "lt"
	case ">=", "gte":
		return "gte"
	case ">", "gt":
		return "gt"
	default:
		return s
	}
}

func compare(op string, observed, limit float64) bool {
	switch op {
	case "lte":
		return observed <= limit
	case "lt":
		return observed < limit
	case "gte":
		return observed >= limit
	case "gt":
		return observed > limit
	default:
		return false
	}
}

type summaryDoc struct {
	SchemaVersion string          `json:"schema_version"`
	ExitCode      int             `json:"exit_code"`
	Invalid       bool            `json:"invalid"`
	ObjectiveFail bool            `json:"objective_fail"`
	JourneyFail   bool            `json:"journey_fail"`
	Validity      []ValidityJSON  `json:"validity"`
	Objectives    []ObjectiveJSON `json:"objectives"`
}

// ValidityJSON is a validity record with every field always present: the
// generated proto struct tags omit false and zero (passed, observed), which
// CI parsers then read as missing.
type ValidityJSON struct {
	Signal     string  `json:"signal"`
	Observed   float64 `json:"observed"`
	Limit      float64 `json:"limit"`
	Comparison string  `json:"comparison"`
	Passed     bool    `json:"passed"`
}

// ObjectiveJSON is an objective record with every field always present
// (threshold_id 0 and passed false included).
type ObjectiveJSON struct {
	ThresholdID uint32  `json:"threshold_id"`
	MetricKey   string  `json:"metric_key"`
	Statistic   string  `json:"statistic"`
	Observed    float64 `json:"observed"`
	Limit       float64 `json:"limit"`
	Comparison  string  `json:"comparison"`
	Passed      bool    `json:"passed"`
}

// ValidityRecords converts records for JSON output; never nil.
func ValidityRecords(in []evidencev1.ValidityRecord) []ValidityJSON {
	out := make([]ValidityJSON, 0, len(in))
	for i := range in {
		v := &in[i]
		out = append(out, ValidityJSON{Signal: v.GetSignal(), Observed: v.GetObserved(), Limit: v.GetLimit(), Comparison: v.GetComparison(), Passed: v.GetPassed()})
	}
	return out
}

// ObjectiveRecords converts records for JSON output; never nil.
func ObjectiveRecords(in []evidencev1.ObjectiveRecord) []ObjectiveJSON {
	out := make([]ObjectiveJSON, 0, len(in))
	for i := range in {
		o := &in[i]
		out = append(out, ObjectiveJSON{ThresholdID: o.GetThresholdId(), MetricKey: o.GetMetricKey(), Statistic: o.GetStatistic(), Observed: o.GetObserved(), Limit: o.GetLimit(), Comparison: o.GetComparison(), Passed: o.GetPassed()})
	}
	return out
}

// SummaryJSON is a byte-stable evidence/v0 summary for CI parsers.
func (r Report) SummaryJSON() ([]byte, error) {
	doc := summaryDoc{
		SchemaVersion: "evidence/v0",
		ExitCode:      r.ExitCode,
		Invalid:       r.Invalid,
		ObjectiveFail: r.ObjectiveFail,
		JourneyFail:   r.JourneyFail,
		Validity:      ValidityRecords(r.Validity),
		Objectives:    ObjectiveRecords(r.Objectives),
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(doc); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Window is a span of a run, measured from its start: [From, To). A zero
// To runs to the end.
type Window struct {
	From, To time.Duration
}

// Contains reports whether an offset from the run start is inside w.
func (w Window) Contains(off time.Duration) bool {
	return off >= w.From && (w.To == 0 || off < w.To)
}

// ParseWindow reads a threshold window: "" (the whole run), "FROM..",
// or "FROM..TO", with Go durations ("30s..", "1m..5m"). Excluding a warm-up
// is "30s..".
func ParseWindow(s string) (Window, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return Window{}, nil
	}
	from, to, ok := strings.Cut(s, "..")
	if !ok {
		return Window{}, fmt.Errorf("window %q: want FROM.. or FROM..TO, such as 30s.. to skip a 30s warm-up", s)
	}
	var w Window
	if from != "" {
		d, err := time.ParseDuration(from)
		if err != nil || d < 0 {
			return Window{}, fmt.Errorf("window %q: bad start", s)
		}
		w.From = d
	}
	if to != "" {
		d, err := time.ParseDuration(to)
		if err != nil || d <= w.From {
			return Window{}, fmt.Errorf("window %q: end must be a duration after the start", s)
		}
		w.To = d
	}
	return w, nil
}
