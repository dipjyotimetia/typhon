// Package reasons explains a run's verdict: the ordered list of everything
// that made it INVALID or FAIL (and what merely deserves a warning), each
// with the observed value and the limit. The HTML report, summary.json and
// the terminal summary all print the same list.
package reasons

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
	"github.com/dipjyotimetia/typhon/internal/adapters/connobs"
	"github.com/dipjyotimetia/typhon/internal/engine/report/humanize"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// Severity orders reasons: invalid first, then errors, failures, warnings.
type Severity string

const (
	Invalid Severity = "invalid"
	Error   Severity = "error"
	Fail    Severity = "fail"
	Warn    Severity = "warn"
)

func (s Severity) rank() int {
	switch s {
	case Invalid:
		return 0
	case Error:
		return 1
	case Fail:
		return 2
	}
	return 3
}

// Kinds of reason.
const (
	KindValidity    = "validity"
	KindToolError   = "tool_error"
	KindObjective   = "objective"
	KindJourneys    = "journeys"
	KindInterrupted = "interrupted"
	KindFailover    = "failover"
	KindWorker      = "missing_worker"
	KindWakeDelay   = "wake_delay"
	KindLateWork    = "completed_after_timeout"
	KindUnexplained = "unexplained"
)

// Reason is one cause of the verdict.
type Reason struct {
	Kind     string   `json:"kind"`
	Severity Severity `json:"severity"`
	// Message is a complete human sentence.
	Message string `json:"message"`
	// Subject is the validity signal, metric key or step it is about.
	Subject    string   `json:"subject,omitempty"`
	Statistic  string   `json:"statistic,omitempty"`
	Observed   *float64 `json:"observed,omitempty"`
	Limit      *float64 `json:"limit,omitempty"`
	Comparison string   `json:"comparison,omitempty"`
	// Count is how many journeys, workers or failovers it concerns.
	Count uint64 `json:"count,omitempty"`
}

// Input is what Compute reads. Journey totals may be zero, in which case
// they are derived from the journeys.<scenario>.* counters.
type Input struct {
	ExitCode            int
	Validity            []evidencev1.ValidityRecord
	Objectives          []evidencev1.ObjectiveRecord
	Counters            map[string]uint64
	JourneysStarted     uint64
	JourneysFailed      uint64
	JourneysInterrupted uint64
	Failovers           int
	// MissingWorkers are fleet workers whose evidence was not merged.
	MissingWorkers []string
	// WakeDelayP99 is the p99 of wake_delay_nano in nanoseconds, 0 when
	// the evidence has none. Over verdict.WakeDelayLimit it is a warning,
	// unless the p99_wake_delay gate failed the run on it. In a fleet it is
	// the worst worker's, and WakeDelayWorker names that worker.
	WakeDelayP99    float64
	WakeDelayWorker string
}

// WithWakeDelay sets the wake delay the warning reads: the merged p99, or
// in a fleet whose workers recorded their own (perWorker, by worker id),
// the worst worker's p99 and that worker's id. One saturated worker among
// healthy ones is diluted in the merged series, as the per-worker gates
// account for (controller generatorHealthGates).
func (in Input) WithWakeDelay(merged float64, perWorker map[string]int64) Input {
	in.WakeDelayP99, in.WakeDelayWorker = merged, ""
	if len(perWorker) == 0 {
		return in
	}
	ids := make([]string, 0, len(perWorker))
	for id := range perWorker {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	worst := ids[0]
	for _, id := range ids[1:] {
		if perWorker[id] > perWorker[worst] {
			worst = id
		}
	}
	in.WakeDelayP99, in.WakeDelayWorker = float64(perWorker[worst]), worst
	return in
}

// Compute lists the reasons for the verdict, most severe first. A passing
// run may still have warnings (interrupted journeys, failovers).
func Compute(in Input) []Reason {
	var out []Reason
	handshakes := handshakeHint(in.Counters)
	for i := range in.Validity {
		v := &in.Validity[i]
		if v.GetPassed() {
			continue
		}
		u := humanize.SignalUnit(v.GetSignal())
		obs, lim := v.GetObserved(), v.GetLimit()
		if verdict.NotMeasured(v) {
			out = append(out, Reason{
				Kind: KindValidity, Severity: Invalid, Subject: v.GetSignal(),
				Limit: &lim, Comparison: v.GetComparison(),
				Message: fmt.Sprintf("%s was not measured, so the gate set for it (%s %s) cannot pass: the wake-delay probe runs on Linux only and needs a kernel timer (timerfd). "+
					"Run the generator on Linux, or leave the gate at its default, which reports it as not measured, where it cannot be measured.",
					humanize.SignalLabel(v.GetSignal()), humanize.CmpSymbol(v.GetComparison()), humanize.FormatUnit(u, lim)),
			})
			continue
		}
		hint := SignalHint(v.GetSignal())
		if handshakes != "" && cpuSignal(v.GetSignal()) {
			// Once: the signals that follow have the same cause.
			hint, handshakes = " "+handshakes+hint, ""
		}
		out = append(out, Reason{
			Kind: KindValidity, Severity: Invalid, Subject: v.GetSignal(),
			Observed: &obs, Limit: &lim, Comparison: v.GetComparison(),
			Message: fmt.Sprintf("%s was %s, limit %s %s: %s%s",
				humanize.SignalLabel(v.GetSignal()), humanize.FormatUnit(u, obs), humanize.CmpSymbol(v.GetComparison()), humanize.FormatUnit(u, lim), signalMeaning(v.GetSignal(), in.Counters), hint),
		})
	}
	for _, id := range in.MissingWorkers {
		out = append(out, Reason{Kind: KindWorker, Severity: Invalid, Subject: id, Count: 1,
			Message: fmt.Sprintf("Worker %s uploaded no evidence, so its share of the load is missing.", id)})
	}
	if in.ExitCode == 3 {
		out = append(out, Reason{Kind: KindToolError, Severity: Error,
			Message: "A threshold could not be evaluated or the tool failed (exit 3)."})
	}
	for i := range in.Objectives {
		o := &in.Objectives[i]
		if o.GetPassed() {
			continue
		}
		u := humanize.StatisticUnit(o.GetStatistic())
		obs, lim := o.GetObserved(), o.GetLimit()
		name := humanize.Series(o.GetMetricKey())
		if name == "" {
			name = fmt.Sprintf("threshold %d", o.GetThresholdId())
		}
		obsText := humanize.FormatUnit(u, obs)
		if obs == 0 && u == humanize.UnitNanos && o.GetMetricKey() != "" {
			obsText = "no samples"
		}
		suffix := "."
		if verdict.NoSuccesses(o.GetStatistic(), o.GetMetricKey(), in.Counters) && compareOK(o.GetComparison(), obs, lim) {
			suffix = ", but every request failed, so it timed failures only: a latency objective needs successful requests."
		}
		out = append(out, Reason{
			Kind: KindObjective, Severity: Fail, Subject: o.GetMetricKey(), Statistic: o.GetStatistic(),
			Observed: &obs, Limit: &lim, Comparison: o.GetComparison(),
			Message: fmt.Sprintf("%s %s was %s, limit %s %s%s", name, humanize.StatLabel(o.GetStatistic()), obsText,
				humanize.CmpSymbol(o.GetComparison()), humanize.FormatUnit(u, lim), suffix),
		})
	}
	j := journeyTotals(in)
	if j.failed > 0 {
		sev := Warn
		if in.ExitCode == 1 || in.ExitCode == 2 {
			// Failed journeys fail the run (exit 1); under an invalid
			// verdict they still count against it.
			sev = Fail
		}
		msg := humanize.Plural(j.failed, "journey", "journeys") + " failed"
		if j.started > 0 {
			msg += " (" + humanize.Pct(float64(j.failed)/float64(j.started)) + " of " + humanize.Group(int64(j.started)) + ")"
		}
		subject := ""
		if top, ok := TopFailure(in.Counters); ok {
			subject = top.Step
			msg += "; most often " + top.Reason
			if top.Step != "" {
				msg += " at " + top.Step
			}
			msg += " (" + humanize.Group(int64(top.Count)) + ")"
		}
		out = append(out, Reason{Kind: KindJourneys, Severity: sev, Subject: subject, Count: j.failed, Message: msg + "."})
	}
	if j.interrupted > 0 {
		out = append(out, Reason{Kind: KindInterrupted, Severity: Warn, Count: j.interrupted,
			Message: interruptedMessage(j.interrupted, in)})
	}
	if w := wakeDelayWarning(in); w != nil {
		out = append(out, *w)
	}
	if w := lateWorkWarning(in.Counters); w != nil {
		out = append(out, *w)
	}
	if in.Failovers > 0 {
		out = append(out, Reason{Kind: KindFailover, Severity: Warn, Count: uint64(in.Failovers),
			Message: humanize.Plural(uint64(in.Failovers), "worker failed", "workers failed") + " over to a replacement during the run."})
	}
	slices.SortStableFunc(out, func(a, b Reason) int { return cmp.Compare(a.Severity.rank(), b.Severity.rank()) })
	if in.ExitCode != 0 && !explains(out, in.ExitCode) {
		out = append(out, Reason{Kind: KindUnexplained, Severity: severityFor(in.ExitCode),
			Message: fmt.Sprintf("The run exited %d, but the evidence records no failed objective, validity signal or journey.", in.ExitCode)})
	}
	return out
}

// wakeDelayWarning warns when the generator's wake delay p99 is over
// verdict.WakeDelayLimit but the p99_wake_delay gate did not fail the run
// (it was under the gate's limit, or the gate was turned off): the
// latency tail then carries some of the generator's own delay. A failed
// gate is already a reason.
func wakeDelayWarning(in Input) *Reason {
	if in.WakeDelayP99 <= verdict.WakeDelayLimit {
		return nil
	}
	gate := ""
	for i := range in.Validity {
		v := &in.Validity[i]
		if sig := v.GetSignal(); sig != "p99_wake_delay" && !strings.HasSuffix(sig, ":p99_wake_delay") {
			continue
		}
		if !v.GetPassed() {
			return nil
		}
		if v.GetSignal() == "p99_wake_delay" {
			gate = fmt.Sprintf("; the run stays valid up to the p99_wake_delay gate (%s)", humanize.FormatUnit(humanize.UnitNanos, v.GetLimit()))
		}
	}
	if gate == "" {
		gate = "; the p99_wake_delay gate, off here, would make such a run invalid over its limit"
	}
	obs, lim := in.WakeDelayP99, float64(verdict.WakeDelayLimit)
	subject, on, who := "p99_wake_delay", "", "the generator"
	if in.WakeDelayWorker != "" {
		subject, on, who = "worker:"+in.WakeDelayWorker+":p99_wake_delay", " on worker "+in.WakeDelayWorker, "that worker"
	}
	return &Reason{Kind: KindWakeDelay, Severity: Warn, Subject: subject, Observed: &obs, Limit: &lim, Comparison: "lte",
		Message: fmt.Sprintf("%s was %s%s, over %s: %s ran its goroutines late, so latency percentiles, the tail most, include up to about that much of its own delay. "+
			"Leave spare cores, run fewer processes beside the generator, or spread the load over more workers%s.",
			humanize.SignalLabel("p99_wake_delay"), humanize.FormatUnit(humanize.UnitNanos, obs), on, humanize.FormatUnit(humanize.UnitNanos, lim), who, gate)}
}

// lateWorkWarning says when requests that timed out were done by the
// target after all (ops.completed_after_timeout): the timeout count is
// right about the requests, but not about the work, and for Kafka the
// topic holds more records than ops.ok.
func lateWorkWarning(c map[string]uint64) *Reason {
	n, open := c["ops.completed_after_timeout"], c["ops.timeout_unanswered"]
	if n+open == 0 {
		return nil
	}
	var parts []string
	if n > 0 {
		msg := humanize.Plural(n, "request", "requests")
		if timeouts := c["ops.failed.timeout"]; timeouts > 0 {
			msg += " of the " + humanize.Group(int64(timeouts)) + " that timed out"
		} else {
			msg += " that timed out"
		}
		msg += " completed afterwards: the target did the work, it was only late"
		if k := c["ops.completed_after_timeout.kafka"]; k > 0 {
			msg += "; " + humanize.Plural(k, "Kafka record was", "Kafka records were") + " acknowledged after the timeout, so the topic holds them too"
		}
		parts = append(parts, msg)
	}
	if open > 0 {
		parts = append(parts, humanize.Plural(open, "timed-out request was", "timed-out requests were")+
			" still unanswered by the adapter when the run ended, so whether the target did that work is unknown (a Kafka record held back by a quota may still be written)")
	}
	msg := strings.Join(parts, ". ") + ". They still count as timeout errors"
	if t := c["kafka.throttle"]; t > 0 {
		msg += ". Brokers throttled the Kafka client " + humanize.Plural(t, "time", "times") + " (a quota), " +
			humanize.FormatUnit(humanize.UnitSeconds, float64(c["kafka.throttle_nano"])/1e9) + " in all"
	}
	return &Reason{Kind: KindLateWork, Severity: Warn, Subject: "ops.completed_after_timeout", Count: n, Message: msg + "."}
}

// signalMeaning is what a failed validity signal says about the run.
func signalMeaning(signal string, c map[string]uint64) string {
	if signal == "interrupted_journey_rate" {
		return interruptedMeaning(c)
	}
	if signal == "p99_wake_delay" {
		return "the generator was too slow to see responses as they arrived, so its latency tail includes its own delay."
	}
	if signal == "adapter_backpressure_time_fraction" {
		return "an adapter had its whole credit window of operations in flight and unanswered, so arrivals waited for it and were sent late. " +
			"The target answering more slowly than the plan sends (a broker quota, a saturated service) is the usual cause, not the generator's CPU."
	}
	return "the generator did not deliver the load it promised."
}

// interruptedMeaning says what cut journeys mean for a run they made
// invalid. It blames the target only for requests it left unanswered
// through the whole graceful stop (cut_off errors).
func interruptedMeaning(c map[string]uint64) string {
	n, known := verdict.InterruptedInFlight(c)
	msg := "journeys"
	switch {
	case !known:
		msg = "journeys were cut off when the run ended (these results do not record whether they were waiting for the target)"
	case n > 0:
		msg = humanize.Plural(n, "journey was", "journeys were") + " cut off with a request in flight or unanswered when the run ended"
	default:
		msg += " were cut off with a request in flight or unanswered when the run ended"
	}
	msg += ", so how they would have ended is unknown."
	if k := c["ops.failed.cut_off"]; k > 0 {
		msg += " The target left " + humanize.Plural(k, "request", "requests") + " unanswered through the whole graceful stop."
	}
	return msg
}

// stopSignals are the validity records of a run stopped before its hard
// end: whatever it cut off, it cut early.
var stopSignals = []string{"threshold_abort", "overload_abort", "run_interrupted"}

// interruptedMessage explains journeys the run's end cut off: when (at the
// hard end, or when the run was stopped early) and what became of the
// requests they had in flight.
func interruptedMessage(n uint64, in Input) string {
	const atHardEnd = "at the hard end"
	when := atHardEnd
	for i := range in.Validity {
		if slices.Contains(stopSignals, in.Validity[i].GetSignal()) {
			when = "when the run was stopped early"
			break
		}
	}
	msg := humanize.Plural(n, "journey was", "journeys were") + " cut off " + when + " (not counted as failed journeys"
	if idle := min(in.Counters[verdict.InterruptedBetweenRequests], n); idle > 0 {
		msg += "; " + humanize.Group(int64(idle)) + " of them between requests, in think time or a pause, which " +
			"does not count against the run"
		if when == atHardEnd {
			msg += ": a gracefulStop longer than the journey lets them finish"
		}
		if flying := n - idle; flying > 0 {
			msg += "; " + humanize.Group(int64(flying)) + " with a request in flight or unanswered"
		}
	}
	if k := in.Counters["ops.failed.cut_off"]; k > 0 {
		msg += "; " + humanize.Plural(k, "request", "requests") + " left unanswered through the graceful stop count as cut_off errors"
	}
	if k := in.Counters["ops.cut_off"]; k > 0 {
		msg += "; " + humanize.Plural(k, "request", "requests") + " still in flight at the end are reported apart, not counted as requests"
	}
	return msg + ")."
}

// compareOK reports whether observed meets limit under cmp.
func compareOK(cmp string, observed, limit float64) bool {
	switch cmp {
	case "lte":
		return observed <= limit
	case "lt":
		return observed < limit
	case "gte":
		return observed >= limit
	case "gt":
		return observed > limit
	}
	return false
}

// signalHints say what to change when a validity signal fails, for the
// signals whose fix is not obvious from their name.
var signalHints = map[string]string{
	"p99_queue_wait": "Arrivals waited for a free executor, so requests were sent late: the target may still have seen the planned rate, " +
		"but they were delayed and latency from the intended time includes the wait. " +
		"If arrivals hit the pool's limit (in_flight_ceiling_hit), raise --executors or drop it for the elastic pool, or set the scenario's inFlight to rate x latency. " +
		"Otherwise executors started late for lack of spare CPU: leave cores free, run fewer processes beside the generator, or spread the load over more workers.",
	"no_load_offered": "The plan intended load but no arrival or iteration was offered before the hard end. " +
		"Check that setup (hooks, data loading) does not take the whole run, or lengthen hardEnd.",
	"p99_scheduler_lag": "The scheduler's thread woke late, so arrivals were sent late. CPU contention causes this well below full CPU use: " +
		"leave spare cores (about half), run fewer processes beside the generator, or spread the load over more workers.",
	"p99_wake_delay": "Responses waited for a generator goroutine to run before they were timed, which adds the delay to the reported latency (most to the tail). " +
		"The generator is short of CPU even when it does not use all of it: leave spare cores, run fewer processes beside the generator, or spread the load over more workers.",
	"adapter_backpressure_time_fraction": "Check the adapter's latency and timeouts first. An operation that timed out but that the adapter could not stop " +
		"(the summary's done late and unanswered lines, such as a Kafka record already in a request a broker holds back for its quota) keeps its credit until it finishes, " +
		"because it still occupies the adapter's client; new operations wait behind it and may time out without being sent. " +
		"Lower the rate to what the target takes, give the target more capacity or quota, or treat the result as the target's limit.",
	"interrupted_journey_rate": "If the target answers but slowly, give the scenario a gracefulStop longer than its slowest request; " +
		"if it stopped answering, that is the result to look into.",
	"generator_resource_faults": "Requests failed because this machine ran out of open files or local ports, not because the target failed. " +
		"Raise the open-files limit (ulimit -n), widen net.ipv4.ip_local_port_range, set the http adapter's localAddrs, or spread the load over more workers.",
}

// cpuSignal reports whether a validity signal (a worker's own too) fails
// when the generator is short of CPU.
func cpuSignal(sig string) bool {
	for _, s := range []string{"p99_scheduler_lag", "p99_queue_wait", "p99_wake_delay"} {
		if sig == s || strings.HasSuffix(sig, ":"+s) {
			return true
		}
	}
	return false
}

// handshakeCPU is about what a full TLS handshake costs the client: 0.9 to
// 1.1 ms on a 2.1 GHz Xeon core with Go's default key exchange and a
// two-certificate ECDSA chain.
const handshakeCPU = time.Millisecond

// handshakeHint says that new TLS connections are what the generator's CPU
// went to, and what to do about it; "" when they took less than half of it.
func handshakeHint(c map[string]uint64) string {
	var full uint64
	for k, n := range c {
		if a, ok := strings.CutSuffix(k, "."+connobs.Handshakes); ok {
			full += n - min(n, c[a+"."+connobs.Resumed])
		}
	}
	cpu := c["cpu_nanos"]
	spent := full * uint64(handshakeCPU)
	if cpu == 0 || 2*spent < cpu {
		return ""
	}
	each := ""
	if ops := c["ops.total"]; ops > 0 {
		each = fmt.Sprintf(" for %s", humanize.Plural(ops, "request", "requests"))
	}
	return fmt.Sprintf("New TLS connections took most of this generator's CPU: it made %s%s, at about 1 ms of CPU each, "+
		"of %.1f s of CPU in all. If real clients keep their connections, reuse them "+
		"(connectionMode: shared, several requests per journey) or resume sessions (tls.sessionResumption: shared); "+
		"if every visitor is new, plan about two cores per 900 new connections/s, or see tls.keyExchange for a cheaper handshake.",
		humanize.Plural(full, "full handshake", "full handshakes"), each, time.Duration(cpu).Seconds())
}

// SignalHint is the fix for a failed validity signal, with a leading
// space, or "" when there is none.
func SignalHint(sig string) string {
	if h, ok := signalHints[sig]; ok {
		return " " + h
	}
	return ""
}

func severityFor(exit int) Severity {
	switch exit {
	case 1:
		return Fail
	case 2:
		return Invalid
	}
	return Error
}

// explains reports whether the reasons account for the exit code.
func explains(rs []Reason, exit int) bool {
	want := severityFor(exit)
	for _, r := range rs {
		if r.Severity == want {
			return true
		}
	}
	return false
}

type totals struct{ started, failed, interrupted uint64 }

func journeyTotals(in Input) totals {
	t := totals{in.JourneysStarted, in.JourneysFailed, in.JourneysInterrupted}
	var done, failed, intr uint64
	for k, v := range in.Counters {
		rest, ok := strings.CutPrefix(k, "journeys.")
		if !ok {
			continue
		}
		switch {
		case strings.HasSuffix(rest, ".completed"):
			done += v
		case strings.HasSuffix(rest, ".failed"):
			failed += v
		case strings.HasSuffix(rest, ".interrupted"):
			intr += v
		}
	}
	if t.failed == 0 {
		t.failed = failed
	}
	if t.interrupted == 0 {
		t.interrupted = max(intr, in.Counters["interrupted"])
	}
	if t.started == 0 {
		t.started = done + failed + intr
		if s := in.Counters["started"]; s > t.started {
			t.started = s
		}
	}
	return t
}

// Failure is one journey-failure counter: a reason, optionally at a step.
type Failure struct {
	Reason, Step string
	Count        uint64
}

// Failures lists journey.failed.<reason>[@<step>] counters, largest first.
// Totals (no step) and per-step entries are both returned.
func Failures(c map[string]uint64) []Failure {
	var out []Failure
	for k, v := range c {
		rest, ok := strings.CutPrefix(k, "journey.failed.")
		if !ok || rest == "" || v == 0 {
			continue
		}
		r, s, _ := strings.Cut(rest, "@")
		out = append(out, Failure{Reason: r, Step: s, Count: v})
	}
	slices.SortFunc(out, func(a, b Failure) int {
		return cmp.Or(
			cmp.Compare(b.Count, a.Count),
			strings.Compare(a.Reason, b.Reason),
			strings.Compare(a.Step, b.Step),
		)
	})
	return out
}

// TopFailure is the most frequent failure at a step, or the most frequent
// reason when no step is recorded.
func TopFailure(c map[string]uint64) (Failure, bool) {
	fs := Failures(c)
	for _, f := range fs {
		if f.Step != "" {
			return f, true
		}
	}
	if len(fs) > 0 {
		return fs[0], true
	}
	return Failure{}, false
}
