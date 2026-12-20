package scheduler

import (
	"time"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/plantoken"
)

// Plan facts that the run loop, the controller and the provisioner all need.
// They live here, beside ParseVUs and GracefulStop, so the controller and the
// provisioner can read them without linking the run loop and every adapter.

// DefaultGracefulStop is how long journeys in flight when the schedule ends
// may finish before they are cancelled, unless the plan or the run config
// says otherwise. It matches k6's default.
const DefaultGracefulStop = 30 * time.Second

// DefaultInterval is the widest default evidence interval for runs up to
// MaxIntervals of them; see IntervalFor.
const DefaultInterval = 10 * time.Second

// MaxIntervals bounds the default interval count of one run.
const MaxIntervals = 1440

// IntervalFor is the default evidence interval for a run of length hard:
// about 120 points across the run, at least 1s and at most 10s apart, so a
// short run still gets a usable time series. Past four hours the interval
// widens again so a run keeps at most MaxIntervals of them: every interval
// stays in memory until the run ends, and a worker uploads them all, so a
// 24-hour run at 10s (8,640 intervals of every series) outgrew the upload
// limit and the controller's memory.
func IntervalFor(hard time.Duration) time.Duration {
	every := hard / 120
	switch {
	case every < time.Second:
		return time.Second
	case every > DefaultInterval:
		every = max(DefaultInterval, hard/MaxIntervals)
		// Round up so the run still fits in MaxIntervals.
		if r := every.Round(time.Second); r < every {
			every = r + time.Second
		} else {
			every = r
		}
		return every
	}
	return every.Round(time.Second)
}

// PlanHasAbsoluteHardEnd reports whether the plan uses a fixed wall-clock
// deadline instead of a duration from the start.
func PlanHasAbsoluteHardEnd(plan *planv1.Plan) bool {
	_, abs := plantoken.HardEnd(plan)
	return abs > 0
}

// PlanHasHardEnd reports whether the plan sets a hard end of either kind.
func PlanHasHardEnd(plan *planv1.Plan) bool {
	offset, abs := plantoken.HardEnd(plan)
	return offset > 0 || abs > 0
}

// MaxGracefulStop is the largest gracefulStop workload option among the
// plan's scenarios for which active returns true (every scenario when active
// is nil), else DefaultGracefulStop.
func MaxGracefulStop(plan *planv1.Plan, active func(index uint32) bool) time.Duration {
	best, set := time.Duration(0), false
	for i, sc := range plan.GetScenarios() {
		if active != nil && !active(uint32(i)) {
			continue
		}
		if d, ok, err := GracefulStop(sc.GetWorkloadModel()); err == nil && ok {
			best, set = max(best, d), true
		}
	}
	if set {
		return best
	}
	return DefaultGracefulStop
}

// PlanGracefulStop is the graceful stop a run of plan gets with no config
// override: the largest gracefulStop any scenario sets, else
// DefaultGracefulStop. It is zero for a plan with an absolute hard end.
// The controller allows this long after the fleet's hard end for journeys
// in flight to finish.
func PlanGracefulStop(plan *planv1.Plan) time.Duration {
	if PlanHasAbsoluteHardEnd(plan) {
		return 0
	}
	return MaxGracefulStop(plan, nil)
}
