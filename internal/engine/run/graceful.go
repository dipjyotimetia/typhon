package run

import (
	"strconv"
	"sync"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
)

// gracefulStop resolves the run's graceful stop: an explicit config value
// (negative disables it), else the largest a selected scenario sets with
// gracefulStop (a workload option), else scheduler.DefaultGracefulStop.
//
// Timeline of a run with schedule length H and graceful stop G:
//
//	[0, H)      arrivals are scheduled and closed-loop users iterate
//	H           no new arrival or iteration starts; queued arrivals and
//	            journeys in flight keep running
//	H+G         hard cancellation: journeys still running are interrupted,
//	            arrivals still queued are counted as missed
//
// The run ends as soon as nothing is left in flight, so a healthy target
// adds no time. An absolute deadline (a distributed worker's HardEndUnix or
// an absolute plan hard end) is a safety bound: H+G never passes it.
func gracefulStop(cfg Config) time.Duration {
	if cfg.GracefulStop < 0 {
		return 0
	}
	if cfg.GracefulStop > 0 {
		return cfg.GracefulStop
	}
	return scheduler.MaxGracefulStop(cfg.Plan, func(i uint32) bool { return scenarioActive(cfg.Scenarios, i) })
}

// queuedArrival is an arrival in the executor queue and when the scheduler
// handed it over, so the wait for an executor is measured on its own.
type queuedArrival struct {
	d    scheduler.Dispatch
	sent int64
}

// queueWaitSeries is the histogram of time arrivals spent in the executor
// queue, from hand-over to an executor picking them up. Scheduler lag
// (scheduler_lag_nano) stops at the hand-over.
const queueWaitSeries = "queue_wait_nano"

// keyCache holds counter names built from per-op values, so the hot path
// builds each string once per run.
var (
	failedKeys sync.Map // error class -> "ops.failed.<class>"
	statusKeys sync.Map // native code -> "ops.status.<code>"
)

func failedKey(class string) string {
	if k, ok := failedKeys.Load(class); ok {
		return k.(string)
	}
	k, _ := failedKeys.LoadOrStore(class, "ops.failed."+class)
	return k.(string)
}

func statusKey(code int32) string {
	if k, ok := statusKeys.Load(code); ok {
		return k.(string)
	}
	k, _ := statusKeys.LoadOrStore(code, "ops.status."+strconv.FormatInt(int64(code), 10))
	return k.(string)
}
