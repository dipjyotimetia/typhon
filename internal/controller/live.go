package controller

import (
	"math"
	"time"

	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/pbtime"
)

// progressStale is how old a worker's last heartbeat may be for its
// last-window rates to count in the fleet's live rates.
const progressStale = 5 * time.Second

// progressUpdate converts a run's live progress for a heartbeat.
func progressUpdate(p run.Progress) *workerv1.ProgressUpdate {
	clamp := func(v int64) uint32 { return uint32(min(max(v, 0), math.MaxUint32)) }
	return &workerv1.ProgressUpdate{
		CompletedOpCount: p.Requests,
		ErrorCount:       p.Errors,
		MissedCount:      p.Missed,
		InFlightCount:    clamp(p.InFlight),
		VuCount:          clamp(p.VUs),
		WindowOpCount:    p.WindowRequests,
		WindowErrorCount: p.WindowErrors,
		WindowNano:       int64(p.Window),
		WindowP95Nano:    int64(p.WindowP95),
	}
}

// fleetProgressLocked sums the workers' latest progress. Counts so far
// include every worker that reported; the live rates, in-flight and p95
// only those whose heartbeat is fresh. The caller holds m.mu.
func (m *Manager) fleetProgressLocked(now time.Time) *workerv1.FleetProgress {
	f := &workerv1.FleetProgress{}
	var updated int64
	for _, w := range m.workers {
		p := w.progress
		if p == nil {
			continue
		}
		f.ReportingWorkerCount++
		f.RequestCount += p.GetCompletedOpCount()
		f.ErrorCount += p.GetErrorCount()
		f.MissedCount += p.GetMissedCount()
		if hb := w.lastHeartbeat.UnixNano(); !w.lastHeartbeat.IsZero() && hb > updated {
			updated = hb
		}
		if w.evicted || now.Sub(w.lastHeartbeat) > progressStale {
			continue
		}
		f.InFlightCount += p.GetInFlightCount()
		f.VuCount += p.GetVuCount()
		if win := time.Duration(p.GetWindowNano()); win > 0 {
			f.RequestsPerSecond += float64(p.GetWindowOpCount()) / win.Seconds()
			f.ErrorsPerSecond += float64(p.GetWindowErrorCount()) / win.Seconds()
		}
		f.P95MaxNano = max(f.P95MaxNano, p.GetWindowP95Nano())
	}
	f.UpdateTime = pbtime.Timestamp(updated)
	f.P50Nano, f.P95Nano, f.P99Nano, f.LatencySampleCount = m.liveLat.percentiles(now)
	f.LatencyWindowNano = int64(liveLatencyWindow)
	f.Steps = m.fleetStepsLocked(now)
	return f
}
