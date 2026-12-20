package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	_ "embed"

	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/internal/pbtime"
	"github.com/dipjyotimetia/typhon/internal/plantoken"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// defaultWatchInterval is the WatchRun update gap when the request sets none.
const defaultWatchInterval = time.Second

// statusMaxAge is how long one status snapshot serves every WatchRun stream,
// /api/status and /metrics. Building one walks every worker under m.mu;
// built per watcher per tick, a large fleet with a few dashboards spent
// its lock on status instead of heartbeats.
const statusMaxAge = 250 * time.Millisecond

// statusSnap is a shared status snapshot and when it was built.
type statusSnap struct {
	at time.Time
	st *workerv1.RunStatus
}

// sharedStatus returns a snapshot at most statusMaxAge old, building it at
// most once per interval however many readers ask. A rebuilt snapshot equal
// to the previous one is the previous pointer, so a watcher tells change
// from no change by pointer. Callers must not modify it.
func (m *Manager) sharedStatus(now time.Time) *workerv1.RunStatus {
	if c := m.statusCache.Load(); c != nil && !now.Before(c.at) && now.Sub(c.at) < statusMaxAge {
		return c.st
	}
	m.statusMu.Lock()
	defer m.statusMu.Unlock()
	prev := m.statusCache.Load()
	if prev != nil && !now.Before(prev.at) && now.Sub(prev.at) < statusMaxAge {
		return prev.st
	}
	st := m.Status(now)
	if prev != nil && proto.Equal(st, prev.st) {
		st = prev.st
	}
	m.statusCache.Store(&statusSnap{at: now, st: st})
	return st
}

// Status is a snapshot of the run for operators: phase, timing, every slot's
// holder and lease, and the verdict once there is one.
func (m *Manager) Status(now time.Time) *workerv1.RunStatus {
	m.mu.Lock()
	defer m.unlock()
	st := &workerv1.RunStatus{
		RunId:         m.runID,
		Phase:         m.phase.proto(),
		SlotCount:     uint32(len(m.slots)),
		FailoverCount: uint32(m.failovers),
	}
	if !m.startAt.IsZero() {
		st.StartTime = pbtime.Timestamp(m.startAt.UnixNano())
		st.HardEndTime = pbtime.Timestamp(m.startAt.Add(m.hardEnd).UnixNano())
	}
	for _, sl := range m.slots {
		if sl.uploaded {
			st.UploadedSlotCount++
		}
	}
	if len(m.slots) == 0 {
		st.UploadedSlotCount = uint32(len(m.bundles))
	}
	ids := make([]string, 0, len(m.workers))
	for id := range m.workers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		w := m.workers[id]
		ws := &workerv1.WorkerStatus{
			WorkerId:        id,
			ShardIndex:      w.shard,
			ShardCount:      w.count,
			VuShardIndex:    w.vuShard,
			VuShardCount:    w.vuCount,
			Evicted:         w.evicted,
			InFlightOpCount: w.inFlight,
			CpuUtilization:  w.cpu,
			ClockMeasured:   w.clockMeasured,
			ClockOffsetNano: int64(w.clockOffset),
			ClockRttNano:    int64(w.clockRTT),
			Progress:        w.progress,
		}
		if w.slot >= 0 {
			ws.Slot = new(uint32(w.slot))
		}
		if !w.lastHeartbeat.IsZero() {
			ws.LastHeartbeatTime = pbtime.Timestamp(w.lastHeartbeat.UnixNano())
		}
		lease := ""
		if l := m.leases[id]; l != nil {
			lease = l.state
			if l.state == leaseActive && !now.Before(l.expiry) {
				lease = leaseExpired
			}
			ws.LeaseExpireTime = pbtime.Timestamp(l.expiry.UnixNano())
		}
		ws.LeaseState, _ = plantoken.ParseLeaseState(lease)
		if !w.evicted && lease == leaseActive && readyForStart(w) {
			ws.Prepared = true
			st.PreparedSlotCount++
		}
		if _, ok := m.bundles[id]; ok {
			ws.Uploaded = true
		}
		st.Workers = append(st.Workers, ws)
	}
	st.Fleet = m.fleetProgressLocked(now)
	if m.report != nil {
		st.ExitCode = new(int32(m.report.ExitCode))
	}
	return st
}

// watch sends a status at once, then each interval in which it changed,
// until ctx ends or the run reaches a final phase.
func (m *Manager) watch(ctx context.Context, interval time.Duration, send func(*workerv1.RunStatus) error) error {
	if interval <= 0 {
		interval = defaultWatchInterval
	}
	if interval < 50*time.Millisecond {
		interval = 50 * time.Millisecond
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	var last *workerv1.RunStatus
	for {
		// Every watcher shares one snapshot per statusMaxAge; an
		// unchanged snapshot is the same pointer.
		st := m.sharedStatus(m.now())
		if st != last {
			if err := send(st); err != nil {
				return err
			}
			last = st
		}
		if watchDone(st) {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-m.stopping:
			// The controller is shutting down; Shutdown waits for this
			// stream to end.
			return nil
		case <-t.C:
		}
	}
}

// checkWatchRun refuses a WatchRun that names a run other than this one
// (WatchRunRequest.run_id). Empty names this run.
func (m *Manager) checkWatchRun(runID string) error {
	if runID == "" {
		return nil
	}
	m.mu.Lock()
	open := m.runID
	m.unlock()
	if runID != open {
		return status.Error(codes.NotFound, "unknown run")
	}
	return nil
}

// watchDone reports whether the run has ended for a watcher: aborted or
// failed (neither ever gets a verdict), or completed with its verdict ready.
func watchDone(st *workerv1.RunStatus) bool {
	switch st.GetPhase() {
	case workerv1.RunPhase_RUN_PHASE_ABORTED, workerv1.RunPhase_RUN_PHASE_FAILED:
		return true
	case workerv1.RunPhase_RUN_PHASE_COMPLETED:
		return st.ExitCode != nil
	}
	return false
}

// WatchRun is the grpc-go form of the operator status stream.
func (m *Manager) WatchRun(req *workerv1.WatchRunRequest, stream workerv1.WorkerControlService_WatchRunServer) error {
	return m.watchRun(stream.Context(), req, stream.Send)
}

// watchRun checks a WatchRun call's token and run, then streams the run's
// status to send.
func (m *Manager) watchRun(ctx context.Context, req *workerv1.WatchRunRequest, send func(*workerv1.WatchRunResponse) error) error {
	if _, err := m.authorizeCtx(ctx, ActionRead); err != nil {
		return err
	}
	if err := m.checkWatchRun(req.GetRunId()); err != nil {
		return err
	}
	return m.watch(ctx, pbtime.AsDuration(req.GetInterval()), func(st *workerv1.RunStatus) error {
		return send(&workerv1.WatchRunResponse{Status: st})
	})
}

// Handler serves WorkerControlService (Connect, gRPC and gRPC-Web), plus:
//
//	GET /api/status  the RunStatus as JSON (bearer token with read access)
//	GET /metrics     Prometheus text exposition of fleet progress
//	GET /            a live dashboard that polls /api/status
func (m *Manager) Handler() http.Handler {
	mux := http.NewServeMux()
	m.mountConnect(mux)
	mux.HandleFunc("GET /api/status", m.serveStatus)
	mux.HandleFunc("GET /metrics", m.serveMetrics)
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'")
		_, _ = io.WriteString(w, dashboardHTML)
	})
	return mux
}

func (m *Manager) serveStatus(w http.ResponseWriter, r *http.Request) {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		http.Error(w, "missing bearer token", http.StatusUnauthorized)
		return
	}
	// The same check as the WatchRun RPC, run scope included.
	if _, err := m.authorizeToken(strings.TrimSpace(tok), ActionRead); err != nil {
		if errors.Is(err, ErrBadToken) {
			http.Error(w, "bad token", http.StatusUnauthorized)
		} else {
			http.Error(w, "forbidden", http.StatusForbidden)
		}
		return
	}
	raw, err := protojson.MarshalOptions{EmitUnpopulated: true}.Marshal(m.sharedStatus(m.now()))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(raw)
}

// serveMetrics writes fleet progress in the Prometheus text format. It holds
// counts only, no worker identities, so it needs no token.
func (m *Manager) serveMetrics(w http.ResponseWriter, _ *http.Request) {
	st := m.sharedStatus(m.now())
	var b strings.Builder
	gauge := func(name, help string, v float64, labels string) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s%s %g\n", name, help, name, name, labels, v)
	}
	for _, p := range []Phase{PhaseCreated, PhaseValidated, PhaseRunning, PhasePaused, PhaseFinalizing, PhaseCompleted, PhaseAborted, PhaseFailed} {
		v := 0.0
		if p.proto() == st.GetPhase() {
			v = 1
		}
		if p == PhaseCreated {
			fmt.Fprintf(&b, "# HELP typhon_controller_phase 1 for the run's current phase.\n# TYPE typhon_controller_phase gauge\n")
		}
		fmt.Fprintf(&b, "typhon_controller_phase{phase=%q} %g\n", string(p), v)
	}
	active := 0
	for _, ws := range st.GetWorkers() {
		if ws.GetLeaseState() == workerv1.LeaseState_LEASE_STATE_ACTIVE {
			active++
		}
	}
	gauge("typhon_controller_slots", "Expected worker slots.", float64(st.GetSlotCount()), "")
	gauge("typhon_controller_slots_prepared", "Strict worker slots that acknowledged engine setup.", float64(st.GetPreparedSlotCount()), "")
	gauge("typhon_controller_slots_uploaded", "Slots whose holder uploaded evidence.", float64(st.GetUploadedSlotCount()), "")
	gauge("typhon_controller_workers_active", "Workers holding a live lease.", float64(active), "")
	gauge("typhon_controller_failovers", "Slots handed to a replacement worker.", float64(st.GetFailoverCount()), "")
	var worstOffset, worstRTT float64
	for _, ws := range st.GetWorkers() {
		if !ws.GetClockMeasured() {
			continue
		}
		off := float64(ws.GetClockOffsetNano()) / 1e9
		if off < 0 {
			off = -off
		}
		worstOffset = max(worstOffset, off)
		worstRTT = max(worstRTT, float64(ws.GetClockRttNano())/1e9)
	}
	gauge("typhon_controller_clock_offset_max_seconds", "Largest |controller minus worker| wall-clock offset any worker measured.", worstOffset, "")
	gauge("typhon_controller_clock_rtt_max_seconds", "Largest heartbeat round trip behind a worker's clock measurement.", worstRTT, "")
	if f := st.GetFleet(); f != nil {
		if f.GetLatencySampleCount() > 0 {
			fmt.Fprintf(&b, "# HELP typhon_controller_fleet_latency_seconds Fleet operation latency over the last %s, merged from the workers' histograms.\n# TYPE typhon_controller_fleet_latency_seconds gauge\n", time.Duration(f.GetLatencyWindowNano()))
			for _, q := range []struct {
				label string
				v     int64
			}{{"0.5", f.GetP50Nano()}, {"0.95", f.GetP95Nano()}, {"0.99", f.GetP99Nano()}} {
				fmt.Fprintf(&b, "typhon_controller_fleet_latency_seconds{quantile=%q} %g\n", q.label, float64(q.v)/1e9)
			}
		}
		gauge("typhon_controller_fleet_latency_samples", "Operations the fleet latency quantiles are over.", float64(f.GetLatencySampleCount()), "")
		if steps := f.GetSteps(); len(steps) > 0 {
			// At most --live-steps steps, so the series stay bounded.
			fmt.Fprintf(&b, "# HELP typhon_controller_fleet_step_latency_seconds Per-step fleet operation latency over the last %s, for the steps with the most operations (--live-steps).\n# TYPE typhon_controller_fleet_step_latency_seconds gauge\n", time.Duration(f.GetLatencyWindowNano()))
			for _, s := range steps {
				if s.GetSampleCount() == 0 {
					continue
				}
				lbl := "scenario=" + quoteLabel(s.GetScenario()) + ",step=" + quoteLabel(s.GetStep())
				for _, q := range []struct {
					label string
					v     int64
				}{{"0.5", s.GetP50Nano()}, {"0.95", s.GetP95Nano()}, {"0.99", s.GetP99Nano()}} {
					fmt.Fprintf(&b, "typhon_controller_fleet_step_latency_seconds{%s,quantile=%q} %g\n", lbl, q.label, float64(q.v)/1e9)
				}
			}
			fmt.Fprintf(&b, "# HELP typhon_controller_fleet_step_latency_samples Operations each step's live quantiles are over.\n# TYPE typhon_controller_fleet_step_latency_samples gauge\n")
			for _, s := range steps {
				fmt.Fprintf(&b, "typhon_controller_fleet_step_latency_samples{scenario=%s,step=%s} %d\n", quoteLabel(s.GetScenario()), quoteLabel(s.GetStep()), s.GetSampleCount())
			}
		}
		gauge("typhon_controller_worst_worker_p95_seconds", "The slowest worker's last-second p95 latency (not the fleet's p95).", float64(f.GetP95MaxNano())/1e9, "")
	}
	ready := 0.0
	if st.ExitCode != nil {
		ready = 1
	}
	gauge("typhon_controller_verdict_ready", "1 once the fleet verdict exists.", ready, "")
	if st.ExitCode != nil {
		gauge("typhon_controller_exit_code", "Fleet verdict exit code.", float64(st.GetExitCode()), "")
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = io.WriteString(w, b.String())
}

//go:embed dashboard.html
var dashboardHTML string
