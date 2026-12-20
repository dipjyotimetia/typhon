package controller

import (
	"bytes"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1/workerv1connect"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
	"github.com/dipjyotimetia/typhon/internal/logging"
	"github.com/dipjyotimetia/typhon/internal/pbtime"
)

// The queue and quotas of a multi-run controller (ADR-033).
//
// A run that does not fit when it is submitted may wait in the queue
// (HostOptions.MaxQueued > 0). A queued run has its plan compiled, its run
// id and evidence id reserved and its tokens issued, but no Manager, no
// evidence directory or execution claim and no reservation: those are
// taken when it leaves the queue, and its register timeout counts from
// then. Each team's runs leave the queue in the order they were
// submitted; between teams, the team with the fewest runs in progress
// for its weight goes first. A run that the controller's own limits block
// is never overtaken (a large run is not starved by small ones behind
// it); a run that only its own team's quota blocks holds up only its
// team.

// hostRunState is where a hosted run is in its life. Guarded by Host.mu.
type hostRunState uint8

const (
	// runQueued: waiting in the queue; no Manager, no reservation.
	runQueued hostRunState = iota
	// runAdmitting: chosen by the dispatch; its reservation is taken and
	// its Manager is being opened.
	runAdmitting
	// runActive: open and driven.
	runActive
	// runFinished: ended, with or without a Manager.
	runFinished
)

// PhaseQueued is the RunSummary phase of a hosted run waiting in the
// queue. It is a phase of the Host, never of a Manager.
const PhaseQueued Phase = "queued"

// DefaultHostQueueTimeout is how long a run waits in the queue unless
// HostOptions.QueueTimeout says otherwise.
const DefaultHostQueueTimeout = time.Hour

// Refusal and queue reasons. The first three are the controller's own
// limits; team_quota is the run's team's quota.
const (
	reasonRuns          = "runs"
	reasonMemory        = "memory"
	reasonEvidence      = "evidence"
	reasonTeamQuota     = "team_quota"
	reasonNeverFits     = "never_fits"
	reasonQueueFull     = "queue_full"
	reasonTeamQueueFull = "team_queue_full"
)

// unlock releases h.mu and then runs the notes (log events) queued while
// it was held, so no event is written with the Host's lock held.
func (h *Host) unlock() {
	notes := h.notes
	h.notes = nil
	h.mu.Unlock()
	for _, n := range notes {
		n()
	}
}

// note queues f to run once h.mu is released by unlock.
func (h *Host) note(f func()) { h.notes = append(h.notes, f) }

// mayQueue reports whether req's run may wait in the queue.
func (h *Host) mayQueue(req *workerv1.CreateRunRequest) bool {
	return h.opts.MaxQueued > 0 && !req.GetNoQueue()
}

// queueTimeout is the longest req's run may wait in the queue.
func (h *Host) queueTimeout(req *workerv1.CreateRunRequest) time.Duration {
	d := h.opts.QueueTimeout
	if q := pbtime.AsDuration(req.GetQueueTimeout()); q > 0 && q < d {
		d = q
	}
	return d
}

// inProgressLocked counts the runs admitting or active.
func (h *Host) inProgressLocked() int {
	n := 0
	for _, r := range h.runs {
		if r.state == runAdmitting || r.state == runActive {
			n++
		}
	}
	return n
}

// teamUsageLocked is what each team's runs hold.
func (h *Host) teamUsageLocked() map[string]teamUsage {
	out := map[string]teamUsage{}
	for _, r := range h.runs {
		u := out[r.team]
		switch r.state {
		case runAdmitting, runActive:
			u.runs++
			u.workers += uint64(r.workers)
			u.memory += r.memRes
			u.evidence += r.evRes
		case runQueued:
			u.queued++
		default:
			continue
		}
		out[r.team] = u
	}
	return out
}

// globalBlockLocked says what of the controller's own limits keeps a run
// of the given reservation out now: its reason and the message a refused
// submit gets. Both are "" when it fits.
func (h *Host) globalBlockLocked(mem, ev uint64) (string, string) {
	active := h.inProgressLocked()
	switch {
	case active >= h.opts.MaxRuns:
		return reasonRuns, fmt.Sprintf("%d runs are in progress, the limit (--max-runs)", active)
	case h.memUsed+mem > h.opts.MemoryBudgetBytes:
		return reasonMemory, fmt.Sprintf("the run needs %d MiB of the memory budget and %d MiB of %d MiB are free (--memory-budget-mib)", mem>>20, (h.opts.MemoryBudgetBytes-h.memUsed)>>20, h.opts.MemoryBudgetBytes>>20)
	case h.opts.EvidenceBudgetBytes > 0 && h.evUsed+ev > h.opts.EvidenceBudgetBytes:
		return reasonEvidence, fmt.Sprintf("the run may write %d MiB of evidence and %d MiB of %d MiB are free (--evidence-budget-mib)", ev>>20, (h.opts.EvidenceBudgetBytes-h.evUsed)>>20, h.opts.EvidenceBudgetBytes>>20)
	}
	return "", ""
}

// neverFitsLocked says why a run could never be admitted, however long it
// waited: its reservation exceeds a whole budget (never_fits), or its
// team's quota could never hold it (team_quota). Both are "" otherwise.
func (h *Host) neverFitsLocked(r *hostedRun) (string, string) {
	return h.neverFitsSizeLocked(r.team, uint64(r.workers), r.memRes, r.evRes)
}

func (h *Host) neverFitsSizeLocked(team string, workers, mem, ev uint64) (string, string) {
	switch {
	case mem > h.opts.MemoryBudgetBytes:
		return reasonNeverFits, fmt.Sprintf("the run needs %d MiB of memory and the whole memory budget is %d MiB (--memory-budget-mib); it can never be admitted", mem>>20, h.opts.MemoryBudgetBytes>>20)
	case h.opts.EvidenceBudgetBytes > 0 && ev > h.opts.EvidenceBudgetBytes:
		return reasonNeverFits, fmt.Sprintf("the run may write %d MiB of evidence and the whole evidence budget is %d MiB (--evidence-budget-mib); it can never be admitted", ev>>20, h.opts.EvidenceBudgetBytes>>20)
	}
	if why := h.quotas.forTeam(team).neverFits(workers, mem, ev); why != "" {
		return reasonTeamQuota, fmt.Sprintf("team %q quota: %s; it can never be admitted", team, why)
	}
	return "", ""
}

// precheck refuses, before the plan is staged, a run that the decision
// under the lock in CreateRun would refuse as things stand: one that can
// never fit, one that does not fit now and may not queue, and one that
// does not fit now while the queue is full.
func (h *Host) precheck(team string, workers, mem, ev uint64, mayQueue bool) error {
	h.mu.Lock()
	defer h.unlock()
	if h.stopped {
		return connect.NewError(connect.CodeUnavailable, "controller is shutting down")
	}
	if reason, msg := h.neverFitsSizeLocked(team, workers, mem, ev); reason != "" {
		h.refused[reason]++
		return connect.NewError(connect.CodeResourceExhausted, msg)
	}
	q := h.quotas.forTeam(team)
	usage := h.teamUsageLocked()[team]
	reason, msg := "", ""
	if why := q.blocks(usage, workers, mem, ev); why != "" {
		reason, msg = reasonTeamQuota, fmt.Sprintf("team %q quota: %s", team, why)
	} else {
		reason, msg = h.globalBlockLocked(mem, ev)
	}
	if reason == "" {
		return nil
	}
	if !mayQueue {
		h.refused[reason]++
		return connect.NewError(connect.CodeResourceExhausted, msg)
	}
	if len(h.queue) >= h.opts.MaxQueued {
		h.refused[reasonQueueFull]++
		return connect.NewError(connect.CodeResourceExhausted, fmt.Sprintf("the run does not fit now (%s) and the queue holds %d runs, its limit (--max-queued)", msg, len(h.queue)))
	}
	if q.MaxQueued != nil && usage.queued >= *q.MaxQueued {
		h.refused[reasonTeamQueueFull]++
		return connect.NewError(connect.CodeResourceExhausted, fmt.Sprintf("the run does not fit now (%s) and team %q has %d runs queued, its max_queued", msg, team, usage.queued))
	}
	return nil
}

// precheckPlan refuses what Manager.Open would refuse about plan alone,
// so a queued run does not wait only to fail when it is opened.
func precheckPlan(plan *planv1.Plan, workers int, limits Limits) error {
	if plan == nil {
		return errors.New("controller: nil plan")
	}
	if run.PlanHasAbsoluteHardEnd(plan) {
		return errors.New("controller: distributed plans need a relative hard-end duration; use standalone run for an absolute deadline")
	}
	var vu uint64
	for _, sc := range plan.GetScenarios() {
		if v, ok, _ := scheduler.ParseVUs(sc.GetWorkloadModel()); ok {
			vu += uint64(v.Users)
			continue
		}
		vu += uint64(sc.GetInFlightCeiling())
	}
	hard := hardEndDuration(plan)
	if err := CheckLimits(limits, 0, vu, hard); err != nil {
		return err
	}
	if workers > 1 {
		if _, err := planSlots(workers, plan, hard); err != nil {
			return err
		}
	}
	return nil
}

// enqueueLocked puts r at the back of the queue.
func (h *Host) enqueueLocked(r *hostedRun, now time.Time, timeout time.Duration) {
	h.seq++
	r.seq = h.seq
	r.state = runQueued
	r.queuedAt = now
	r.queueDeadline = now.Add(timeout)
	h.queue = append(h.queue, r)
}

// dequeueLocked takes r out of the queue.
func (h *Host) dequeueLocked(r *hostedRun) {
	for i, q := range h.queue {
		if q == r {
			h.queue = append(h.queue[:i], h.queue[i+1:]...)
			return
		}
	}
}

// dispatchLocked admits queued runs while they fit, and returns them to
// be opened (by launch, or by CreateRun for its own run). Each team's
// runs leave in submission order. Among the teams' first runs, those
// their team's quota keeps out wait (holding up only their team); the
// rest are ordered by their team's runs in progress over its weight, then
// by submission. The first of them is admitted if the controller's limits
// hold it, and the dispatch repeats; if they do not, the dispatch stops.
// A run kept out by the memory or evidence budget then becomes a barrier
// (globalBlocked): from then on, in this dispatch and every later one, no
// run submitted after the oldest barrier is admitted while it waits,
// whatever its team's share, so smaller runs that fit in what is free
// never starve a large one. (--max-runs holds every run alike: when a
// run ends the fair order picks the next.) A barrier whose team's quota
// now keeps it out holds up only its team.
// Every run left queued gets the reason it waits for.
func (h *Host) dispatchLocked(now time.Time) []*hostedRun {
	if h.stopped {
		return nil
	}
	var out []*hostedRun
	var globalReason, globalMsg string
	var globalRun *hostedRun
	teamBlocked := map[string]string{}
	for len(h.queue) > 0 {
		usage := h.teamUsageLocked()
		teamBlocked = map[string]string{}
		var heads []*hostedRun
		seen := map[string]bool{}
		for _, r := range h.queue {
			if seen[r.team] {
				continue
			}
			seen[r.team] = true
			if why := h.quotas.forTeam(r.team).blocks(usage[r.team], uint64(r.workers), r.memRes, r.evRes); why != "" {
				teamBlocked[r.team] = fmt.Sprintf("team %q quota: %s", r.team, why)
				continue
			}
			heads = append(heads, r)
		}
		// The oldest head that already waits for global capacity bars
		// every run submitted after it.
		var barrier *hostedRun
		for _, r := range heads {
			if r.globalBlocked && (barrier == nil || r.seq < barrier.seq) {
				barrier = r
			}
		}
		var cands []*hostedRun
		for _, r := range heads {
			if barrier == nil || r.seq <= barrier.seq {
				cands = append(cands, r)
			}
		}
		if len(cands) == 0 {
			break
		}
		sort.SliceStable(cands, func(i, j int) bool {
			a, b := cands[i], cands[j]
			sa := float64(usage[a.team].runs) / h.quotas.forTeam(a.team).weight()
			sb := float64(usage[b.team].runs) / h.quotas.forTeam(b.team).weight()
			if sa != sb {
				return sa < sb
			}
			return a.seq < b.seq
		})
		c := cands[0]
		if reason, msg := h.globalBlockLocked(c.memRes, c.evRes); reason != "" {
			if reason != reasonRuns {
				// It needs more of a budget than is free, and smaller
				// runs fit in what is: without the barrier they could
				// keep it out for ever. A run held by --max-runs needs
				// no more than any other, so the fair order decides
				// when a run ends.
				c.globalBlocked = true
			}
			globalReason, globalMsg, globalRun = reason, msg, c
			break
		}
		c.globalBlocked = false
		h.dequeueLocked(c)
		c.state = runAdmitting
		c.queueReason, c.queueMsg = "", ""
		h.memUsed += c.memRes
		h.evUsed += c.evRes
		h.drivers.Add(1)
		out = append(out, c)
	}
	for _, r := range h.queue {
		switch {
		case teamBlocked[r.team] != "":
			r.queueReason, r.queueMsg = reasonTeamQuota, teamBlocked[r.team]
		case r == globalRun:
			r.queueReason, r.queueMsg = globalReason, globalMsg
		default:
			r.queueReason = globalReason
			r.queueMsg = fmt.Sprintf("runs queued ahead of it wait for capacity (%s)", globalReason)
		}
	}
	return out
}

// keepQueuedLocked decides whether a run that the dispatch did not admit
// at its submission stays queued. It returns the refusal's code, reason
// and message, or an empty reason to keep it.
func (h *Host) keepQueuedLocked(r *hostedRun, mayQueue bool) (connect.Code, string, string) {
	if !mayQueue {
		return connect.CodeResourceExhausted, r.queueReason, r.queueMsg
	}
	if n := len(h.queue) - 1; n >= h.opts.MaxQueued {
		return connect.CodeResourceExhausted, reasonQueueFull, fmt.Sprintf("the run does not fit now (%s) and the queue holds %d runs, its limit (--max-queued)", r.queueMsg, n)
	}
	q := h.quotas.forTeam(r.team)
	if q.MaxQueued != nil {
		n := h.teamUsageLocked()[r.team].queued - 1
		if n >= *q.MaxQueued {
			return connect.CodeResourceExhausted, reasonTeamQueueFull, fmt.Sprintf("the run does not fit now (%s) and team %q has %d runs queued, its max_queued", r.queueMsg, r.team, n)
		}
	}
	return 0, "", ""
}

// queuePositionsLocked is each queued run's expected place in the order
// the dispatch would admit the queue if capacity came free one run at a
// time (1 first): the dispatch's own order, with the teams whose quota
// holds them up last. It is an estimate; runs finishing change it.
func (h *Host) queuePositionsLocked() map[*hostedRun]int {
	out := make(map[*hostedRun]int, len(h.queue))
	if len(h.queue) == 0 {
		return out
	}
	usage := h.teamUsageLocked()
	left := append([]*hostedRun(nil), h.queue...)
	for pos := 1; len(left) > 0; pos++ {
		best := -1
		var bestKey [3]float64
		seen := map[string]bool{}
		for i, r := range left {
			if seen[r.team] {
				continue
			}
			seen[r.team] = true
			blocked := 0.0
			if r.queueReason == reasonTeamQuota {
				blocked = 1
			}
			key := [3]float64{blocked, float64(usage[r.team].runs) / h.quotas.forTeam(r.team).weight(), float64(r.seq)}
			if best < 0 || key[0] < bestKey[0] || key[0] == bestKey[0] && (key[1] < bestKey[1] || key[1] == bestKey[1] && key[2] < bestKey[2]) {
				best, bestKey = i, key
			}
		}
		r := left[best]
		out[r] = pos
		u := usage[r.team]
		u.runs++
		usage[r.team] = u
		left = append(left[:best], left[best+1:]...)
	}
	return out
}

// launch opens each run the dispatch admitted and drives it, each on its
// own goroutine (the dispatch counted them in h.drivers).
func (h *Host) launch(rs []*hostedRun) {
	for _, r := range rs {
		go func() {
			defer h.drivers.Done()
			if h.activate(r, false) == nil {
				h.drive(r)
			}
		}()
	}
}

// activate opens the Manager of r, which the dispatch admitted (its
// reservation is taken), and makes the run routable. When opening fails
// the run gives its reservation back and ends failed (a run CreateRun was
// opening, sync, is refused instead and never listed), and the queue is
// dispatched again. The caller owns r's h.drivers count either way.
func (h *Host) activate(r *hostedRun, sync bool) error {
	lim := h.opts.Limits
	lim.MaxWorkers = r.workers
	mgr := New(Options{
		EngineVersion:        h.opts.EngineVersion,
		TLS:                  h.opts.TLS,
		Dir:                  h.opts.Dir,
		Secret:               r.secret,
		ExpectedWorkers:      r.workers,
		MaxArrivals:          r.maxArrivals,
		MaxClockSkew:         h.opts.MaxClockSkew,
		LeaseTTL:             h.opts.LeaseTTL,
		JoinNonce:            r.nonce,
		ExecutionID:          r.execID,
		RunID:                r.id,
		EvidenceID:           legacyEvidenceID(r),
		DataDigest:           r.dataDigest,
		AllowPausedLoad:      r.allowPause,
		Gates:                r.gates,
		MaxLostShare:         r.maxLostShare,
		MinWorkers:           r.minWorkers,
		PrepareTimeout:       r.prepareTimeout,
		SharedUploadDir:      h.opts.SharedUploadDir,
		LiveSteps:            h.opts.LiveSteps,
		Logger:               h.opts.Logger,
		MaxConcurrentUploads: h.opts.MaxConcurrentUploads,
		MaxUploadBytes:       h.opts.MaxUploadBytes,
		MaxBundleBytes:       h.opts.MaxBundleBytes,
		MaxBundleSeries:      h.opts.MaxBundleSeries,
		Limits:               lim,
		Now:                  h.opts.Now,
	})
	if err := mgr.Open(hostOperator, r.plan); err != nil {
		h.activationFailed(r, sync, err.Error())
		return connect.NewError(connect.CodeFailedPrecondition, err.Error())
	}
	evidenceID := mgr.EvidenceID()
	if evidenceID != r.evidenceID {
		// r.evidenceID is fixed at submission and read without h.mu
		// from then on, so it is never written again: a Manager that
		// chose another id is not this run's.
		_ = mgr.Abort(hostOperator, r.id)
		mgr.beginStop()
		msg := fmt.Sprintf("controller: run opened evidence %q, not its reserved %q", evidenceID, r.evidenceID)
		h.activationFailed(r, sync, msg)
		return connect.NewError(connect.CodeInternal, msg)
	}
	handler := mgr.Handler()
	h.mu.Lock()
	if h.stopped {
		h.unlock()
		_ = mgr.Abort(hostOperator, r.id)
		mgr.beginStop()
		h.activationFailed(r, sync, "controller is shutting down")
		return connect.NewError(connect.CodeUnavailable, "controller is shutting down")
	}
	now := h.now()
	// The run becomes routable to its Manager only now, complete.
	r.mgr, r.handler = mgr, handler
	r.state = runActive
	r.admittedAt = now
	if sync {
		// A run that never queued was admitted when it was submitted.
		r.admittedAt = r.created
	}
	r.listed = true
	r.plan = nil
	h.admitted++
	waited := time.Duration(0)
	if !sync {
		waited = now.Sub(r.queuedAt)
	}
	h.note(func() {
		if !sync {
			logging.Event(h.log, slog.LevelInfo, "serve.run_dequeued", "run left the queue", slog.String(logging.KeyRunID, r.id),
				slog.String("team", r.team), logging.Millis("waited_ms", waited))
		}
		logging.Event(h.log, slog.LevelInfo, "serve.run_admitted", "run admitted",
			slog.String(logging.KeyRunID, r.id), slog.String("evidence_id", evidenceID),
			slog.String("team", r.team), slog.Int("workers", r.workers),
			slog.Uint64("memory_reserved_bytes", r.memRes), slog.Uint64("evidence_reserved_bytes", r.evRes))
	})
	h.unlock()
	return nil
}

// legacyEvidenceID is the evidence id a legacy run was given when it was
// submitted; a strict run's is its execution id, which Open sets.
func legacyEvidenceID(r *hostedRun) string {
	if r.execID != "" {
		return ""
	}
	return r.evidenceID
}

// activationFailed gives back r's reservation after its Manager could not
// be opened, and dispatches the queue again.
func (h *Host) activationFailed(r *hostedRun, sync bool, msg string) {
	h.mu.Lock()
	h.memUsed -= r.memRes
	h.evUsed -= r.evRes
	now := h.now()
	if sync {
		// CreateRun refuses the run: it was never listed.
		if h.runs[r.id] == r {
			delete(h.runs, r.id)
		}
		r.state = runFinished
		r.finished = now
		h.refused["open"]++
	} else {
		r.state = runFinished
		r.finished = now
		r.finalPhase = PhaseFailed
		r.errMsg = "open: " + msg
		r.plan = nil
		close(r.done)
		h.note(func() {
			logging.Event(h.log, slog.LevelError, "serve.run_open_failed", "a run that left the queue could not be opened", slog.String(logging.KeyRunID, r.id),
				slog.String("team", r.team), slog.String("error", msg))
		})
	}
	launch := h.dispatchLocked(now)
	h.unlock()
	h.launch(launch)
}

// finishQueuedLocked ends r, which is queued, without opening it: it
// leaves the queue and is listed as aborted with msg.
func (h *Host) finishQueuedLocked(r *hostedRun, now time.Time, msg string) {
	h.dequeueLocked(r)
	r.state = runFinished
	r.finished = now
	r.finalPhase = PhaseAborted
	r.errMsg = msg
	r.queueReason, r.queueMsg = "", ""
	r.plan = nil
	close(r.done)
}

// expireQueuedLocked ends every queued run past its queue deadline.
func (h *Host) expireQueuedLocked(now time.Time) {
	for _, r := range append([]*hostedRun(nil), h.queue...) {
		if now.Before(r.queueDeadline) {
			continue
		}
		waited := now.Sub(r.queuedAt)
		reason := r.queueReason
		if reason == "" {
			reason = "capacity"
		}
		h.finishQueuedLocked(r, now, fmt.Sprintf("queue timeout: waited %s for %s", waited.Round(time.Second), reason))
		h.queueExpired++
		h.note(func() {
			logging.Event(h.log, slog.LevelWarn, "serve.queue_expired", "a queued run timed out in the queue", slog.String(logging.KeyRunID, r.id),
				slog.String("team", r.team), slog.String("reason", reason), logging.Millis("waited_ms", waited))
		})
	}
}

// cancelQueued ends r if it is queued and reports whether it was.
func (h *Host) cancelQueued(r *hostedRun) bool {
	h.mu.Lock()
	if r.state != runQueued {
		h.unlock()
		return false
	}
	now := h.now()
	h.finishQueuedLocked(r, now, "cancelled while queued")
	h.queueCancelled++
	launch := h.dispatchLocked(now)
	h.unlock()
	h.launch(launch)
	return true
}

// settle times out expired queued runs and dispatches the queue. The
// janitor calls it every second; tests call it after moving the clock.
func (h *Host) settle() {
	h.mu.Lock()
	now := h.now()
	h.expireQueuedLocked(now)
	launch := h.dispatchLocked(now)
	h.retainLocked(now)
	h.unlock()
	h.launch(launch)
}

// SetQuotas replaces the team quotas (controller serve reloads them on
// SIGHUP). Runs in progress are never touched. A queued run that the new
// quotas could never admit is ended (aborted) with the reason; the queue
// is then dispatched under the new quotas.
func (h *Host) SetQuotas(q *Quotas) {
	h.mu.Lock()
	h.quotas = q
	now := h.now()
	aborted := 0
	for _, r := range append([]*hostedRun(nil), h.queue...) {
		if reason, msg := h.neverFitsLocked(r); reason != "" {
			h.finishQueuedLocked(r, now, "quotas reloaded: "+msg)
			aborted++
		}
	}
	teams := len(q.teamNames())
	launch := h.dispatchLocked(now)
	h.note(func() {
		logging.Event(h.log, slog.LevelInfo, "serve.quotas_reloaded", "team quotas replaced",
			slog.Int("teams", teams), slog.Bool("default", q != nil && q.Default != nil), slog.Int("queued_aborted", aborted))
	})
	h.unlock()
	h.launch(launch)
}

// tokenOK reports whether tok is a token of run r allowed action: signed
// with r's secret and scoped to r. It needs no Manager, so it holds for a
// queued run too.
func (r *hostedRun) tokenOK(tok, action string) bool {
	id, err := ParseToken(r.secret, tok)
	return err == nil && Authorize(id, action) == nil && id.Run == r.id
}

// view is r's Manager and handler, nil until it is opened.
func (h *Host) view(r *hostedRun) (*Manager, http.Handler) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return r.mgr, r.handler
}

// hostRunKey carries the run of a request to the WorkerControlService answers of
// a run without a Manager.
type hostRunKey struct{}

// serveWithoutManager answers a request for r, which has no Manager (it
// is queued, being opened, or ended before it was opened).
// WorkerControlService calls get queuedWorkerControl's answers; anything else needs a token of
// the run (else the same 401 as an unknown run) and is told the run is
// queued (503) or ended (410).
func (h *Host) serveWithoutManager(w http.ResponseWriter, req *http.Request, r *hostedRun, prefix string) {
	if strings.HasPrefix(strings.TrimPrefix(req.URL.Path, prefix), "/"+workerv1connect.WorkerControlServiceName+"/") {
		req.Body = http.MaxBytesReader(w, req.Body, smallRequestBytes)
		req = req.WithContext(context.WithValue(req.Context(), hostRunKey{}, r))
		h.queuedMux.ServeHTTP(w, req)
		return
	}
	if !h.adminOK(headerToken(req.Header)) && !r.tokenOK(headerToken(req.Header), ActionRead) {
		http.Error(w, "unknown run or bad token", http.StatusUnauthorized)
		return
	}
	h.mu.Lock()
	state, msg := r.state, r.errMsg
	h.mu.Unlock()
	if state == runFinished {
		http.Error(w, "run ended before it was opened: "+msg, http.StatusGone)
		return
	}
	w.Header().Set("Retry-After", "5")
	http.Error(w, "run is queued", http.StatusServiceUnavailable)
}

// queuedWorkerControl answers the WorkerControlService calls of a run that has
// no Manager. A token not signed with the run's secret gets the answer of
// a token that names no run. With a good token, RegisterWorker is Unavailable
// ("run is queued", so a worker keeps retrying) while the run waits, and
// FailedPrecondition ("run is aborted: ...", so a spare exits 0) once it
// ended without being opened; every other call is FailedPrecondition.
type queuedWorkerControl struct {
	workerv1connect.UnimplementedWorkerControlServiceHandler
	h *Host
}

func (q queuedWorkerControl) check(ctx context.Context, action string) (*hostedRun, Identity, error) {
	r, _ := ctx.Value(hostRunKey{}).(*hostedRun)
	if r == nil {
		return nil, Identity{}, errNoRun
	}
	id, err := ParseToken(r.secret, callToken(ctx))
	if err != nil || id.Run != r.id {
		return nil, Identity{}, errNoRun
	}
	if Authorize(id, action) != nil {
		return nil, Identity{}, connect.NewError(connect.CodePermissionDenied, ErrUnauthorized.Error())
	}
	return r, id, nil
}

// notOpen is the answer for a run without a Manager: Unavailable while it
// waits, FailedPrecondition "run is <phase>: <why>" once it ended.
func (q queuedWorkerControl) notOpen(r *hostedRun) error {
	q.h.mu.Lock()
	state, phase, msg := r.state, r.finalPhase, r.errMsg
	q.h.mu.Unlock()
	if state == runFinished {
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Sprintf("run is %s: %s", phase, msg))
	}
	return connect.NewError(connect.CodeUnavailable, "run is queued: it waits for capacity on the controller; registration is retried")
}

func (q queuedWorkerControl) RegisterWorker(ctx context.Context, req *workerv1.RegisterWorkerRequest) (*workerv1.RegisterWorkerResponse, error) {
	r, id, err := q.check(ctx, ActionRegister)
	if err != nil {
		return nil, err
	}
	if id.Role == RoleJoin && subtle.ConstantTimeCompare([]byte(id.Subject), []byte(r.nonce)) != 1 {
		return nil, connect.NewError(connect.CodePermissionDenied, ErrUnauthorized.Error())
	}
	if req.GetRunId() != r.id {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "unknown run")
	}
	if !bytes.Equal(req.GetPlanContentDigest(), r.digest) {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "plan digest mismatch")
	}
	return nil, q.notOpen(r)
}

func (q queuedWorkerControl) OpenSession(ctx context.Context, _ workerv1connect.WorkerControlServiceOpenSessionServerStream) error {
	r, _, err := q.check(ctx, ActionHeartbeat)
	if err != nil {
		return err
	}
	return q.notStarted(r)
}

func (q queuedWorkerControl) UploadEvidence(ctx context.Context, _ workerv1connect.WorkerControlServiceUploadEvidenceServerStream) (*workerv1.UploadEvidenceResponse, error) {
	r, _, err := q.check(ctx, ActionUpload)
	if err != nil {
		return nil, err
	}
	return nil, q.notStarted(r)
}

func (q queuedWorkerControl) ImportEvidence(ctx context.Context, _ *workerv1.ImportEvidenceRequest) (*workerv1.ImportEvidenceResponse, error) {
	r, _, err := q.check(ctx, ActionUpload)
	if err != nil {
		return nil, err
	}
	return nil, q.notStarted(r)
}

func (q queuedWorkerControl) WatchRun(ctx context.Context, _ *workerv1.WatchRunRequest, _ workerv1connect.WorkerControlServiceWatchRunServerStream) error {
	r, _, err := q.check(ctx, ActionRead)
	if err != nil {
		return err
	}
	return q.notStarted(r)
}

// notStarted answers a call other than RegisterWorker: a run without a Manager
// has no worker, session or evidence yet.
func (q queuedWorkerControl) notStarted(r *hostedRun) error {
	q.h.mu.Lock()
	state, phase, msg := r.state, r.finalPhase, r.errMsg
	q.h.mu.Unlock()
	if state == runFinished {
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Sprintf("run is %s: %s", phase, msg))
	}
	return connect.NewError(connect.CodeFailedPrecondition, "run is queued: it has no workers yet")
}

// newQueuedMux serves queuedWorkerControl, behind the same request
// validation as a running run's worker API.
func newQueuedMux(h *Host) *http.ServeMux {
	srv := connect.NewServer(validateRequests(nil))
	workerv1connect.RegisterWorkerControlServiceHandler(srv, queuedWorkerControl{h: h})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	return mux
}
