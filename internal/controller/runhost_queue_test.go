package controller

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/pbtime"
)

// hostClock is a Host clock tests move forward.
type hostClock struct {
	base   time.Time
	offset atomic.Int64
}

func newHostClock() *hostClock { return &hostClock{base: time.Now()} }

func (c *hostClock) now() time.Time          { return c.base.Add(time.Duration(c.offset.Load())) }
func (c *hostClock) advance(d time.Duration) { c.offset.Add(int64(d)) }
func (c *hostClock) set(o *HostOptions)      { o.Now = c.now }

// queueReq is a run of plan name for team, waiting long for its workers
// (so it stays in progress until cancelled).
func queueReq(name, team string, workers uint32) *workerv1.CreateRunRequest {
	return &workerv1.CreateRunRequest{
		Files:           []*workerv1.PlanFile{{Path: "plans/" + name + ".yaml", Content: []byte(name)}},
		WorkerCount:     workers,
		Team:            team,
		RegisterTimeout: pbtime.Duration(time.Hour),
		FinishGrace:     pbtime.Duration(20 * time.Second),
	}
}

func mustCreate(t *testing.T, h *Host, req *workerv1.CreateRunRequest) *workerv1.CreateRunResponse {
	t.Helper()
	res, err := h.CreateRun(req)
	if err != nil {
		t.Fatalf("create %s: %v", req.GetFiles()[0].GetPath(), err)
	}
	return res
}

func runSummary(t *testing.T, h *Host, id string) *workerv1.RunSummary {
	t.Helper()
	r := h.lookup(id)
	if r == nil {
		t.Fatalf("run %s is not listed", id)
	}
	return h.summary(r)
}

// cancelAndWait cancels the run named id and waits for it to finish.
func cancelAndWait(t *testing.T, h *Host, id string) {
	t.Helper()
	r := h.lookup(id)
	if r == nil {
		t.Fatalf("run %s is not listed", id)
	}
	if !h.cancelQueued(r) {
		h.cancelRun(r)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := h.Wait(ctx, id); err != nil {
		t.Fatalf("wait %s: %v", id, err)
	}
}

// waitAdmitted waits until the run named id has left the queue.
func waitAdmitted(t *testing.T, h *Host, id string) *workerv1.RunSummary {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		s := runSummary(t, h, id)
		if s.GetPhase() != PhaseQueued.proto() {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s still queued: %+v", id, s)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func refusedWith(t *testing.T, err error, code connect.Code, want string) {
	t.Helper()
	if connect.CodeOf(err) != code || !strings.Contains(err.Error(), want) {
		t.Fatalf("got %v, want %s containing %q", err, code, want)
	}
}

// With queueing off a run that does not fit is refused as before, and
// no_queue refuses one even when the controller queues.
func TestHostQueueOffAndNoQueueRefuse(t *testing.T) {
	th := newTestHost(t, func(o *HostOptions) { o.MaxRuns = 1 })
	mustCreate(t, th.h, queueReq("alpha", "a", 1))
	_, err := th.h.CreateRun(queueReq("beta", "a", 1))
	refusedWith(t, err, connect.CodeResourceExhausted, "the limit (--max-runs)")
	if th.h.lookup("beta") != nil {
		t.Fatal("a refused run is listed")
	}

	th2 := newTestHost(t, func(o *HostOptions) { o.MaxRuns = 1; o.MaxQueued = 4 })
	mustCreate(t, th2.h, queueReq("alpha", "a", 1))
	req := queueReq("beta", "a", 1)
	req.NoQueue = true
	_, err = th2.h.CreateRun(req)
	refusedWith(t, err, connect.CodeResourceExhausted, "the limit (--max-runs)")
	th2.h.mu.Lock()
	n, refused := len(th2.h.queue), th2.h.refused[reasonRuns]
	th2.h.mu.Unlock()
	if n != 0 || refused != 1 {
		t.Fatalf("queue %d refused %d", n, refused)
	}
}

// A queued run waits, its worker (started while it waits) keeps retrying,
// and it is admitted, run and judged when the run ahead finishes.
func TestHostQueuedRunAdmittedWhenAnotherFinishes(t *testing.T) {
	th := newTestHost(t, func(o *HostOptions) { o.MaxRuns = 1; o.MaxQueued = 2 })
	a := submit(t, th, "alpha", 1)
	b := submit(t, th, "beta", 1)
	if b.GetRun().GetPhase() != PhaseQueued.proto() || b.GetRun().GetQueuePosition() != 1 || b.GetRun().GetQueueReason() != reasonRuns ||
		pbtime.UnixNano(b.GetRun().GetQueueExpireTime()) == 0 || pbtime.UnixNano(b.GetRun().GetAdmitTime()) != 0 || b.GetRun().GetMemoryReservedBytes() != 0 {
		t.Fatalf("queued run summary %+v", b.GetRun())
	}
	if pbtime.UnixNano(a.GetRun().GetAdmitTime()) != pbtime.UnixNano(a.GetRun().GetCreateTime()) {
		t.Fatalf("a run that never queued: admitted %d created %d", pbtime.UnixNano(a.GetRun().GetAdmitTime()), pbtime.UnixNano(a.GetRun().GetCreateTime()))
	}
	if b.GetEvidenceId() == "" || !strings.HasPrefix(b.GetEvidenceId(), "beta-") {
		t.Fatalf("queued run's evidence id %q", b.GetEvidenceId())
	}
	if _, err := os.Stat(filepath.Join(th.dir, b.GetEvidenceId())); !os.IsNotExist(err) {
		t.Fatalf("a queued run has an evidence directory: %v", err)
	}
	// /api/runs lists the queued run, in progress.
	ctx, admin := th.admin(t)
	list, err := admin.ListRuns(ctx, &workerv1.ListRunsRequest{})
	if err != nil || len(list.GetRuns()) != 2 {
		t.Fatalf("list %v %v", list, err)
	}

	wctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	// beta's worker first: it is told the run is queued, and keeps trying.
	errsB := startWorkers(t, wctx, th.addr, "beta", b.GetJoinToken(), 1, countingExec(t, 5))
	time.Sleep(300 * time.Millisecond)
	if s := runSummary(t, th.h, "beta"); s.GetPhase() != PhaseQueued.proto() {
		t.Fatalf("beta left the queue while alpha runs: %+v", s)
	}
	for err := range startWorkers(t, wctx, th.addr, "alpha", a.GetJoinToken(), 1, countingExec(t, 3)) {
		if err != nil {
			t.Fatal(err)
		}
	}
	for err := range errsB {
		if err != nil {
			t.Fatalf("beta's worker: %v", err)
		}
	}
	if err := th.h.Wait(wctx, "beta"); err != nil {
		t.Fatal(err)
	}
	s := runSummary(t, th.h, "beta")
	if s.ExitCode == nil || s.GetPhase() != PhaseCompleted.proto() || pbtime.UnixNano(s.GetAdmitTime()) < pbtime.UnixNano(s.GetCreateTime()) || pbtime.UnixNano(s.GetAdmitTime()) == 0 {
		t.Fatalf("beta %+v", s)
	}
	if got := th.h.Manager("beta").MergedCounters()["completed"]; got != 5 {
		t.Fatalf("beta merged %d", got)
	}
	body := getBody(t, th.addr+"/metrics", IssueToken(hostAdminSecret, RoleOperator, "admin"))
	for _, want := range []string{"typhon_serve_runs_queued_total 1", "typhon_serve_runs_queued 0", "typhon_serve_queue_max 2", `typhon_serve_team_runs_queued{team="team-beta"} 0`} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics lack %q:\n%s", want, body)
		}
	}
}

// Within a team runs leave in submission order; between teams the team
// with fewer runs in progress goes first.
func TestHostQueueFIFOInTeamFairAcrossTeams(t *testing.T) {
	th := newTestHost(t, func(o *HostOptions) { o.MaxRuns = 2; o.MaxQueued = 10 })
	h := th.h
	mustCreate(t, h, queueReq("a1", "a", 1))
	mustCreate(t, h, queueReq("a2", "a", 1))
	for _, n := range []string{"a3", "a4"} {
		mustCreate(t, h, queueReq(n, "a", 1))
	}
	mustCreate(t, h, queueReq("b1", "b", 1))
	if p := runSummary(t, h, "b1").GetQueuePosition(); p != 1 {
		t.Fatalf("b1's position %d, want 1 (team b has no run in progress)", p)
	}
	if p, q := runSummary(t, h, "a3").GetQueuePosition(), runSummary(t, h, "a4").GetQueuePosition(); p != 2 || q != 3 {
		t.Fatalf("a3 %d a4 %d", p, q)
	}
	// a1 ends: team a has one run in progress and b none, so b1 goes
	// first although a3 was submitted before it.
	cancelAndWait(t, h, "a1")
	waitAdmitted(t, h, "b1")
	if s := runSummary(t, h, "a3"); s.GetPhase() != PhaseQueued.proto() {
		t.Fatalf("a3 overtook b1: %+v", s)
	}
	// a2 ends: a has none, b one; a3 before a4.
	cancelAndWait(t, h, "a2")
	waitAdmitted(t, h, "a3")
	if s := runSummary(t, h, "a4"); s.GetPhase() != PhaseQueued.proto() || s.GetQueuePosition() != 1 {
		t.Fatalf("a4 %+v", s)
	}
}

// A run that the controller's own limits keep out is not overtaken by a
// smaller one behind it, even one of another team that would fit.
func TestHostQueueNoBypassOfGloballyBlockedHead(t *testing.T) {
	const upload = 1 << 20
	small := RunMemoryReservation(1, DefaultHostUploadsPerRun, upload)
	big := RunMemoryReservation(200, DefaultHostUploadsPerRun, upload)
	th := newTestHost(t, func(o *HostOptions) {
		o.MaxRuns = 4
		o.MaxQueued = 4
		o.MaxUploadBytes = upload
		o.MemoryBudgetBytes = big + small/2
	})
	h := th.h
	mustCreate(t, h, queueReq("s1", "a", 1))
	mustCreate(t, h, queueReq("big", "b", 200))
	res := mustCreate(t, h, queueReq("s2", "c", 1))
	if res.GetRun().GetPhase() != PhaseQueued.proto() || res.GetRun().GetQueueReason() != reasonMemory {
		t.Fatalf("s2 bypassed the blocked run: %+v", res.GetRun())
	}
	if s := runSummary(t, h, "big"); s.GetQueueReason() != reasonMemory || s.GetQueuePosition() != 1 {
		t.Fatalf("big %+v", s)
	}
	cancelAndWait(t, h, "s1")
	waitAdmitted(t, h, "big")
	if s := runSummary(t, h, "s2"); s.GetPhase() != PhaseQueued.proto() {
		t.Fatalf("s2 %+v", s)
	}
}

// A run its own team's quota keeps out holds up only its team.
func TestHostQueueTeamQuotaBlocksOnlyItsTeam(t *testing.T) {
	one := uint64(1)
	th := newTestHost(t, func(o *HostOptions) {
		o.MaxRuns = 4
		o.MaxQueued = 4
		o.Quotas = &Quotas{Teams: map[string]Quota{"a": {MaxRuns: &one, Weight: 1}}}
	})
	h := th.h
	mustCreate(t, h, queueReq("a1", "a", 1))
	a2 := mustCreate(t, h, queueReq("a2", "a", 1))
	if a2.GetRun().GetPhase() != PhaseQueued.proto() || a2.GetRun().GetQueueReason() != reasonTeamQuota {
		t.Fatalf("a2 %+v", a2.GetRun())
	}
	b1 := mustCreate(t, h, queueReq("b1", "b", 1))
	if b1.GetRun().GetPhase() == PhaseQueued.proto() {
		t.Fatalf("b1 held up by team a's quota: %+v", b1.GetRun())
	}
	// With no queueing a team-quota refusal names the quota.
	th2 := newTestHost(t, func(o *HostOptions) {
		o.Quotas = &Quotas{Teams: map[string]Quota{"a": {MaxRuns: &one, Weight: 1}}}
	})
	mustCreate(t, th2.h, queueReq("a1", "a", 1))
	_, err := th2.h.CreateRun(queueReq("a2", "a", 1))
	refusedWith(t, err, connect.CodeResourceExhausted, `team "a" quota`)
	cancelAndWait(t, h, "a1")
	waitAdmitted(t, h, "a2")
}

// A run that could never fit is refused at once, queue or not.
func TestHostQueueRefusesWhatNeverFits(t *testing.T) {
	zero, two := uint64(0), uint64(2)
	th := newTestHost(t, func(o *HostOptions) {
		o.MaxQueued = 4
		o.MemoryBudgetBytes = RunMemoryReservation(3, DefaultHostUploadsPerRun, DefaultMaxUploadBytes)
		o.Quotas = &Quotas{
			Default: &Quota{MaxWorkers: &two, Weight: 1},
			Teams:   map[string]Quota{"search": {MaxRuns: &zero, Weight: 1}},
		}
	})
	h := th.h
	_, err := h.CreateRun(queueReq("big", "", 4))
	refusedWith(t, err, connect.CodeResourceExhausted, "memory budget")
	_, err = h.CreateRun(queueReq("s", "search", 1))
	refusedWith(t, err, connect.CodeResourceExhausted, "max_runs 0")
	_, err = h.CreateRun(queueReq("w", "other", 3))
	refusedWith(t, err, connect.CodeResourceExhausted, "max_workers 2")
	h.mu.Lock()
	nf, tq, n := h.refused[reasonNeverFits], h.refused[reasonTeamQuota], len(h.queue)
	h.mu.Unlock()
	if nf != 1 || tq != 2 || n != 0 {
		t.Fatalf("never_fits %d team_quota %d queued %d", nf, tq, n)
	}
}

// --max-queued and a team's max_queued bound the queue.
func TestHostQueueFull(t *testing.T) {
	one, zero := uint64(1), uint64(0)
	th := newTestHost(t, func(o *HostOptions) {
		o.MaxRuns = 1
		o.MaxQueued = 2
		o.Quotas = &Quotas{Teams: map[string]Quota{"one": {MaxQueued: &one, Weight: 1}, "none": {MaxQueued: &zero, Weight: 1}}}
	})
	h := th.h
	mustCreate(t, h, queueReq("r0", "x", 1))
	mustCreate(t, h, queueReq("r1", "one", 1))
	_, err := h.CreateRun(queueReq("r2", "one", 1))
	refusedWith(t, err, connect.CodeResourceExhausted, `team "one" has 1 runs queued`)
	_, err = h.CreateRun(queueReq("r3", "none", 1))
	refusedWith(t, err, connect.CodeResourceExhausted, "max_queued")
	mustCreate(t, h, queueReq("r4", "x", 1))
	_, err = h.CreateRun(queueReq("r5", "x", 1))
	refusedWith(t, err, connect.CodeResourceExhausted, "--max-queued")
	h.mu.Lock()
	qf, tqf := h.refused[reasonQueueFull], h.refused[reasonTeamQueueFull]
	h.mu.Unlock()
	if qf != 1 || tqf != 2 {
		t.Fatalf("queue_full %d team_queue_full %d", qf, tqf)
	}
}

// A queued run leaves the queue unadmitted at its queue timeout (the
// shorter of the controller's and the submit's); its tokens cover the
// wait.
func TestHostQueueTimeoutAndTokenTTL(t *testing.T) {
	clk := newHostClock()
	th := newTestHost(t, func(o *HostOptions) {
		clk.set(o)
		o.MaxRuns = 1
		o.MaxQueued = 2
		o.QueueTimeout = 10 * time.Minute
	})
	h := th.h
	a := mustCreate(t, h, queueReq("alpha", "a", 1))
	req := queueReq("beta", "a", 1)
	req.QueueTimeout = pbtime.Duration(time.Minute)
	b := mustCreate(t, h, req)
	c := mustCreate(t, h, queueReq("gamma", "a", 1))
	base := hardEndDuration(hostPlan("x")) + time.Hour + 24*time.Hour
	exp := func(res *workerv1.CreateRunResponse) time.Duration {
		return time.Unix(0, pbtime.UnixNano(res.GetTokensExpireTime())).Sub(time.Unix(0, pbtime.UnixNano(res.GetRun().GetCreateTime())))
	}
	if exp(a) != base || exp(b) != base+time.Minute || exp(c) != base+10*time.Minute {
		t.Fatalf("token lifetimes %s %s %s, want %s plus the queue timeout", exp(a), exp(b), exp(c), base)
	}
	if got := time.Unix(0, pbtime.UnixNano(b.GetRun().GetQueueExpireTime())).Sub(clk.now()); got != time.Minute {
		t.Fatalf("beta's queue deadline in %s", got)
	}
	clk.advance(2 * time.Minute)
	h.settle()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := h.Wait(ctx, "beta"); err != nil {
		t.Fatal(err)
	}
	s := runSummary(t, h, "beta")
	if s.GetPhase() != PhaseAborted.proto() || s.GetErrorMessage() != "queue timeout: waited 2m0s for runs" || s.ExitCode != nil || s.GetFinishTime() == nil {
		t.Fatalf("expired run %+v", s)
	}
	if s := runSummary(t, h, "gamma"); s.GetPhase() != PhaseQueued.proto() || s.GetQueuePosition() != 1 {
		t.Fatalf("gamma %+v", s)
	}
	h.mu.Lock()
	expired := h.queueExpired
	h.mu.Unlock()
	if expired != 1 {
		t.Fatalf("expired %d", expired)
	}
	// Its worker is told the run ended: "run is aborted", which a spare
	// takes as the end of its wait.
	sum, _ := canonical.Digest(hostPlan("beta"))
	wc, closeIdle := newWorkerClient(th.addr, nil, nil)
	defer closeIdle()
	_, err := wc.RegisterWorker(withHeader(t.Context(), http.Header{"Authorization": {"Bearer " + b.GetJoinToken()}}), &workerv1.RegisterWorkerRequest{
		RunId: "beta", WorkerInstanceId: "w", PlanContentDigest: sum[:],
	})
	if !runEnded(err) || !strings.Contains(err.Error(), "queue timeout") {
		t.Fatalf("register on an expired run: %v", err)
	}
}

// CancelRun of a queued run (by its operator token or the admin token)
// ends it at once; shutdown ends every queued run.
func TestHostCancelQueuedAndShutdown(t *testing.T) {
	th := newTestHost(t, func(o *HostOptions) { o.MaxRuns = 1; o.MaxQueued = 3 })
	submit(t, th, "alpha", 1)
	b := submit(t, th, "beta", 1)
	submit(t, th, "gamma", 1)
	submit(t, th, "delta", 1)
	ctx, admin := th.admin(t)
	if _, err := admin.CancelRun(WithBearer(t.Context(), b.GetOperatorToken()), &workerv1.CancelRunRequest{RunId: "beta"}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.CancelRun(ctx, &workerv1.CancelRunRequest{RunId: "gamma"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"beta", "gamma"} {
		s := runSummary(t, th.h, id)
		if s.GetPhase() != PhaseAborted.proto() || s.GetErrorMessage() != "cancelled while queued" {
			t.Fatalf("%s %+v", id, s)
		}
	}
	// A viewer of the other run cannot cancel it.
	if _, err := admin.CancelRun(WithBearer(t.Context(), b.GetViewerToken()), &workerv1.CancelRunRequest{RunId: "delta"}); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("beta's viewer cancelled delta: %v", err)
	}
	sctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	if err := th.h.Shutdown(sctx); err != nil {
		t.Fatal(err)
	}
	s := runSummary(t, th.h, "delta")
	if s.GetPhase() != PhaseAborted.proto() || !strings.Contains(s.GetErrorMessage(), "shutting down") {
		t.Fatalf("delta after shutdown %+v", s)
	}
	th.h.mu.Lock()
	cancelled := th.h.queueCancelled
	th.h.mu.Unlock()
	if cancelled != 3 {
		t.Fatalf("cancelled %d", cancelled)
	}
}

// A queued run's worker API: a good token is told the run is queued
// (Unavailable, retried), a token not signed with the run's secret gets
// the unknown-run answer, and nothing else is served.
func TestHostQueuedRunWorkerAnswers(t *testing.T) {
	th := newTestHost(t, func(o *HostOptions) { o.MaxRuns = 1; o.MaxQueued = 2 })
	a := submit(t, th, "alpha", 1)
	b := submit(t, th, "beta", 1)
	sum, _ := canonical.Digest(hostPlan("beta"))
	wc, closeIdle := newWorkerClient(th.addr, nil, nil)
	defer closeIdle()
	reg := func(tok string, digest []byte) error {
		_, err := wc.RegisterWorker(withHeader(t.Context(), http.Header{"Authorization": {"Bearer " + tok}}), &workerv1.RegisterWorkerRequest{
			RunId: "beta", WorkerInstanceId: "w1", PlanContentDigest: digest,
		})
		return err
	}
	err := reg(b.GetJoinToken(), sum[:])
	if connect.CodeOf(err) != connect.CodeUnavailable || !isRunQueued(err) {
		t.Fatalf("queued register: %v", err)
	}
	if err := reg(b.GetJoinToken(), []byte("nope")); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("wrong digest: %v", err)
	}
	// A token naming beta, signed with alpha's secret.
	alpha := th.h.Manager("alpha")
	forged := IssueJoinToken(alpha.secret, "beta", alpha.joinNonce, time.Now().Add(time.Hour))
	if err := reg(forged, sum[:]); connect.CodeOf(err) != connect.CodeUnauthenticated || err.Error() != errNoRun.Error() {
		t.Fatalf("forged token: %v", err)
	}
	// beta's own secret but another join nonce.
	r := th.h.lookup("beta")
	if err := reg(IssueJoinToken(r.secret, "beta", "other-nonce", time.Now().Add(time.Hour)), sum[:]); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("wrong nonce: %v", err)
	}
	// A viewer token may not register.
	if err := reg(b.GetViewerToken(), sum[:]); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("viewer registered: %v", err)
	}
	// Status pages: the run's token is told it is queued; others get 401.
	if code := getStatus(t, th.addr+"/runs/beta/api/status", b.GetViewerToken()); code != http.StatusServiceUnavailable {
		t.Fatalf("queued status: %d", code)
	}
	if code := getStatus(t, th.addr+"/api/status", b.GetViewerToken()); code != http.StatusServiceUnavailable {
		t.Fatalf("queued status by token: %d", code)
	}
	if code := getStatus(t, th.addr+"/runs/beta/api/status", a.GetViewerToken()); code != http.StatusUnauthorized {
		t.Fatalf("alpha's viewer read queued beta: %d", code)
	}
	if code := getStatus(t, th.addr+"/api/runs/beta", b.GetViewerToken()); code != http.StatusOK {
		t.Fatalf("beta's viewer read its summary: %d", code)
	}
	watch, err := wc.WatchRun(withHeader(t.Context(), http.Header{"Authorization": {"Bearer " + b.GetViewerToken()}}), &workerv1.WatchRunRequest{RunId: "beta"})
	if err == nil {
		_, err = watch.Receive()
	}
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("watch of a queued run: %v", err)
	}
}

// A queued run whose Manager cannot be opened when it leaves the queue
// (here a strict execution whose directory appeared meanwhile: its claim
// at Open fails closed) ends failed, gives its reservation back, and the queue
// moves on.
func TestHostQueueActivationFailure(t *testing.T) {
	th := newTestHost(t, func(o *HostOptions) { o.MaxRuns = 1; o.MaxQueued = 3 })
	h := th.h
	mustCreate(t, h, queueReq("alpha", "a", 1))
	x := queueReq("alpha", "a", 1)
	x.ExecutionId = "xcollide"
	mustCreate(t, h, x)
	mustCreate(t, h, queueReq("gamma", "a", 1))
	// Submitting it again is refused while it is queued.
	if _, err := h.CreateRun(x); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("second submit of a queued execution: %v", err)
	}
	if err := os.Mkdir(filepath.Join(th.dir, "xcollide"), 0o755); err != nil {
		t.Fatal(err)
	}
	cancelAndWait(t, h, "alpha")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := h.Wait(ctx, "xcollide"); err != nil {
		t.Fatal(err)
	}
	s := runSummary(t, h, "xcollide")
	if s.GetPhase() != PhaseFailed.proto() || !strings.HasPrefix(s.GetErrorMessage(), "open: ") || !strings.Contains(s.GetErrorMessage(), "already admitted") || s.ExitCode != nil {
		t.Fatalf("collided execution %+v", s)
	}
	g := waitAdmitted(t, h, "gamma")
	h.mu.Lock()
	mem, ev := h.memUsed, h.evUsed
	h.mu.Unlock()
	if mem != g.GetMemoryReservedBytes() || ev != g.GetEvidenceReservedBytes() {
		t.Fatalf("reservations %d %d, want gamma's alone %d %d", mem, ev, g.GetMemoryReservedBytes(), g.GetEvidenceReservedBytes())
	}
	// A strict execution already on the volume is refused at submission.
	y := queueReq("alpha", "a", 1)
	y.ExecutionId = "xcollide2"
	if err := os.Mkdir(filepath.Join(th.dir, "xcollide2"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := h.CreateRun(y); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("execution already on the volume: %v", err)
	}
}

// A queued strict quorum (ADR-031): its workers start while it waits;
// once admitted its register timeout counts from then, the Host seals
// the fleet with the quorum, and the execution collects.
func TestHostQueuedStrictQuorum(t *testing.T) {
	th := newTestHost(t, func(o *HostOptions) { o.MaxRuns = 1; o.MaxQueued = 1 })
	mustCreate(t, th.h, queueReq("blocker", "a", 1))
	ctx, admin := th.admin(t)
	res, err := admin.CreateRun(ctx, &workerv1.CreateRunRequest{
		Files:           []*workerv1.PlanFile{{Path: "plans/alpha.yaml", Content: []byte("alpha")}},
		WorkerCount:     3,
		MinWorkerCount:  2,
		ExecutionId:     "xqueuedquorum",
		RegisterTimeout: pbtime.Duration(4 * time.Second),
		PrepareTimeout:  pbtime.Duration(20 * time.Second),
		FinishGrace:     pbtime.Duration(20 * time.Second),
	})
	if err != nil || res.GetRun().GetPhase() != PhaseQueued.proto() {
		t.Fatalf("strict quorum not queued: %v %v", res.GetRun(), err)
	}
	wctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	errs := make(chan error, 2)
	for _, sub := range []string{"q1", "q2"} {
		go func() {
			errs <- RunWorker(wctx, WorkerConfig{Addr: th.addr, Plan: hostPlan("alpha"), Token: res.GetJoinToken(), InstanceID: sub,
				ExecutionID: "xqueuedquorum", Exec: strictBundleExec(t, new(atomic.Int32))})
		}()
	}
	// Longer in the queue than the register timeout: it counts from the
	// admission, not the submission.
	time.Sleep(5 * time.Second)
	cancelAndWait(t, th.h, "blocker")
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if err := th.h.Wait(wctx, "xqueuedquorum"); err != nil {
		t.Fatal(err)
	}
	gotRes, err := admin.GetRun(ctx, &workerv1.GetRunRequest{RunId: "xqueuedquorum"})
	got := gotRes.GetRun()
	if err != nil || got.ExitCode == nil || got.GetErrorMessage() != "" {
		t.Fatalf("queued strict quorum: %v %v", got, err)
	}
	vr, err := VerifyExecution(filepath.Join(th.dir, "xqueuedquorum"))
	if err != nil || !vr.Committed || int32(vr.ExitCode) != got.GetExitCode() {
		t.Fatalf("collect %+v %v; verdict %d", vr, err, got.GetExitCode())
	}
}
