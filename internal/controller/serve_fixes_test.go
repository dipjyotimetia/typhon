package controller

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/logging"
)

// Q1: a run that waits for global capacity is not overtaken by a later
// run of a team with fewer runs in progress: once the dispatch chose it
// and the controller's limits kept it out, it bars every run submitted
// after it.
func TestHostQueueNoBypassWhenBlockedTeamHasRunInProgress(t *testing.T) {
	const upload = 1 << 20
	small := RunMemoryReservation(1, DefaultHostUploadsPerRun, upload)
	big := RunMemoryReservation(200, DefaultHostUploadsPerRun, upload)
	th := newTestHost(t, func(o *HostOptions) {
		o.MaxRuns = 6
		o.MaxQueued = 4
		o.MaxUploadBytes = upload
		o.MemoryBudgetBytes = big + small + small/2
	})
	h := th.h
	mustCreate(t, h, queueReq("b0", "b", 1))
	mustCreate(t, h, queueReq("s1", "a", 1))
	if res := mustCreate(t, h, queueReq("big", "b", 200)); res.GetRun().GetPhase() != string(PhaseQueued) {
		t.Fatalf("big %+v", res.GetRun())
	}
	// Team c has no run in progress and s2 fits the free memory, but it
	// was submitted after big.
	res := mustCreate(t, h, queueReq("s2", "c", 1))
	if res.GetRun().GetPhase() != string(PhaseQueued) {
		t.Fatalf("s2 overtook big, which waits for global capacity: %+v", res.GetRun())
	}
	if s := runSummary(t, h, "big"); s.GetQueueReason() != reasonMemory {
		t.Fatalf("big %+v", s)
	}
	// A later dispatch (every second, or on a finish) keeps the order.
	h.mu.Lock()
	out := h.dispatchLocked(h.now())
	h.unlock()
	h.launch(out)
	if len(out) != 0 {
		t.Fatalf("a later dispatch admitted %d runs past big", len(out))
	}
	cancelAndWait(t, h, "s1")
	waitAdmitted(t, h, "big")
	if s := runSummary(t, h, "s2"); s.GetPhase() != string(PhaseQueued) {
		t.Fatalf("s2 %+v", s)
	}
}

// queuedGate is a log handler that holds the "run queued" note of one
// run for a while, so CreateRun of that run is still answering when the
// run is activated. It sleeps rather than waits on the test, which would
// order the activation before CreateRun's reads for the race detector.
type queuedGate struct {
	run     string
	hold    time.Duration
	once    sync.Once
	reached chan struct{}
}

func (g *queuedGate) Enabled(context.Context, slog.Level) bool { return true }

func (g *queuedGate) Handle(_ context.Context, r slog.Record) error {
	if r.Message != "run queued" {
		return nil
	}
	match := false
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == logging.KeyRunID && a.Value.String() == g.run {
			match = true
		}
		return true
	})
	if match {
		g.once.Do(func() {
			close(g.reached)
			time.Sleep(g.hold)
		})
	}
	return nil
}

func (g *queuedGate) WithAttrs([]slog.Attr) slog.Handler { return g }
func (g *queuedGate) WithGroup(string) slog.Handler      { return g }

// Q2: a run's evidence id is fixed at submission and read without the
// Host lock (CreateRun's answer and its log note), while the run may
// already be activated on a launch goroutine when the run ahead of it
// ends. go test -race reports the activation writing it.
func TestHostEvidenceIDDoesNotRaceActivation(t *testing.T) {
	gate := &queuedGate{run: "r1", hold: time.Second, reached: make(chan struct{})}
	th := newTestHost(t, func(o *HostOptions) {
		o.MaxRuns = 1
		o.MaxQueued = 4
		o.Logger = slog.New(gate)
	})
	h := th.h
	mustCreate(t, h, queueReq("r0", "a", 1))
	type answer struct {
		res *workerv0.CreateRunResponse
		err error
	}
	got := make(chan answer, 1)
	go func() {
		res, err := h.CreateRun(queueReq("r1", "a", 1))
		got <- answer{res, err}
	}()
	<-gate.reached
	r0 := h.lookup("r0")
	if !h.cancelQueued(r0) {
		h.cancelRun(r0)
	}
	a := <-got
	if a.err != nil {
		t.Fatal(a.err)
	}
	if a.res.GetEvidenceId() == "" || a.res.GetEvidenceId() != runSummary(t, h, "r1").GetEvidenceId() {
		t.Fatalf("evidence id %q, summary %q", a.res.GetEvidenceId(), runSummary(t, h, "r1").GetEvidenceId())
	}
}

// Q4: a strict execution cancelled while queued never opened a Manager
// and claimed nothing on the evidence volume, so it may be submitted
// again; one that was activated may not.
func TestHostStrictCancelledInQueueMayBeResubmitted(t *testing.T) {
	th := newTestHost(t, func(o *HostOptions) { o.MaxRuns = 1; o.MaxQueued = 2 })
	h := th.h
	mustCreate(t, h, queueReq("blocker", "a", 1))
	strict := func() *workerv0.CreateRunRequest {
		r := queueReq("alpha", "a", 1)
		r.ExecutionId = "xqueuedonce"
		return r
	}
	if res := mustCreate(t, h, strict()); res.GetRun().GetPhase() != string(PhaseQueued) {
		t.Fatalf("not queued: %+v", res.GetRun())
	}
	cancelAndWait(t, h, "xqueuedonce")
	res, err := h.CreateRun(strict())
	if err != nil {
		t.Fatalf("resubmitting an execution that ended in the queue: %v", err)
	}
	if res.GetRun().GetPhase() != string(PhaseQueued) {
		t.Fatalf("resubmitted %+v", res.GetRun())
	}
	// Admitted this time: it claims the execution, which then never runs
	// again.
	cancelAndWait(t, h, "blocker")
	waitAdmitted(t, h, "xqueuedonce")
	cancelAndWait(t, h, "xqueuedonce")
	if _, err := h.CreateRun(strict()); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("an execution that was admitted ran again: %v", err)
	}
}

// A forged token gets one answer whether it names an active run or no
// run, so run ids are not probeable without credentials (ADR-030).
func TestHostForgedTokenAnswerDoesNotRevealActiveRuns(t *testing.T) {
	th := newTestHost(t, func(o *HostOptions) { o.MaxRuns = 2 })
	submit(t, th, "alpha", 1)
	submit(t, th, "beta", 1)
	sum, _ := canonical.Digest(hostPlan("beta"))
	wc, closeIdle := newWorkerClient(th.addr, nil, nil)
	defer closeIdle()
	reg := func(tok, run string) error {
		_, err := wc.Register(withHeader(t.Context(), http.Header{"Authorization": {"Bearer " + tok}}), &workerv0.RegisterRequest{
			RunId: run, WorkerInstanceId: "w1", PlanContentDigest: sum[:], AcceptsStartBinding: true,
		})
		return err
	}
	alpha := th.h.Manager("alpha")
	exp := time.Now().Add(time.Hour)
	active := reg(IssueJoinToken(alpha.secret, "beta", alpha.joinNonce, exp), "beta")
	none := reg(IssueJoinToken(alpha.secret, "nosuchrun", alpha.joinNonce, exp), "nosuchrun")
	if connect.CodeOf(active) != connect.CodeUnauthenticated || connect.CodeOf(none) != connect.CodeUnauthenticated {
		t.Fatalf("active %v, none %v", active, none)
	}
	if active.Error() != none.Error() {
		t.Fatalf("an active run answers %q, no run %q", active, none)
	}
}
