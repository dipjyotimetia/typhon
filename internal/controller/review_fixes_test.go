package controller

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// B1: a failed run grants no slot. A worker that registered now could only
// wait for a start that never comes.
func TestRegisterRefusedOnFailedRun(t *testing.T) {
	plan := testPlan("demo", int64(time.Minute), 1)
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1})
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	if err := m.Fail(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	_, err := registerAs(t, m, plan, "w1")
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "run is failed") {
		t.Fatalf("register on a failed run: %v, want FailedPrecondition run is failed", err)
	}
	if !runEnded(connect.NewError(connect.CodeFailedPrecondition, status.Convert(err).Message())) {
		t.Fatal("a spare would not see a failed run as ended")
	}
}

// B3: an outage record that cannot be read fails the resume instead of
// being dropped from controller_outage_seconds.
func TestResumeRefusesUnreadableOutageRecord(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	const id = "xoutage"
	plan := testPlan("demo", int64(time.Minute), 1)
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, ExecutionID: id, Resume: true})
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	execDir := filepath.Join(dir, id)
	intent := `{"schema":"` + intentSchema + `","execution_id":"` + id + `","written_unix_nano":1,"scheduled_start_unix_nano":2,"prepared_roster":[{"slot":0,"worker_id":"w","fence":1}]}`
	if err := os.WriteFile(filepath.Join(execDir, startIntentFile), []byte(intent), 0o644); err != nil {
		t.Fatal(err)
	}
	// A directory under the record's name: it exists but cannot be read.
	if err := os.Mkdir(filepath.Join(execDir, resumePrefix+"001.json"), 0o755); err != nil {
		t.Fatal(err)
	}
	err := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, ExecutionID: id, Resume: true}).Open(op, plan)
	if err == nil || !strings.Contains(err.Error(), "outage record 1") {
		t.Fatalf("resume over an unreadable outage record: %v", err)
	}
	if err := os.Remove(filepath.Join(execDir, resumePrefix+"001.json")); err != nil {
		t.Fatal(err)
	}
	other := `{"schema":"` + resumeSchema + `","execution_id":"someone-else","number":1}`
	if err := os.WriteFile(filepath.Join(execDir, resumePrefix+"001.json"), []byte(other), 0o644); err != nil {
		t.Fatal(err)
	}
	err = New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, ExecutionID: id, Resume: true}).Open(op, plan)
	if err == nil || !strings.Contains(err.Error(), "not this execution's") {
		t.Fatalf("resume over another execution's outage record: %v", err)
	}
}

// B4: resubmitting a strict execution id the Host already ran is refused
// before the finished run's listing is dropped.
func TestHostRefusesFinishedStrictExecutionAgain(t *testing.T) {
	th := newTestHost(t, nil)
	ctx, admin := th.admin(t)
	req := &workerv0.CreateRunRequest{
		Files:               []*workerv0.PlanFile{{Path: "plans/alpha.yaml", Content: []byte("alpha")}},
		Workers:             1,
		ExecutionId:         "xagain",
		RegisterTimeoutNano: int64(100 * time.Millisecond),
	}
	if _, err := admin.CreateRun(ctx, req); err != nil {
		t.Fatal(err)
	}
	wctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := th.h.Wait(wctx, "xagain"); err != nil {
		t.Fatal(err)
	}
	_, err := admin.CreateRun(ctx, req)
	if connect.CodeOf(err) != connect.CodeAlreadyExists || !strings.Contains(err.Error(), "never runs twice") {
		t.Fatalf("second submit: %v, want AlreadyExists", err)
	}
	got, err := admin.GetRun(ctx, &workerv0.GetRunRequest{RunId: "xagain"})
	if err != nil || got.GetFinishedUnixNano() == 0 {
		t.Fatalf("the finished execution is no longer listed: %v %v", got, err)
	}
}

// B7: a cancelled started run waits for uploads on the Host's clock and
// the poll ticker, and is finished partially once the grace has passed.
func TestHostCancelRunningUsesHostClock(t *testing.T) {
	var mu = make(chan struct{}, 1)
	base := time.Now()
	var offset time.Duration
	now := func() time.Time {
		mu <- struct{}{}
		defer func() { <-mu }()
		return base.Add(offset)
	}
	th := newTestHost(t, func(o *HostOptions) { o.Now = now })
	res := submit(t, th, "alpha", 1)
	ctx, admin := th.admin(t)
	wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	hang := func(ctx context.Context, _ run.Config) (run.Summary, error) {
		<-ctx.Done()
		return run.Summary{}, ctx.Err()
	}
	errs := startWorkers(t, wctx, th.addr, "alpha", res.GetJoinToken(), 1, hang)
	mgr := th.h.Manager("alpha")
	for mgr.Progress(now()).Phase != PhaseRunning {
		if wctx.Err() != nil {
			t.Fatal("never started")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// The worker never uploads; skip the Host clock past the cancel grace.
	if _, err := admin.CancelRun(ctx, &workerv0.CancelRunRequest{RunId: "alpha"}); err != nil {
		t.Fatal(err)
	}
	mu <- struct{}{}
	offset += hostCancelGrace + time.Minute
	<-mu
	if err := th.h.Wait(wctx, "alpha"); err != nil {
		t.Fatal(err)
	}
	cancel()
	for range errs {
	}
	got, err := admin.GetRun(ctx, &workerv0.GetRunRequest{RunId: "alpha"})
	if err != nil || !strings.HasPrefix(got.GetError(), "cancelled") {
		t.Fatalf("cancelled run: %v %v", got, err)
	}
}

// A hosted strict quorum (ADR-031): three slots, min_workers two, two
// workers come; the Host seals the fleet at the register timeout, the two
// prepare and run, and the committed execution collects with two slots.
func TestHostStrictQuorum(t *testing.T) {
	th := newTestHost(t, nil)
	ctx, admin := th.admin(t)
	res, err := admin.CreateRun(ctx, &workerv0.CreateRunRequest{
		Files:               []*workerv0.PlanFile{{Path: "plans/alpha.yaml", Content: []byte("alpha")}},
		Workers:             3,
		MinWorkers:          2,
		ExecutionId:         "xhostquorum",
		RegisterTimeoutNano: int64(2 * time.Second),
		PrepareTimeoutNano:  int64(20 * time.Second),
		FinishGraceNano:     int64(20 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	wctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	errs := make(chan error, 2)
	for _, sub := range []string{"q1", "q2"} {
		go func() {
			errs <- RunWorker(wctx, WorkerConfig{Addr: th.addr, Plan: hostPlan("alpha"), Token: res.GetJoinToken(), InstanceID: sub,
				ExecutionID: "xhostquorum", Exec: strictBundleExec(t, new(atomic.Int32))})
		}()
	}
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if err := th.h.Wait(wctx, "xhostquorum"); err != nil {
		t.Fatal(err)
	}
	got, err := admin.GetRun(ctx, &workerv0.GetRunRequest{RunId: "xhostquorum"})
	if err != nil || !got.GetVerdictReady() || got.GetError() != "" {
		t.Fatalf("hosted strict quorum: %v %v", got, err)
	}
	vr, err := VerifyExecution(filepath.Join(th.dir, "xhostquorum"))
	if err != nil || !vr.Committed || int32(vr.ExitCode) != got.GetExitCode() {
		t.Fatalf("collect %+v %v; verdict %d", vr, err, got.GetExitCode())
	}
}
