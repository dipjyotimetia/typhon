package controller

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

// R1: a resumable run whose controller stays up while one worker is cut
// off from it (a partition, not a crash). The worker is autonomous, so it
// keeps its whole load; when the partition heals it must get its lease
// back at its fence and upload, so the merged result covers the load the
// target took. Before the fix its renewal and upload were refused and the
// slot passed as tolerated lost load.
func TestResumablePartitionedHolderComesBack(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	plan := lostPlan("constant:100/s", 100*time.Second)
	opts := resumableOpts(dir, clk, 2, func(o *Options) {
		o.MaxLostShare = 0.6
		o.LeaseTTL = 5 * time.Second
	})
	f, tokens := startResumable(t, plan, opts)
	// w0 keeps renewing; w1 is partitioned for 40 s.
	for range 10 {
		clk.Advance(4 * time.Second)
		if _, err := f.m.Renew("w0", tokens["w0"], clk.Now()); err != nil {
			t.Fatal(err)
		}
		if err := f.m.Tick(clk.Now()); err != nil {
			t.Fatal(err)
		}
	}
	f.m.mu.Lock()
	lost := f.m.slots[1].lost
	f.m.mu.Unlock()
	if !lost {
		t.Fatal("the partitioned holder's slot was not marked lost")
	}
	// The partition heals: w1 renews at its own fence and uploads.
	if _, err := f.m.Renew("w1", tokens["w1"], clk.Now()); err != nil {
		t.Fatalf("the healed holder's renewal: %v", err)
	}
	if p := f.m.Progress(clk.Now()); p.Registered != 2 || p.Lost != 0 {
		t.Fatalf("progress after the heal %+v", p)
	}
	clk.Advance(70 * time.Second)
	for _, id := range []string{"w0", "w1"} {
		if up := f.upload(id, tokens[id], okBundle); !up.GetAccepted() {
			t.Fatalf("upload %s %+v", id, up)
		}
	}
	if err := f.m.Tick(clk.Now()); err != nil {
		t.Fatal(err)
	}
	if err := f.m.Finish(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	rep, _ := f.m.Report()
	if rep.ExitCode != 0 || hasSignal(rep.Validity, AutonomousSlotUnaccounted) {
		t.Fatalf("verdict %d %+v", rep.ExitCode, rep.Validity)
	}
}

// R1 for an upload with no session first, and the fence still binds: an
// upload under another fence is refused, the holder's own is taken.
func TestResumableLapsedHolderUploadsAtItsFence(t *testing.T) {
	clk := newFakeClock()
	plan := lostPlan("constant:100/s", 100*time.Second)
	opts := resumableOpts(t.TempDir(), clk, 2, func(o *Options) { o.LeaseTTL = 5 * time.Second })
	f, tokens := startResumable(t, plan, opts)
	clk.Advance(150 * time.Second)
	if err := f.m.Tick(clk.Now()); err != nil {
		t.Fatal(err)
	}
	if up := f.upload("w1", tokens["w1"]+7, okBundle); up.GetAccepted() {
		t.Fatal("an upload under another fence was taken")
	}
	for _, id := range []string{"w0", "w1"} {
		if up := f.upload(id, tokens[id], okBundle); !up.GetAccepted() {
			t.Fatalf("upload %s %+v", id, up)
		}
	}
}

// R1 in a strict execution with --resume: the same partition heal.
func TestStrictResumablePartitionedHolderComesBack(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	plan := testPlan("demo", int64(100*time.Second), 1, 1)
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 2, ExecutionID: "xheal", Resume: true, MaxLostShare: 0.6,
		LeaseTTL: 5 * time.Second, StartLead: -1, Now: clk.Now, Image: "img@sha256:" + strings.Repeat("a", 64)})
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	r := &strictRun{t: t, m: m, dir: dir, id: "xheal", plan: plan, sum: sum[:], fence: map[string]uint64{}}
	r.register("a")
	r.register("b")
	if err := m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		clk.Advance(4 * time.Second)
		if _, err := m.Renew("a", r.fence["a"], clk.Now()); err != nil {
			t.Fatal(err)
		}
		if err := m.Tick(clk.Now()); err != nil {
			t.Fatal(err)
		}
	}
	if ph := m.Progress(clk.Now()).Phase; ph != PhaseRunning {
		t.Fatalf("phase %s with a tolerance", ph)
	}
	if _, err := m.Renew("b", r.fence["b"], clk.Now()); err != nil {
		t.Fatalf("the healed holder's renewal: %v", err)
	}
	clk.Advance(70 * time.Second)
	for _, id := range []string{"a", "b"} {
		if up, err := r.upload(id, r.bundle(5)); err != nil || !up.GetAccepted() {
			t.Fatalf("upload %s %+v %v", id, up, err)
		}
	}
	if err := m.Tick(clk.Now()); err != nil {
		t.Fatal(err)
	}
	if err := m.Finish(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	if rep, _ := m.Report(); rep.ExitCode != 0 {
		t.Fatalf("verdict %+v", rep.Validity)
	}
}

// R1(b) in a strict execution with --resume: a slot whose autonomous
// holder never uploaded makes the result invalid within the tolerance,
// and collect agrees.
func TestStrictResumableMissingSlotIsInvalid(t *testing.T) {
	dir := t.TempDir()
	plan := testPlan("demo", int64(time.Minute), 1, 1)
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 2, ExecutionID: "xgone", Resume: true, MaxLostShare: 0.6,
		Image: "img@sha256:" + strings.Repeat("a", 64)})
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	r := &strictRun{t: t, m: m, dir: dir, id: "xgone", plan: plan, sum: sum[:], fence: map[string]uint64{}}
	r.register("a")
	r.register("b")
	if err := m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	lapse(m, "b")
	if err := m.Tick(time.Now()); err != nil {
		t.Fatal(err)
	}
	if up, err := r.upload("a", r.bundle(5)); err != nil || !up.GetAccepted() {
		t.Fatalf("upload a %+v %v", up, err)
	}
	if err := m.FinishPartial(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	rep, _ := m.Report()
	if rep.ExitCode != 2 || !hasFailed(rep.Validity, AutonomousSlotUnaccounted) {
		t.Fatalf("verdict %d %+v", rep.ExitCode, rep.Validity)
	}
	res, err := VerifyExecution(r.path())
	if err != nil || res.ExitCode != 2 {
		t.Fatalf("collect %+v %v", res, err)
	}
}

// R4: a resumable run syncs a stored bundle before it takes commitMu, so
// a slow sync holds up neither other commits nor Finish.
func TestResumableUploadSyncsOutsideCommitLock(t *testing.T) {
	clk := newFakeClock()
	plan := lostPlan("constant:100/s", 100*time.Second)
	f, tokens := startResumable(t, plan, resumableOpts(t.TempDir(), clk, 1, nil))
	var mu sync.Mutex
	held, calls := false, 0
	prev := syncUploadFile
	syncUploadFile = func(path string) error {
		free := f.m.commitMu.TryLock()
		if free {
			f.m.commitMu.Unlock()
		}
		mu.Lock()
		calls++
		held = held || !free
		mu.Unlock()
		return prev(path)
	}
	t.Cleanup(func() { syncUploadFile = prev })
	if up := f.upload("w0", tokens["w0"], okBundle); !up.GetAccepted() {
		t.Fatalf("upload %+v", up)
	}
	if calls == 0 || held {
		t.Fatalf("sync calls %d, under commitMu %t", calls, held)
	}
}

// R2: an autonomous worker whose exec returns after the hard end and
// graceful stop, while the controller is down and its lease has lapsed,
// ran its load window: it keeps its evidence and uploads it once a
// resumed controller is back, instead of taking the lapse as a lost lease.
func TestAutonomousWorkerUploadsAfterLateExecReturn(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	plan := testPlan("demo", int64(3*time.Second), 1)
	// No graceful stop: autonomy ends exactly at the hard end.
	plan.Scenarios[0].WorkloadModel = "constant:1/s,gracefulStop=0s"
	newMgr := func() *Manager {
		return New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, Resume: true, EvidenceID: journalRun, StartLead: 200 * time.Millisecond})
	}
	var cur atomic.Pointer[bufconn.Listener]
	serve := func(m *Manager) *bufconn.Listener {
		lis := bufconn.Listen(1 << 20)
		cur.Store(lis)
		go func() { _ = m.Serve(lis) }()
		return lis
	}
	a := newMgr()
	if err := a.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lisA := serve(a)
	go func() {
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if a.Progress(time.Now()).Registered == 1 {
				_ = a.Start(op, "demo")
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return cur.Load().DialContext(ctx) }
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	var cut atomic.Int32
	exec := func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		window, err := cfg.AwaitStart(ctx)
		if err != nil {
			return run.Summary{}, err
		}
		// The load ends at the hard end; writing the evidence takes until
		// well past the lease's expiry.
		select {
		case <-time.After(time.Until(time.Unix(0, window.HardEndUnixNano)) + 4*time.Second):
		case <-ctx.Done():
			cut.Add(1)
		}
		out := t.TempDir()
		counters, _ := proto.Marshal(&evidencev1.Counters{Values: map[string]uint64{"ops.completed": 1, "scheduled": 1, "started": 1}})
		pb, _ := proto.Marshal(cfg.Plan)
		for name, b := range map[string][]byte{"counters.pb": counters, "plan.pb": pb} {
			if err := os.WriteFile(filepath.Join(out, name), b, 0o644); err != nil {
				return run.Summary{}, err
			}
		}
		return run.Summary{BundleDir: out}, nil
	}
	errs := make(chan error, 1)
	go func() {
		errs <- RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, "w1"), Dial: dial, Exec: exec})
	}()
	for a.Progress(time.Now()).Phase != PhaseRunning {
		if ctx.Err() != nil {
			t.Fatal("run never started")
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond)
	a.Stop()
	_ = lisA.Close()
	// Down past the hard end, the lease TTL and the exec's return.
	time.Sleep(9 * time.Second)
	b := newMgr()
	if err := b.Open(op, plan); err != nil {
		t.Fatalf("resume: %v", err)
	}
	lisB := serve(b)
	t.Cleanup(func() {
		b.Stop()
		_ = lisB.Close()
	})
	if err := <-errs; err != nil {
		t.Fatalf("worker: %v", err)
	}
	if n := cut.Load(); n != 0 {
		t.Fatal("the worker's exec was cancelled")
	}
	if p := b.Progress(time.Now()); p.Uploaded != 1 {
		t.Fatalf("progress %+v", p)
	}
}

// R3: a controller that resumes a run long after its deadline (back
// between the finish grace and the workers' upload window) still states a
// reconnect window of the lease TTL plus the reconnect grace, so its
// driver waits for the workers that are still retrying; never past the
// workers' own upload window.
func TestResumedRunStatesReconnectWindow(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	plan := lostPlan("constant:100/s,gracefulStop=0s", 100*time.Second)
	opts := resumableOpts(dir, clk, 2, func(o *Options) { o.LeaseTTL = 5 * time.Second })
	a, _ := startResumable(t, plan, opts)
	if p := a.m.Progress(clk.Now()); !p.ReconnectBy.IsZero() {
		t.Fatalf("a run that was not resumed states a reconnect window: %+v", p)
	}
	clk.Advance(100*time.Second + 5*time.Minute)
	b, err := openResumable(t, plan, opts)
	if err != nil {
		t.Fatal(err)
	}
	p := b.m.Progress(clk.Now())
	if want := clk.Now().Add(5*time.Second + reconnectGrace); !p.ReconnectBy.Equal(want) || !p.ReconnectBy.After(p.Deadline.Add(2*time.Minute)) {
		t.Fatalf("reconnect by %s, want %s (deadline %s)", p.ReconnectBy, want, p.Deadline)
	}
	clk.Advance(10 * time.Minute)
	c, err := openResumable(t, plan, opts)
	if err != nil {
		t.Fatal(err)
	}
	p = c.m.Progress(clk.Now())
	if limit := p.Deadline.Add(defaultAutonomousUploadWindow); !p.ReconnectBy.Equal(limit) {
		t.Fatalf("reconnect by %s, want the upload window's end %s", p.ReconnectBy, limit)
	}
}

// R5(a): a resumable run's Start that fails after start.json is terminal,
// and says so; a second Start is refused, never run without a record.
func TestResumableStartFailureAfterJournalIsTerminal(t *testing.T) {
	clk := newFakeClock()
	plan := lostPlan("constant:100/s", 100*time.Second)
	f, err := openResumable(t, plan, resumableOpts(t.TempDir(), clk, 1, nil))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.register("w0"); err != nil {
		t.Fatal(err)
	}
	f.m.mu.Lock()
	w := f.m.workers["w0"]
	f.m.mu.Unlock()
	for range inboxDepth {
		w.inbox.push(stopFrame("pad"))
	}
	err = f.m.Start(operator(), "demo")
	if !errors.Is(err, ErrStartJournaled) {
		t.Fatalf("start with a full inbox: %v", err)
	}
	if err := f.m.Start(operator(), "demo"); err == nil || !strings.Contains(err.Error(), "never started twice") {
		t.Fatalf("second start: %v", err)
	}
}

// R5(c): the evidence root is synced once a run directory is claimed in it.
func TestClaimEvidenceDirSyncsRoot(t *testing.T) {
	root := t.TempDir()
	var synced []string
	prev := syncEvidenceRoot
	syncEvidenceRoot = func(dir string) error {
		synced = append(synced, dir)
		return prev(dir)
	}
	t.Cleanup(func() { syncEvidenceRoot = prev })
	id, err := claimEvidenceDir(root, "run-1", nil)
	if err != nil || id != "run-1" {
		t.Fatalf("claim %q %v", id, err)
	}
	if len(synced) != 1 || synced[0] != root {
		t.Fatalf("synced %v, want [%s]", synced, root)
	}
}
