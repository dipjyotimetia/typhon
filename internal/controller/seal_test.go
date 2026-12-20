package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// sealRun is an in-memory strict quorum: N slots, quorum K.
type sealRun struct {
	t     *testing.T
	m     *Manager
	dir   string
	id    string
	plan  *planv1.Plan
	sum   []byte
	fence map[string]uint64
}

func newSealRun(t *testing.T, dir, id string, workers, minWorkers int, mod ...func(*Options)) *sealRun {
	t.Helper()
	plan := vuPlan("constant:30/s", "vus:12")
	opts := Options{Secret: testSecret, Dir: dir, ExpectedWorkers: workers, MinWorkers: minWorkers, ExecutionID: id, Image: "img@sha256:" + strings.Repeat("a", 64)}
	for _, f := range mod {
		f(&opts)
	}
	m := New(opts)
	if err := m.Open(operator(), plan); err != nil {
		t.Fatalf("open strict quorum %s: %v", id, err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	return &sealRun{t: t, m: m, dir: dir, id: id, plan: plan, sum: sum[:], fence: map[string]uint64{}}
}

func (r *sealRun) registerReq(sub string) (*workerv0.RegisterResponse, error) {
	return r.m.Register(incomingAuth(IssueToken(testSecret, RoleWorker, sub)), &workerv0.RegisterRequest{
		RunId: r.id, WorkerInstanceId: sub, PlanContentDigest: r.sum, AcceptsStartBinding: true, AcceptsSealedPrepare: true,
	})
}

func (r *sealRun) register(sub string) *workerv0.RegisterResponse {
	r.t.Helper()
	res, err := r.registerReq(sub)
	if err != nil {
		r.t.Fatalf("register %s: %v", sub, err)
	}
	if !res.GetPrepareOnSeal() || !res.GetPrepareBeforeStart() {
		r.t.Fatalf("register %s: prepare_on_seal %t prepare_before_start %t", sub, res.GetPrepareOnSeal(), res.GetPrepareBeforeStart())
	}
	r.fence[sub] = res.GetFencingToken()
	return res
}

// ack stands for a heartbeat that acknowledges preparation for fence.
func (r *sealRun) ack(sub string, fence uint64) {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	w := r.m.workers[sub]
	r.m.notePreparedLocked(w, w.sessGen, w.token, &workerv0.WorkerHeartbeat{ClockMeasured: true, PreparedFencingToken: fence})
}

// sealed takes each roster worker's sealed fence from its queued prepare
// frame, which must match the seal record.
func (r *sealRun) sealed() *fleetSeal {
	r.t.Helper()
	var rec fleetSeal
	raw, err := os.ReadFile(filepath.Join(r.dir, r.id, fleetSealFile))
	if err != nil {
		r.t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		r.t.Fatal(err)
	}
	for _, s := range rec.Roster {
		r.m.mu.Lock()
		w := r.m.workers[s.WorkerID]
		r.m.mu.Unlock()
		var prep *workerv0.PrepareScenario
		for {
			f, ok := w.inbox.pop()
			if !ok {
				break
			}
			if p := f.GetScenarioCommand().GetPrepare(); p != nil {
				prep = p
			}
		}
		if prep == nil || prep.GetFencingToken() != s.Fence || prep.GetBinding().GetShardCount() == 0 {
			r.t.Fatalf("worker %s: prepare frame %v, seal %+v", s.WorkerID, prep, s)
		}
		r.fence[s.WorkerID] = s.Fence
	}
	return &rec
}

func (r *sealRun) upload(sub string) (*workerv0.UploadEvidenceResponse, error) {
	body := strictBundle(r.t, r.plan, r.id, map[string]uint64{"ops.completed": 5, "scheduled": 5, "started": 5})
	return r.m.UploadEvidence(incomingAuth(IssueToken(testSecret, RoleWorker, sub)), &workerv0.UploadEvidenceRequest{
		RunId: r.id, WorkerId: sub, FencingToken: r.fence[sub],
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: body},
	})
}

// Seal re-shards the plan over the registered workers, gives each a fence
// above every earlier one, closes Register, and only a sealed fence counts
// as prepared; Start needs the seal and the sealed roster.
func TestSealReshardsAndBumpsFences(t *testing.T) {
	r := newSealRun(t, t.TempDir(), "xseal", 3, 2)
	m := r.m
	// Nobody prepares before the seal: an early ack is ignored.
	r.register("a")
	r.register("b")
	r.ack("a", r.fence["a"])
	if p := m.Progress(time.Now()); !p.NeedsSeal || p.Prepared != 0 || p.Registered != 2 || p.Slots != 3 {
		t.Fatalf("before the seal: %+v", p)
	}
	if err := m.Start(operator(), r.id); err == nil || !strings.Contains(err.Error(), "seal") {
		t.Fatalf("start before the seal: %v", err)
	}
	if _, err := os.Stat(filepath.Join(r.dir, r.id, startIntentFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a refused start wrote an intent: %v", err)
	}
	pre := max(r.fence["a"], r.fence["b"])
	if err := m.Seal(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	rec := r.sealed()
	if rec.Schema != fleetSealSchema || rec.PlannedSlots != 3 || rec.MinWorkers != 2 || rec.SealedSlots != 2 || len(rec.Roster) != 2 {
		t.Fatalf("seal record %+v", rec)
	}
	for _, s := range rec.Roster {
		if s.Fence <= pre {
			t.Fatalf("sealed fence %d is not above the pre-seal fences (%d)", s.Fence, pre)
		}
	}
	if err := m.Seal(operator(), r.id); err == nil {
		t.Fatal("sealed twice")
	}
	if p := m.Progress(time.Now()); !p.Sealed || p.NeedsSeal || p.Slots != 2 || p.Planned != 3 || p.Prepared != 0 {
		t.Fatalf("after the seal: %+v", p)
	}
	// Register is closed: a spare keeps waiting (ResourceExhausted).
	if _, err := r.registerReq("late"); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("register after the seal: %v", err)
	}
	// The pre-seal fence never counts as prepared; the sealed one does.
	r.ack("a", pre)
	if p := m.Progress(time.Now()); p.Prepared != 0 {
		t.Fatalf("stale prepared ack counted: %+v", p)
	}
	// Each ack repeats the prepare command for the sealed roster.
	m.mu.Lock()
	ack := &workerv0.HeartbeatAck{}
	m.desiredStateLocked(m.workers["a"], ack)
	m.mu.Unlock()
	if ack.GetPrepare().GetFencingToken() != r.fence["a"] || ack.GetPrepare().GetBinding().GetShardCount() != 2 {
		t.Fatalf("ack prepare %v", ack.GetPrepare())
	}
	r.ack("a", r.fence["a"])
	if err := m.Start(operator(), r.id); err == nil {
		t.Fatal("started with one of two sealed workers prepared")
	}
	r.ack("b", r.fence["b"])
	if err := m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	// After the start a spare is told the run is started and exits.
	if _, err := r.registerReq("late"); status.Code(err) != codes.FailedPrecondition || !strings.HasPrefix(status.Convert(err).Message(), "run is started") {
		t.Fatalf("register after the start: %v", err)
	}
	for _, sub := range []string{"a", "b"} {
		if up, err := r.upload(sub); err != nil || !up.GetAccepted() {
			t.Fatalf("upload %s: %+v %v", sub, up, err)
		}
	}
	if err := m.Finish(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	rep, _ := m.Report()
	if !hasPassed(rep.Validity, "workers_started") {
		t.Fatalf("validity %+v: want workers_started", rep.Validity)
	}
	res, err := VerifyExecution(filepath.Join(r.dir, r.id))
	if err != nil || !res.Committed || res.ExitCode != rep.ExitCode {
		t.Fatalf("collect: %+v %v (verdict %d)", res, err, rep.ExitCode)
	}
	var man finalManifest
	raw, _ := os.ReadFile(filepath.Join(r.dir, r.id, finalManifestFile))
	if err := json.Unmarshal(raw, &man); err != nil || man.Slots != 2 || man.PlannedSlots != 3 {
		t.Fatalf("final.json slots %d planned %d %v", man.Slots, man.PlannedSlots, err)
	}
	checkSealRecords(t, filepath.Join(r.dir, r.id))
}

// checkSealRecords tampers with a committed K<N strict quorum's records,
// on copies, and requires collect to refuse each; and it shows that a
// collect that does not know the seal (it compares final.json slots with
// the admission's) fails closed.
func checkSealRecords(t *testing.T, execDir string) {
	t.Helper()
	cases := map[string]func(dir string){
		"seal missing": func(dir string) { _ = os.Remove(filepath.Join(dir, fleetSealFile)) },
		"seal roster differs": func(dir string) {
			editJSON(t, filepath.Join(dir, fleetSealFile), func(v map[string]any) {
				v["roster"].([]any)[0].(map[string]any)["fence"] = 1
			})
		},
		"seal count differs": func(dir string) {
			editJSON(t, filepath.Join(dir, fleetSealFile), func(v map[string]any) { v["sealed_slots"] = 3 })
		},
		"admission without quorum": func(dir string) {
			editJSON(t, filepath.Join(dir, admissionFile), func(v map[string]any) { delete(v, "min_workers") })
		},
		"planned slots dropped": func(dir string) {
			editJSON(t, filepath.Join(dir, finalManifestFile), func(v map[string]any) { delete(v, "planned_slots") })
		},
	}
	for name, tamper := range cases {
		t.Run(name, func(t *testing.T) {
			dir := copyTree(t, execDir)
			tamper(dir)
			if res, err := VerifyExecution(dir); err != nil || res.ExitCode != 2 || res.Committed {
				t.Fatalf("tampered evidence: %+v %v", res, err)
			}
		})
	}
	// An older collect: it knows neither the seal nor planned_slots and
	// compares final.json's slots with the admission's.
	root, err := os.OpenRoot(execDir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	var adm admissionRecord
	var intent startIntent
	var man finalManifest
	for name, v := range map[string]any{admissionFile: &adm, startIntentFile: &intent, finalManifestFile: &man} {
		if _, err := readRecord(root, name, v); err != nil {
			t.Fatal(err)
		}
	}
	man.PlannedSlots = 0
	if err := checkFinal(root, &adm, &intent, &man, adm.Slots); err == nil || !strings.Contains(err.Error(), "slot coverage") {
		t.Fatalf("an older collect would accept a K<N quorum: %v", err)
	}
}

func editJSON(t *testing.T, path string, edit func(map[string]any)) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var v map[string]any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	edit(v)
	if raw, err = json.Marshal(v); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

func copyTree(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	err := filepath.WalkDir(src, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		if d.IsDir() {
			return os.MkdirAll(filepath.Join(dst, rel), 0o755)
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dst, rel), raw, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
	return dst
}

// Every planned worker came: the seal holds all of them, the run is not a
// quorum start (no workers_started record), and collect accepts it.
func TestSealWithEveryWorkerIsNoQuorum(t *testing.T) {
	r := newSealRun(t, t.TempDir(), "xsealall", 2, 1)
	r.register("a")
	r.register("b")
	if err := r.m.Seal(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	r.sealed()
	r.ack("a", r.fence["a"])
	r.ack("b", r.fence["b"])
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	for _, sub := range []string{"a", "b"} {
		if up, err := r.upload(sub); err != nil || !up.GetAccepted() {
			t.Fatalf("upload %s: %+v %v", sub, up, err)
		}
	}
	if err := r.m.Finish(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	rep, _ := r.m.Report()
	if hasSignal(rep.Validity, "workers_started") {
		t.Fatalf("a full seal recorded a quorum start: %+v", rep.Validity)
	}
	if res, err := VerifyExecution(filepath.Join(r.dir, r.id)); err != nil || !res.Committed {
		t.Fatalf("collect: %+v %v", res, err)
	}
}

// Seal refuses a fleet under the quorum and writes nothing; a seal that
// cannot be published leaves nothing visible and tells no worker anything.
func TestSealRefusalsLeaveNothingVisible(t *testing.T) {
	r := newSealRun(t, t.TempDir(), "xsealno", 3, 2)
	r.register("a")
	if err := r.m.Seal(operator(), r.id); err == nil {
		t.Fatal("sealed one worker under a quorum of two")
	}
	r.register("b")
	link := linkFile
	t.Cleanup(func() { linkFile = link })
	linkFile = func(old, new string) error {
		if filepath.Base(new) == fleetSealFile {
			return errors.New("disk full")
		}
		return link(old, new)
	}
	if err := r.m.Seal(operator(), r.id); err == nil {
		t.Fatal("seal succeeded without its record")
	}
	linkFile = link
	if _, err := os.Stat(filepath.Join(r.dir, r.id, fleetSealFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed seal left a record: %v", err)
	}
	r.m.mu.Lock()
	for _, sub := range []string{"a", "b"} {
		w := r.m.workers[sub]
		if w.token != r.fence[sub] || w.inbox.len() != 0 {
			r.m.mu.Unlock()
			t.Fatalf("failed seal changed worker %s: fence %d (was %d), %d frames", sub, w.token, r.fence[sub], w.inbox.len())
		}
	}
	r.m.mu.Unlock()
	if p := r.m.Progress(time.Now()); !p.NeedsSeal || p.Sealed {
		t.Fatalf("progress after a failed seal: %+v", p)
	}
	// Register is open again and the seal can be retried.
	r.register("c")
	if err := r.m.Seal(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	if rec := r.sealed(); rec.SealedSlots != 3 {
		t.Fatalf("seal %+v", rec)
	}
	// Collect: sealed but never started is a setup failure.
	if res, err := VerifyExecution(filepath.Join(r.dir, r.id)); err != nil || res.ExitCode != 3 {
		t.Fatalf("collect of a sealed, unstarted execution: %+v %v", res, err)
	}
}

// A sealed worker lost before the start: Start is refused (the prepared
// roster is not the sealed one) and nothing is started.
func TestSealedWorkerLostRefusesStart(t *testing.T) {
	r := newSealRun(t, t.TempDir(), "xseallost", 3, 2)
	r.register("a")
	r.register("b")
	r.register("c")
	if err := r.m.Seal(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	r.sealed()
	r.ack("a", r.fence["a"])
	r.ack("b", r.fence["b"])
	lapse(r.m, "c")
	if err := r.m.Start(operator(), r.id); err == nil {
		t.Fatal("started without a sealed worker")
	}
	if _, err := os.Stat(filepath.Join(r.dir, r.id, startIntentFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused start wrote an intent: %v", err)
	}
	if err := r.m.Abort(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	if res, err := VerifyExecution(filepath.Join(r.dir, r.id)); err != nil || res.ExitCode != 3 {
		t.Fatalf("collect: %+v %v", res, err)
	}
}

// A sealed holder lost while the seal is being written: the seal stands,
// no worker is told to prepare, and the run cannot start.
func TestSealLosesAWorkerWhileWriting(t *testing.T) {
	r := newSealRun(t, t.TempDir(), "xsealrace", 3, 2)
	r.register("a")
	r.register("b")
	link := linkFile
	t.Cleanup(func() { linkFile = link })
	linkFile = func(old, new string) error {
		if filepath.Base(new) == fleetSealFile {
			lapse(r.m, "b")
		}
		return link(old, new)
	}
	if err := r.m.Seal(operator(), r.id); err == nil || !strings.Contains(err.Error(), "lost while the seal was written") {
		t.Fatalf("seal with a lost worker: %v", err)
	}
	r.m.mu.Lock()
	n := r.m.workers["a"].inbox.len()
	r.m.mu.Unlock()
	if n != 0 {
		t.Fatalf("a worker was told to prepare after a broken seal: %d frames", n)
	}
	if _, err := r.registerReq("d"); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("register after a broken seal: %v", err)
	}
	if err := r.m.Start(operator(), r.id); err == nil {
		t.Fatal("started after a broken seal")
	}
}

// A strict quorum resumes after a controller restart with its sealed
// fleet; resume refuses another --min-workers and a missing seal.
func TestSealedExecutionResumes(t *testing.T) {
	dir := t.TempDir()
	resume := func(o *Options) { o.Resume = true }
	r := newSealRun(t, dir, "xsealresume", 3, 2, resume)
	r.register("a")
	r.register("b")
	if err := r.m.Seal(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	r.sealed()
	r.ack("a", r.fence["a"])
	r.ack("b", r.fence["b"])
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	r.m.Stop()
	reopen := func(minWorkers int) (*Manager, error) {
		m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 3, MinWorkers: minWorkers, ExecutionID: r.id, Image: "img@sha256:" + strings.Repeat("a", 64), Resume: true})
		return m, m.Open(operator(), r.plan)
	}
	if _, err := reopen(0); err == nil || !strings.Contains(err.Error(), "--min-workers") {
		t.Fatalf("resume without --min-workers: %v", err)
	}
	m, err := reopen(2)
	if err != nil {
		t.Fatal(err)
	}
	if p := m.Progress(time.Now()); p.Phase != PhaseRunning || p.Slots != 2 || !p.Sealed || p.Planned != 3 {
		t.Fatalf("resumed: %+v", p)
	}
	r.m = m
	for _, sub := range []string{"a", "b"} {
		if up, err := r.upload(sub); err != nil || !up.GetAccepted() {
			t.Fatalf("upload %s to the resumed controller: %+v %v", sub, up, err)
		}
	}
	if err := m.Finish(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	if res, err := VerifyExecution(filepath.Join(dir, r.id)); err != nil || !res.Committed {
		t.Fatalf("collect: %+v %v", res, err)
	}

	// A quorum execution that started without a seal on disk is refused.
	dir2 := t.TempDir()
	r2 := newSealRun(t, dir2, "xsealgone", 3, 2, resume)
	r2.register("a")
	r2.register("b")
	if err := r2.m.Seal(operator(), r2.id); err != nil {
		t.Fatal(err)
	}
	r2.sealed()
	r2.ack("a", r2.fence["a"])
	r2.ack("b", r2.fence["b"])
	if err := r2.m.Start(operator(), r2.id); err != nil {
		t.Fatal(err)
	}
	r2.m.Stop()
	if err := os.Remove(filepath.Join(dir2, r2.id, fleetSealFile)); err != nil {
		t.Fatal(err)
	}
	m2 := New(Options{Secret: testSecret, Dir: dir2, ExpectedWorkers: 3, MinWorkers: 2, ExecutionID: r2.id, Image: "img@sha256:" + strings.Repeat("a", 64), Resume: true})
	if err := m2.Open(operator(), r2.plan); err == nil || !strings.Contains(err.Error(), "fleet seal") {
		t.Fatalf("resume without a seal: %v", err)
	}
}

// End to end over the worker protocol: three slots, quorum two, two
// workers come. The controller seals, the workers' sessions keep renewing
// across the fence change, each prepares once for half of the plan, the
// run starts, and the committed execution collects.
func TestStrictQuorumEndToEnd(t *testing.T) {
	op := operator()
	const id = "xsealwire"
	dir := t.TempDir()
	plan := vuPlan("constant:10/s", "vus:8")
	plan.Header.HardEndOffsetNano = int64(1500 * time.Millisecond)
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 3, MinWorkers: 2, ExecutionID: id})
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	t.Cleanup(func() {
		m.Stop()
		_ = lis.Close()
	})
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var mu sync.Mutex
	saw := map[string]run.Config{}
	var prepares sync.Map
	errs := make(chan error, 3)
	var wg sync.WaitGroup
	for _, sub := range []string{"a", "b"} {
		wg.Go(func() {
			inner := strictBundleExec(t, new(atomic.Int32))
			exec := func(ctx context.Context, cfg run.Config) (run.Summary, error) {
				n, _ := prepares.LoadOrStore(sub, new(int))
				*n.(*int)++
				mu.Lock()
				saw[sub] = cfg
				mu.Unlock()
				return inner(ctx, cfg)
			}
			errs <- RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, sub), Dial: dial, ExecutionID: id, Exec: exec})
		})
	}
	for m.Progress(time.Now()).Registered < 2 {
		if ctx.Err() != nil {
			t.Fatal("workers never registered")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Let a few heartbeats pass under the register fences first.
	time.Sleep(1500 * time.Millisecond)
	if p := m.Progress(time.Now()); p.Prepared != 0 {
		t.Fatalf("workers prepared before the seal: %+v", p)
	}
	if err := m.Seal(op, id); err != nil {
		t.Fatal(err)
	}
	waitForPrepared(t, ctx, m, 2)
	// The sealed leases keep renewing: wait past a lease TTL.
	time.Sleep(m.leaseTTL + time.Second)
	if p := m.Progress(time.Now()); p.Registered != 2 || p.Prepared != 2 {
		t.Fatalf("sealed sessions stopped renewing: %+v", p)
	}
	// A spare that comes now waits, and exits 0 once the run starts.
	spare := make(chan error, 1)
	go func() {
		spare <- RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, "spare"), Dial: dial, ExecutionID: id, Spare: true,
			Exec: func(context.Context, run.Config) (run.Summary, error) { return run.Summary{}, errors.New("spare ran") }})
	}()
	time.Sleep(300 * time.Millisecond)
	if err := m.Start(op, id); err != nil {
		t.Fatal(err)
	}
	if err := <-spare; !errors.Is(err, ErrSpareUnused) {
		t.Fatalf("spare: %v, want ErrSpareUnused", err)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for sub, cfg := range saw {
		if cfg.ShardCount != 2 || cfg.VUShardCount != 2 || cfg.DataShardCount != 2 {
			t.Fatalf("%s prepared shard %d/%d vu %d/%d data %d/%d, want counts of 2", sub, cfg.ShardID, cfg.ShardCount, cfg.VUShardID, cfg.VUShardCount, cfg.DataShardID, cfg.DataShardCount)
		}
	}
	prepares.Range(func(k, v any) bool {
		if *v.(*int) != 1 {
			t.Fatalf("%s prepared %d times", k, *v.(*int))
		}
		return true
	})
	if err := m.Finish(op, id); err != nil {
		t.Fatal(err)
	}
	if res, err := VerifyExecution(filepath.Join(dir, id)); err != nil || !res.Committed {
		t.Fatalf("collect: %+v %v", res, err)
	}
}

// A strict spare takes a slot only before the start: a fenced holder's
// slot is handed on (no failover, nothing was sent), and after the start
// Register answers "run is started", which a spare takes as the end.
func TestStrictSpareTakesPreStartSlot(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xsparepre", 1)
	r.register("a")
	lapse(r.m, "a")
	r.register("spare")
	if slot := r.slotOf("spare"); slot != 0 {
		t.Fatalf("spare slot %d", slot)
	}
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	if p := r.m.Progress(time.Now()); p.Failovers != 0 {
		t.Fatalf("pre-start takeover counted as a failover: %+v", p)
	}
	_, err := r.m.Register(incomingAuth(IssueToken(testSecret, RoleWorker, "late")), &workerv0.RegisterRequest{
		RunId: r.id, WorkerInstanceId: "late", PlanContentDigest: r.sum,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("register after a strict start: %v", err)
	}
	if !runEnded(connect.NewError(connect.CodeFailedPrecondition, status.Convert(err).Message())) {
		t.Fatalf("a spare would keep waiting on %q", status.Convert(err).Message())
	}
}
