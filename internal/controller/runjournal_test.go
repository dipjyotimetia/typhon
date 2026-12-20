package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

const journalRun = "demo-run-1"

// resumableOpts are the options of a resumable legacy run of n workers
// on dir and clk; mod changes them.
func resumableOpts(dir string, clk *fakeClock, n int, mod func(*Options)) Options {
	o := Options{Secret: testSecret, Dir: dir, ExpectedWorkers: n, StartLead: -1, Now: clk.Now, Resume: true, EvidenceID: journalRun}
	if mod != nil {
		mod(&o)
	}
	return o
}

// openResumable opens a resumable legacy run (or resumes it).
func openResumable(t *testing.T, plan *planv1.Plan, opts Options) (*fleet, error) {
	t.Helper()
	m := New(opts)
	if err := m.Open(operator(), plan); err != nil {
		return nil, err
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	return &fleet{t: t, m: m, sum: sum}, nil
}

// startResumable opens a resumable run of n workers w0..w(n-1), registers
// them and starts it. It returns the fleet and each worker's fence.
func startResumable(t *testing.T, plan *planv1.Plan, opts Options) (*fleet, map[string]uint64) {
	t.Helper()
	f, err := openResumable(t, plan, opts)
	if err != nil {
		t.Fatal(err)
	}
	tokens := map[string]uint64{}
	for i := range opts.ExpectedWorkers {
		id := fmt.Sprintf("w%d", i)
		r, err := f.register(id)
		if err != nil {
			t.Fatal(err)
		}
		tokens[id] = r.GetFencingToken()
	}
	if err := f.m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	return f, tokens
}

var okBundle = fakeBundle{counters: map[string]uint64{"scheduled": 1000, "started": 1000, "ops.total": 1000}}

func readFleetJSON(t *testing.T, m *Manager) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(m.MergedDir(), "fleet.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func validityOf(rep *verdict.Report, sig string) (*evidencev1.ValidityRecord, bool) {
	for i := range rep.Validity {
		if v := &rep.Validity[i]; v.Signal == sig {
			return v, true
		}
	}
	return &evidencev1.ValidityRecord{}, false
}

// A resumable legacy run whose controller is replaced mid-run: the new
// controller rehydrates the roster at the journaled fences, keeps the
// upload committed before the outage, takes the other upload from the
// same worker under its old fence, and finishes with a valid verdict and
// the outage on record. A finished run is never resumed.
func TestResumableRunRestart(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	plan := lostPlan("constant:100/s", 100*time.Second)
	opts := resumableOpts(dir, clk, 2, nil)
	a, tokens := startResumable(t, plan, opts)
	if up := a.upload("w0", tokens["w0"], okBundle); !up.GetAccepted() {
		t.Fatalf("upload %+v", up)
	}
	runDir := filepath.Join(dir, journalRun)
	for _, name := range []string{"journal/open.json", "journal/start.json", "workers/w0/receipt.json"} {
		if _, err := os.Stat(filepath.Join(runDir, name)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	// No slot is granted after the start, before or after the restart.
	if _, err := a.register("w9"); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "run is started") {
		t.Fatalf("register after start: %v", err)
	}
	clk.Advance(10 * time.Second)
	b, err := openResumable(t, plan, opts)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	p := b.m.Progress(clk.Now())
	if p.Phase != PhaseRunning || p.Slots != 2 || p.Uploaded != 1 {
		t.Fatalf("resumed progress %+v", p)
	}
	if _, err := os.Stat(filepath.Join(runDir, "journal", "resume-001.json")); err != nil {
		t.Fatalf("outage not journaled: %v", err)
	}
	if _, err := b.register("w9"); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "run is started") {
		t.Fatalf("register after resume: %v", err)
	}
	if up := b.upload("w1", tokens["w1"], okBundle); !up.GetAccepted() {
		t.Fatalf("upload after resume %+v", up)
	}
	clk.Advance(100 * time.Second)
	if err := b.m.Tick(clk.Now()); err != nil {
		t.Fatal(err)
	}
	if err := b.m.Finish(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	rep, _ := b.m.Report()
	if rep.ExitCode != 0 {
		t.Fatalf("verdict exit %d: %+v", rep.ExitCode, rep.Validity)
	}
	if v, ok := validityOf(&rep, "controller_outage_seconds"); !ok || !v.Passed || v.Observed != 10 {
		t.Fatalf("controller_outage_seconds %+v %t", v, ok)
	}
	doc := readFleetJSON(t, b.m)
	if doc["resumable"] != true || doc["controller_outages"] == nil || doc["failovers"] != float64(0) {
		t.Fatalf("fleet.json resumable %v outages %v failovers %v", doc["resumable"], doc["controller_outages"], doc["failovers"])
	}
	if _, err := os.Stat(filepath.Join(runDir, "journal", "finished.json")); err != nil {
		t.Fatalf("finished not journaled: %v", err)
	}
	if _, err := openResumable(t, plan, opts); err == nil || !strings.Contains(err.Error(), "already finished") {
		t.Fatalf("resumed a finished run: %v", err)
	}
}

// A holder that never comes back after the restart is not failed over:
// its slot is lost, the rest keep running (no stop), and the verdict
// states the lost share. The holder was autonomous, so it may have sent
// its whole share: the run is invalid even within --max-lost-share
// (autonomous_slot_unaccounted).
func TestResumableRunMissingHolder(t *testing.T) {
	for _, tc := range []struct {
		tolerance float64
		invalid   bool
	}{{0, true}, {0.6, true}} {
		t.Run(fmt.Sprint(tc.tolerance), func(t *testing.T) {
			dir := t.TempDir()
			clk := newFakeClock()
			plan := lostPlan("constant:100/s", 100*time.Second)
			opts := resumableOpts(dir, clk, 2, func(o *Options) { o.MaxLostShare = tc.tolerance })
			_, tokens := startResumable(t, plan, opts)
			clk.Advance(5 * time.Second)
			b, err := openResumable(t, plan, opts)
			if err != nil {
				t.Fatal(err)
			}
			if up := b.upload("w0", tokens["w0"], okBundle); !up.GetAccepted() {
				t.Fatalf("upload %+v", up)
			}
			// w1 never reconnects: its rehydrated lease runs out.
			clk.Advance(time.Minute)
			if err := b.m.Tick(clk.Now()); err != nil {
				t.Fatal(err)
			}
			p := b.m.Progress(clk.Now())
			if p.Lost != 0 || p.Phase != PhaseRunning || p.Failovers != 0 {
				t.Fatalf("progress %+v", p)
			}
			// A newcomer cannot take the lost slot.
			if _, err := b.register("w9"); status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("register for a lost slot: %v", err)
			}
			if err := b.m.FinishPartial(operator(), "demo"); err != nil {
				t.Fatal(err)
			}
			rep, _ := b.m.Report()
			if rep.Invalid != tc.invalid {
				t.Fatalf("invalid=%t, want %t: %+v", rep.Invalid, tc.invalid, rep.Validity)
			}
			v, ok := validityOf(&rep, LostLoadShare)
			if !ok || v.Observed != 0.5 {
				t.Fatalf("lost_load_share %+v %t", v, ok)
			}
			if tc.tolerance == 0 != hasFailed(rep.Validity, "missing_worker_evidence") {
				t.Fatalf("missing_worker_evidence: %+v", rep.Validity)
			}
			if v, ok := validityOf(&rep, AutonomousSlotUnaccounted); !ok || v.Passed || v.Observed != 1 {
				t.Fatalf("%s %+v %t", AutonomousSlotUnaccounted, v, ok)
			}
			if doc := readFleetJSON(t, b.m); fmt.Sprint(doc["autonomous_unaccounted_slots"]) != "[1]" {
				t.Fatalf("fleet.json autonomous_unaccounted_slots %v", doc["autonomous_unaccounted_slots"])
			}
		})
	}
}

// A resumed controller refuses a run it cannot carry on faithfully:
// other options, plan, build or secret, a run that never started or was
// aborted, and a directory without a journal.
func TestResumableRunRefusals(t *testing.T) {
	plan := lostPlan("constant:100/s", 100*time.Second)
	started := func(t *testing.T) (string, *fakeClock) {
		dir := t.TempDir()
		clk := newFakeClock()
		startResumable(t, plan, resumableOpts(dir, clk, 2, nil))
		return dir, clk
	}
	for _, tc := range []struct {
		name string
		mod  func(*Options)
		plan *planv1.Plan
		want string
	}{
		{"secret", func(o *Options) { o.Secret = strings.Repeat("x", 32) }, nil, "auth secret"},
		{"plan", nil, lostPlan("constant:50/s", 100*time.Second), "plan differs"},
		{"workers", func(o *Options) { o.ExpectedWorkers = 3 }, nil, "--workers"},
		{"min-workers", func(o *Options) { o.MinWorkers = 1 }, nil, "--min-workers"},
		{"max-lost-share", func(o *Options) { o.MaxLostShare = 0.2 }, nil, "--max-lost-share"},
		{"max-arrivals", func(o *Options) { o.MaxArrivals = 10 }, nil, "--max-arrivals"},
		{"gates", func(o *Options) { o.Gates = map[string]verdict.Gate{} }, nil, "--gate"},
		{"allow-pause", func(o *Options) { o.AllowPausedLoad = true }, nil, "--allow-pause"},
		{"build", func(o *Options) { o.EngineVersion = "other" }, nil, "build"},
		// R5(b): a resuming binary that does not know its build is refused.
		{"unknown build", func(o *Options) { o.EngineVersion = "" }, nil, "build"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, clk := started(t)
			p := plan
			if tc.plan != nil {
				p = tc.plan
			}
			if tc.name == "build" || tc.name == "unknown build" {
				// Journaled by one build, resumed by another.
				dir = t.TempDir()
				startResumable(t, plan, resumableOpts(dir, clk, 2, func(o *Options) { o.EngineVersion = "v1" }))
			}
			_, err := openResumable(t, p, resumableOpts(dir, clk, 2, tc.mod))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("resume with other %s: %v", tc.name, err)
			}
		})
	}
	t.Run("never started", func(t *testing.T) {
		dir := t.TempDir()
		clk := newFakeClock()
		if _, err := openResumable(t, plan, resumableOpts(dir, clk, 2, nil)); err != nil {
			t.Fatal(err)
		}
		if _, err := openResumable(t, plan, resumableOpts(dir, clk, 2, nil)); err == nil || !strings.Contains(err.Error(), "never started") {
			t.Fatalf("resumed a run that never started: %v", err)
		}
	})
	t.Run("aborted", func(t *testing.T) {
		dir := t.TempDir()
		clk := newFakeClock()
		a, _ := startResumable(t, plan, resumableOpts(dir, clk, 2, nil))
		if err := a.m.Abort(operator(), "demo"); err != nil {
			t.Fatal(err)
		}
		if _, err := openResumable(t, plan, resumableOpts(dir, clk, 2, nil)); err == nil || !strings.Contains(err.Error(), "aborted") {
			t.Fatalf("resumed an aborted run: %v", err)
		}
	})
	t.Run("directory without journal", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, journalRun), 0o755); err != nil {
			t.Fatal(err)
		}
		if _, err := openResumable(t, plan, resumableOpts(dir, newFakeClock(), 2, nil)); err == nil || !strings.Contains(err.Error(), "already exists") {
			t.Fatalf("resumed a directory without a journal: %v", err)
		}
	})
	t.Run("no evidence id", func(t *testing.T) {
		_, err := openResumable(t, plan, resumableOpts(t.TempDir(), newFakeClock(), 2, func(o *Options) { o.EvidenceID = "" }))
		if err == nil || !strings.Contains(err.Error(), "--evidence-id") {
			t.Fatalf("resumable run without an evidence id: %v", err)
		}
	})
	t.Run("start needs every slot", func(t *testing.T) {
		f, err := openResumable(t, plan, resumableOpts(t.TempDir(), newFakeClock(), 2, nil))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.register("w0"); err != nil {
			t.Fatal(err)
		}
		if err := f.m.Start(operator(), "demo"); err == nil || !strings.Contains(err.Error(), "every slot") {
			t.Fatalf("started with an empty slot: %v", err)
		}
	})
}

// A stored bundle counts after a restart only when its receipt matches
// the roster's worker and fence and its bytes; otherwise the slot waits
// for an upload (and is missing if none comes), never an error.
func TestResumableRunIgnoresBundleWithoutReceipt(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	plan := lostPlan("constant:100/s", 100*time.Second)
	opts := resumableOpts(dir, clk, 2, nil)
	a, tokens := startResumable(t, plan, opts)
	for _, w := range []string{"w0", "w1"} {
		if up := a.upload(w, tokens[w], okBundle); !up.GetAccepted() {
			t.Fatalf("upload %+v", up)
		}
	}
	// w0's bundle changed after its receipt; w1's receipt is gone.
	f, err := os.OpenFile(filepath.Join(dir, journalRun, "workers", "w0", "bundle.bin"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte{0})
	_ = f.Close()
	if err := os.Remove(filepath.Join(dir, journalRun, "workers", "w1", "receipt.json")); err != nil {
		t.Fatal(err)
	}
	b, err := openResumable(t, plan, opts)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if p := b.m.Progress(clk.Now()); p.Uploaded != 0 || p.Registered != 2 {
		t.Fatalf("progress %+v", p)
	}
	if up := b.upload("w1", tokens["w1"], okBundle); !up.GetAccepted() {
		t.Fatalf("upload again %+v", up)
	}
	if p := b.m.Progress(clk.Now()); p.Uploaded != 1 {
		t.Fatalf("progress after upload %+v", p)
	}
}

// A paused run is still paused after a restart, and the pause still makes
// the verdict invalid (B5); resuming it is journaled too.
func TestResumableRunKeepsPause(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	plan := lostPlan("constant:100/s", 100*time.Second)
	opts := resumableOpts(dir, clk, 1, nil)
	a, tokens := startResumable(t, plan, opts)
	if err := a.m.Pause(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	b, err := openResumable(t, plan, opts)
	if err != nil {
		t.Fatal(err)
	}
	if ph := phaseOf(t, b.m, "demo"); ph != PhasePaused {
		t.Fatalf("phase after resume %s", ph)
	}
	if err := b.m.Resume(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	c, err := openResumable(t, plan, opts)
	if err != nil {
		t.Fatal(err)
	}
	if ph := phaseOf(t, c.m, "demo"); ph != PhaseRunning {
		t.Fatalf("phase after a journaled resume %s", ph)
	}
	if up := c.upload("w0", tokens["w0"], okBundle); !up.GetAccepted() {
		t.Fatalf("upload %+v", up)
	}
	clk.Advance(101 * time.Second)
	_ = c.m.Tick(clk.Now())
	if err := c.m.Finish(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	rep, _ := c.m.Report()
	if !hasFailed(rep.Validity, "paused_arrival_rate") {
		t.Fatalf("the pause before the restart was forgotten: %+v", rep.Validity)
	}
}

// An interrupted run stays interrupted (invalid) after a restart.
func TestResumableRunKeepsInterrupt(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	plan := lostPlan("constant:100/s", 100*time.Second)
	opts := resumableOpts(dir, clk, 1, nil)
	a, tokens := startResumable(t, plan, opts)
	if err := a.m.Interrupt(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	b, err := openResumable(t, plan, opts)
	if err != nil {
		t.Fatal(err)
	}
	if ph := phaseOf(t, b.m, "demo"); ph != PhaseFinalizing {
		t.Fatalf("phase after resume %s", ph)
	}
	if up := b.upload("w0", tokens["w0"], okBundle); !up.GetAccepted() {
		t.Fatalf("upload %+v", up)
	}
	if err := b.m.FinishPartial(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	rep, _ := b.m.Report()
	if !hasFailed(rep.Validity, "run_interrupted") {
		t.Fatalf("the interrupt before the restart was forgotten: %+v", rep.Validity)
	}
}

// A quorum start of a resumable run journals the started fleet; the
// resumed controller runs the started slot count with the re-sharded
// bindings, and the verdict records the quorum.
func TestResumableRunQuorum(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	plan := lostPlan("constant:100/s", 100*time.Second)
	opts := resumableOpts(dir, clk, 3, func(o *Options) { o.MinWorkers = 2 })
	f, err := openResumable(t, plan, opts)
	if err != nil {
		t.Fatal(err)
	}
	tokens := map[string]uint64{}
	for _, id := range []string{"w0", "w1"} {
		r, err := f.m.Register(incomingAuth(IssueToken(testSecret, RoleWorker, id)), &workerv0.RegisterRequest{
			RunId: "demo", WorkerInstanceId: id, PlanContentDigest: f.sum[:], AcceptsStartBinding: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		tokens[id] = r.GetFencingToken()
	}
	if err := f.m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	b, err := openResumable(t, plan, opts)
	if err != nil {
		t.Fatal(err)
	}
	p := b.m.Progress(clk.Now())
	if p.Slots != 2 || p.Planned != 3 {
		t.Fatalf("resumed quorum progress %+v", p)
	}
	for _, id := range []string{"w0", "w1"} {
		if up := b.upload(id, tokens[id], okBundle); !up.GetAccepted() {
			t.Fatalf("upload %+v", up)
		}
	}
	clk.Advance(101 * time.Second)
	_ = b.m.Tick(clk.Now())
	if err := b.m.Finish(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	rep, _ := b.m.Report()
	if v, ok := validityOf(&rep, "workers_started"); !ok || v.Observed != 2 {
		t.Fatalf("workers_started %+v %t: %+v", v, ok, rep.Validity)
	}
}

// A strict execution's run state survives a resume too (B5): a paused
// execution resumes paused, and an aborted one is not resumed.
func TestStrictResumeKeepsRunState(t *testing.T) {
	op := operator()
	plan := testPlan("demo", int64(time.Minute), 1)
	for _, tc := range []struct {
		state string
		want  string
	}{{`"paused":true,"was_paused":true`, ""}, {`"aborted":true`, "aborted"}} {
		dir := t.TempDir()
		const id = "xstate"
		if err := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, ExecutionID: id, Resume: true}).Open(op, plan); err != nil {
			t.Fatal(err)
		}
		execDir := filepath.Join(dir, id)
		intent := `{"schema":"` + intentSchema + `","execution_id":"` + id + `","written_unix_nano":1,"scheduled_start_unix_nano":` + fmt.Sprint(time.Now().UnixNano()) + `,"prepared_roster":[{"slot":0,"worker_id":"w","fence":1}]}`
		if err := os.WriteFile(filepath.Join(execDir, startIntentFile), []byte(intent), 0o644); err != nil {
			t.Fatal(err)
		}
		st := `{"schema":"` + runStateSchema + `",` + tc.state + `}`
		if err := os.WriteFile(filepath.Join(execDir, runStateFile), []byte(st), 0o644); err != nil {
			t.Fatal(err)
		}
		m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, ExecutionID: id, Resume: true})
		err := m.Open(op, plan)
		if tc.want != "" {
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("resume with %s: %v", tc.state, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if ph := phaseOf(t, m, id); ph != PhasePaused || !m.wasPaused {
			t.Fatalf("phase %s wasPaused %t", ph, m.wasPaused)
		}
	}
}

// B8: a strict execution resumed with another secret is refused, since
// no worker's token would pass; the admission records only a check value.
func TestStrictResumeRefusesOtherSecret(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, ExecutionID: "xsecret", Resume: true}).Open(op, plan); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "xsecret", admissionFile))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), testSecret) || !strings.Contains(string(raw), SecretCheck(testSecret)) {
		t.Fatalf("admission %s", raw)
	}
	intent := `{"schema":"` + intentSchema + `","execution_id":"xsecret","written_unix_nano":1,"scheduled_start_unix_nano":2,"prepared_roster":[{"slot":0,"worker_id":"w","fence":1}]}`
	if err := os.WriteFile(filepath.Join(dir, "xsecret", startIntentFile), []byte(intent), 0o644); err != nil {
		t.Fatal(err)
	}
	err = New(Options{Secret: strings.Repeat("o", 32), Dir: dir, ExpectedWorkers: 1, ExecutionID: "xsecret", Resume: true}).Open(op, plan)
	if err == nil || !strings.Contains(err.Error(), "auth secret") {
		t.Fatalf("resume with another secret: %v", err)
	}
}

// legacyBundleExec waits for the start, runs to the hard end (it stands
// for load), notes whether its load was cut, and writes a bundle.
func legacyBundleExec(t *testing.T, cut *atomic.Int32) ExecFunc {
	return func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		window, err := cfg.AwaitStart(ctx)
		if err != nil {
			return run.Summary{}, err
		}
		select {
		case <-time.After(time.Until(time.Unix(0, window.HardEndUnixNano))):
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
}

// End to end: a resumable legacy run's controller is killed mid-run and a
// new one started on the same evidence id. The workers keep their load
// through the outage (autonomous until the hard end), reconnect, upload
// to the new controller, and the run finishes valid with the outage on
// record.
func TestResumableRunControllerRestart(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	plan := testPlan("demo", int64(5*time.Second), 1, 1)
	newMgr := func() *Manager {
		return New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 2, Resume: true, EvidenceID: journalRun})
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
			if a.Progress(time.Now()).Registered == 2 {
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
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, w := range []string{"w1", "w2"} {
		wg.Go(func() {
			errs <- RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, w), Dial: dial, Exec: legacyBundleExec(t, &cut)})
		})
	}
	for a.Progress(time.Now()).Phase != PhaseRunning {
		if ctx.Err() != nil {
			t.Fatal("run never started")
		}
		time.Sleep(10 * time.Millisecond)
	}
	for range 3 {
		_ = a.Tick(time.Now())
		time.Sleep(500 * time.Millisecond)
	}
	a.Stop()
	_ = lisA.Close()
	// The outage outlasts the workers' lease TTL (5s).
	time.Sleep(6 * time.Second)
	b := newMgr()
	if err := b.Open(op, plan); err != nil {
		t.Fatalf("resume: %v", err)
	}
	lisB := serve(b)
	t.Cleanup(func() {
		b.Stop()
		_ = lisB.Close()
	})
	tickCtx, stopTick := context.WithCancel(ctx)
	defer stopTick()
	go func() {
		for tickCtx.Err() == nil {
			_ = b.Tick(time.Now())
			time.Sleep(100 * time.Millisecond)
		}
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("worker: %v", err)
		}
	}
	if n := cut.Load(); n != 0 {
		t.Fatalf("%d workers' load was cut by the outage", n)
	}
	if err := b.Finish(op, "demo"); err != nil {
		t.Fatal(err)
	}
	rep, _ := b.Report()
	if rep.ExitCode != 0 || !hasPassed(rep.Validity, "controller_outage_seconds") {
		t.Fatalf("verdict exit %d validity %+v", rep.ExitCode, rep.Validity)
	}
}
