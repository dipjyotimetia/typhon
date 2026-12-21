package controller

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"github.com/dipjyotimetia/typhon/internal/pbtime"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type fakeBundle struct {
	counters map[string]uint64
	latency  map[string]int64 // series -> value recorded 100 times
	journeys *evidencev1.JourneyOutcomes
	validity string // raw validity.json
}

func (b fakeBundle) zip(t *testing.T) []byte {
	t.Helper()
	files := map[string][]byte{"plan.pb": []byte("same-plan")}
	c, err := proto.Marshal(&evidencev1.Counters{Values: b.counters})
	if err != nil {
		t.Fatal(err)
	}
	files["counters.pb"] = c
	for series, v := range b.latency {
		h := iev.NewLatencyHistogram()
		for range 100 {
			if err := h.RecordValue(v); err != nil {
				t.Fatal(err)
			}
		}
		msg, err := iev.ToProto(series, h)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := proto.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		files["histograms/"+series+".pb"] = raw
	}
	if b.journeys != nil {
		raw, err := proto.Marshal(b.journeys)
		if err != nil {
			t.Fatal(err)
		}
		files["journeys.pb"] = raw
	}
	if b.validity != "" {
		files["validity.json"] = []byte(b.validity)
	}
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, body := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(body); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

type fleet struct {
	t   *testing.T
	m   *Manager
	sum [32]byte
}

func newFleet(t *testing.T, plan *planv1.Plan, workers int) *fleet {
	t.Helper()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: workers, StartLead: -1})
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	return &fleet{t: t, m: m, sum: sum}
}

func (f *fleet) register(sub string) (*workerv1.RegisterWorkerResponse, error) {
	return f.m.RegisterWorker(incomingAuth(IssueToken(testSecret, RoleWorker, sub)), &workerv1.RegisterWorkerRequest{
		RunId: "demo", WorkerInstanceId: sub, PlanContentDigest: f.sum[:],
	})
}

func (f *fleet) upload(sub string, token uint64, b fakeBundle) *workerv1.EvidenceReceipt {
	f.t.Helper()
	up, err := uploadBundle(incomingAuth(IssueToken(testSecret, RoleWorker, sub)), f.m, &testUpload{
		RunId: "demo", WorkerId: sub, FencingToken: token,
		Bundle: b.zip(f.t),
	})
	if err != nil {
		f.t.Fatal(err)
	}
	return up
}

// lapseAll makes every active lease run out an hour ago, well past the
// fence margin, as if its worker died long before now on the manager's
// real clock, and lets the manager notice. Expiring the leases at a future
// instant instead would leave them unfenced for a RegisterWorker that reads the
// real clock.
func lapseAll(m *Manager) {
	past := time.Now().Add(-time.Hour)
	m.mu.Lock()
	for _, l := range m.leases {
		if l.state == leaseActive {
			l.expiry = past
		}
	}
	m.mu.Unlock()
	m.ExpireDue(time.Now())
}

func TestDeadWorkerSlotIsReassigned(t *testing.T) {
	f := newFleet(t, testPlan("demo", int64(time.Minute), 1, 1), 2)
	a, err := f.register("a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := f.register("b")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	// While a is alive there is no free slot.
	if _, err := f.register("c"); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("c before a died: %v", err)
	}
	// b finishes and uploads; a goes silent and its lease lapses.
	if up := f.upload("b", b.GetFencingToken(), fakeBundle{counters: map[string]uint64{"scheduled": 5}}); !up.GetAccepted() {
		t.Fatalf("b upload %+v", up)
	}
	lapseAll(f.m)
	if p := f.m.Progress(time.Now()); p.Registered != 1 || p.Uploaded != 1 {
		t.Fatalf("progress %+v", p)
	}
	// b uploaded, so its slot is never handed out; a's is.
	c, err := f.register("c")
	if err != nil {
		t.Fatalf("replacement: %v", err)
	}
	if !slices.Equal(c.GetBinding().GetScenarioIndexes(), a.GetBinding().GetScenarioIndexes()) || c.GetBinding().GetShardIndex() != a.GetBinding().GetShardIndex() {
		t.Fatalf("replacement got %+v, want a's %+v", c.GetBinding(), a.GetBinding())
	}
	if c.GetFencingToken() <= a.GetFencingToken() {
		t.Fatalf("fencing token did not advance: %d <= %d", c.GetFencingToken(), a.GetFencingToken())
	}
	// The replacement is told to start, with the run's original start and hard end.
	if fr, ok := f.m.workers["c"].inbox.pop(); ok {
		st := fr.GetScenarioCommand().GetStart()
		if st == nil || pbtime.UnixNano(st.GetHardEndTime()) != f.m.startAt.Add(time.Minute).UnixNano() {
			t.Fatalf("start frame %+v", fr)
		}
	} else {
		t.Fatal("replacement got no start")
	}
	// a comes back: its upload is fenced off and it cannot take a slot back.
	if up := f.upload("a", a.GetFencingToken(), fakeBundle{}); up.GetAccepted() {
		t.Fatal("evicted worker's upload accepted")
	}
	if _, err := f.register("a"); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("evicted re-register: %v", err)
	}
	if up := f.upload("c", c.GetFencingToken(), fakeBundle{counters: map[string]uint64{"scheduled": 3}}); !up.GetAccepted() {
		t.Fatalf("c upload %+v", up)
	}
	if err := f.m.Finish(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	rep, ok := f.m.Report()
	if !ok || !rep.Invalid || rep.ExitCode != 2 || !hasFailed(rep.Validity, "worker_failover") {
		t.Fatalf("failover must invalidate the run: %+v", rep)
	}
	if f.m.MergedCounters()["scheduled"] != 8 {
		t.Fatalf("merged %v", f.m.MergedCounters())
	}
}

func TestFinishPartial(t *testing.T) {
	f := newFleet(t, testPlan("demo", int64(time.Minute), 1, 1), 2)
	a, _ := f.register("a")
	if _, err := f.register("b"); err != nil {
		t.Fatal(err)
	}
	if err := f.m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	f.upload("a", a.GetFencingToken(), fakeBundle{counters: map[string]uint64{"scheduled": 1}})
	if err := f.m.Finish(operator(), "demo"); err == nil {
		t.Fatal("finish with a missing upload must fail")
	}
	if err := f.m.FinishPartial(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	if ph := phaseOf(t, f.m, "demo"); ph != PhaseCompleted {
		t.Fatalf("phase %s", ph)
	}
	rep, _ := f.m.Report()
	if rep.ExitCode != 2 || !hasFailed(rep.Validity, "missing_worker_evidence") {
		t.Fatalf("partial verdict %+v", rep)
	}
	raw, err := os.ReadFile(filepath.Join(f.m.MergedDir(), "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Schema   string `json:"schema_version"`
		ExitCode int    `json:"exit_code"`
		Verdict  string `json:"verdict"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil || doc.Schema != "summary/v1" || doc.ExitCode != 2 || doc.Verdict != "INVALID" {
		t.Fatalf("summary.json %s %v", raw, err)
	}
}

func thresholdPlan(limit float64) *planv1.Plan {
	p := testPlan("demo", int64(time.Minute), 1, 1)
	p.Metrics = []*planv1.MetricDef{{Scenario: "s", Step: "get", Measure: planv1.Measure_MEASURE_ARRIVAL_LATENCY}}
	p.Thresholds = []*planv1.Threshold{{MetricIndex: 0, Statistic: planv1.Statistic_STATISTIC_P99, Comparison: planv1.Comparison_COMPARISON_LTE, Limit: limit}}
	return p
}

func finishTwo(t *testing.T, plan *planv1.Plan, a, b fakeBundle) (*Manager, func() (int, bool)) {
	t.Helper()
	f := newFleet(t, plan, 2)
	ra, _ := f.register("a")
	rb, _ := f.register("b")
	if err := f.m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	f.upload("a", ra.GetFencingToken(), a)
	f.upload("b", rb.GetFencingToken(), b)
	if err := f.m.Finish(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	return f.m, func() (int, bool) {
		rep, ok := f.m.Report()
		return rep.ExitCode, ok
	}
}

func TestFleetVerdict(t *testing.T) {
	fast := fakeBundle{counters: map[string]uint64{"scheduled": 100}, latency: map[string]int64{"s.get.latency_nano": int64(time.Millisecond)}}
	slow := fakeBundle{counters: map[string]uint64{"scheduled": 100}, latency: map[string]int64{"s.get.latency_nano": int64(100 * time.Millisecond)}}

	t.Run("pass", func(t *testing.T) {
		_, code := finishTwo(t, thresholdPlan(float64(200*time.Millisecond)), fast, slow)
		if c, ok := code(); !ok || c != 0 {
			t.Fatalf("exit %d", c)
		}
	})
	t.Run("fleet p99 fails though one worker alone passes", func(t *testing.T) {
		m, code := finishTwo(t, thresholdPlan(float64(50*time.Millisecond)), fast, slow)
		if c, _ := code(); c != 1 {
			t.Fatalf("exit %d", c)
		}
		rep, _ := m.Report()
		if len(rep.Objectives) != 1 || rep.Objectives[0].Passed || rep.Objectives[0].Observed < float64(99*time.Millisecond) {
			t.Fatalf("objectives %+v", rep.Objectives)
		}
	})
	t.Run("missed arrivals summed across workers", func(t *testing.T) {
		a := fast
		a.counters = map[string]uint64{"scheduled": 100, "missed": 1}
		_, code := finishTwo(t, thresholdPlan(1e12), a, fast)
		// 1 missed of 200 scheduled is 0.5%, over the 0.1% gate.
		if c, _ := code(); c != 2 {
			t.Fatalf("exit %d", c)
		}
	})
	t.Run("failed journey is an objective failure", func(t *testing.T) {
		a := fast
		a.journeys = &evidencev1.JourneyOutcomes{JourneysStarted: 10, JourneysCompleted: 9, JourneysFailed: 1}
		_, code := finishTwo(t, thresholdPlan(1e12), a, fast)
		if c, _ := code(); c != 1 {
			t.Fatalf("exit %d", c)
		}
	})
	t.Run("worker overload abort invalidates the fleet", func(t *testing.T) {
		a := fast
		a.validity = `[{"signal":"overload_abort","observed":1,"comparison":"eq"}]`
		m, code := finishTwo(t, thresholdPlan(1e12), a, fast)
		if c, _ := code(); c != 2 {
			t.Fatalf("exit %d", c)
		}
		rep, _ := m.Report()
		if !hasFailed(rep.Validity, "overload_abort") {
			t.Fatalf("validity %+v", rep.Validity)
		}
	})
}

func TestLateWorkerWhilePausedIsPaused(t *testing.T) {
	f := newFleet(t, testPlan("demo", int64(time.Minute), 1), 1)
	if err := f.m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	if err := f.m.Pause(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.register("late"); err != nil {
		t.Fatal(err)
	}
	inbox := f.m.workers["late"].inbox
	first, _ := inbox.pop()
	second, _ := inbox.pop()
	if first.GetScenarioCommand().GetStart() == nil || second.GetScenarioCommand().GetPause() == nil {
		t.Fatalf("frames %+v %+v", first, second)
	}
}

// RunWorker turns Pause and Resume into the engine's Pause hook and passes
// the shared absolute hard end through.
func TestRunWorkerPauseResume(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	plan := testPlan("demo", int64(time.Hour), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	t.Cleanup(func() {
		m.Stop()
		_ = lis.Close()
	})
	go func() {
		for range 1000 {
			if _, _, _, ok := m.WorkerAssignment("w"); ok {
				_ = m.Start(op, "demo")
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	waitFor := func(cond func() bool) bool {
		for range 1000 {
			if cond() {
				return true
			}
			time.Sleep(5 * time.Millisecond)
		}
		return false
	}
	var hardEndUnix int64
	exec := func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		hardEndUnix = cfg.HardEndUnix
		if cfg.Pause == nil || cfg.Pause() {
			t.Error("worker starts unpaused")
		}
		if err := m.Pause(op, "demo"); err != nil {
			t.Error(err)
		}
		if !waitFor(cfg.Pause) {
			t.Error("pause never reached the engine")
		}
		if err := m.Resume(op, "demo"); err != nil {
			t.Error(err)
		}
		if !waitFor(func() bool { return !cfg.Pause() }) {
			t.Error("resume never reached the engine")
		}
		return run.Summary{BundleDir: bundleDir(t)}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	auth := IssueToken(testSecret, RoleWorker, "w")
	if err := RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: auth, Dial: dial, Exec: exec}); err != nil {
		t.Fatal(err)
	}
	want := m.startAt.Add(time.Hour).UnixNano()
	// The worker moves the controller's instant onto its own clock by the
	// measured offset, which on one host is well under a millisecond.
	if d := time.Duration(hardEndUnix - want); d < -50*time.Millisecond || d > 50*time.Millisecond {
		t.Fatalf("hard end %d want %d (off by %s)", hardEndUnix, want, d)
	}
}

func hasFailed(recs []evidencev1.ValidityRecord, signal string) bool {
	for i := range recs {
		if recs[i].Signal == signal && !recs[i].Passed {
			return true
		}
	}
	return false
}

// A worker whose lease the controller stops renewing stops generating load
// and does not upload: the controller has already failed its slot over.
func TestRunWorkerStopsOnLeaseLoss(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), LeaseTTL: 3 * time.Second})
	plan := testPlan("demo", int64(time.Hour), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	t.Cleanup(func() {
		m.Stop()
		_ = lis.Close()
	})
	go func() {
		for range 1000 {
			if _, _, _, ok := m.WorkerAssignment("w"); ok {
				_ = m.Start(op, "demo")
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	stopped := make(chan struct{})
	exec := func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		// Expire the lease on the controller: the next renewal fails.
		m.mu.Lock()
		m.leases["w"].expiry = time.Now().Add(-time.Second)
		m.mu.Unlock()
		select {
		case <-ctx.Done():
			close(stopped)
		case <-time.After(15 * time.Second):
			t.Error("load kept running after the lease was lost")
		}
		return run.Summary{BundleDir: bundleDir(t)}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	err := RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, "w"), Dial: dial, Exec: exec})
	if err == nil || !strings.Contains(err.Error(), "lease lost") {
		t.Fatalf("RunWorker = %v, want a lease-lost error", err)
	}
	<-stopped
	m.mu.Lock()
	defer m.mu.Unlock()
	if w := m.workers["w"]; w.slot >= 0 && m.slots[w.slot].uploaded {
		t.Fatal("a worker that lost its lease uploaded evidence")
	}
}

func TestFleetVerdictFlagsLateWorkerStart(t *testing.T) {
	plan := testPlan("demo", int64(time.Minute), 1)
	r := fleetVerdictGates(fleetVerdictInput{plan: plan, counters: map[string]uint64{"late_join_skipped_nano": uint64(5 * time.Second)}})
	if !r.Invalid || r.ExitCode != 2 || !hasFailed(r.Validity, "late_worker_start_seconds") {
		t.Fatalf("late start not invalid: %+v", r)
	}
	if r := fleetVerdictGates(fleetVerdictInput{plan: plan, counters: map[string]uint64{}}); hasFailed(r.Validity, "late_worker_start_seconds") {
		t.Fatal("on-time fleet flagged late")
	}
}

// A resumable run (Options.Resume, ADR-032) never fails a started slot
// over: a replacement is turned away with "run is started" (a spare takes
// that as the end of its wait), the slot is marked lost, and no failover
// is counted. Before the start a dead holder's slot is still handed on.
func TestResumableRunHasNoFailover(t *testing.T) {
	plan := testPlan("demo", int64(time.Minute), 1)
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2, StartLead: -1, Resume: true, EvidenceID: "demo-1"})
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	f := &fleet{t: t, m: m, sum: sum}
	for _, id := range []string{"w0", "w1"} {
		if _, err := f.register(id); err != nil {
			t.Fatal(err)
		}
	}
	// Before the start a lapsed holder's slot goes to a newcomer.
	lapseAll(m)
	for _, id := range []string{"w2", "w3"} {
		if _, err := f.register(id); err != nil {
			t.Fatalf("pre-start takeover: %v", err)
		}
	}
	if err := m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	lapseAll(m)
	if _, err := f.register("w4"); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "run is started") {
		t.Fatalf("replacement after start: %v", err)
	}
	if err := m.Tick(time.Now()); err != nil {
		t.Fatal(err)
	}
	p := m.Progress(time.Now())
	// The lost holders were autonomous and may still come back to
	// upload, so a driver keeps waiting for them (Lost stays 0).
	if p.Failovers != 0 || p.Lost != 0 || p.Phase != PhaseRunning {
		t.Fatalf("progress %+v", p)
	}
}
