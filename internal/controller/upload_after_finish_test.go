package controller

import (
	"testing"
	"time"

	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/internal/canonical"
)

// A worker whose upload was in flight while the operator ran FinishPartial
// (or that uploads after any Finish) is told its evidence was accepted,
// and its bundle replaces the stored one, but the fleet verdict was
// already merged and published without it. The worker exits 0 believing
// its shard counted, while merged/ counts it as missing.
func TestUploadAfterFinishIsNotAccepted(t *testing.T) {
	dir := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 2})
	op := operator()
	plan := testPlan("demo", int64(time.Minute), 1, 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	fence := map[string]uint64{}
	for _, sub := range []string{"a", "b"} {
		tok := IssueToken(testSecret, RoleWorker, sub)
		resp, err := m.RegisterWorker(incomingAuth(tok), &workerv1.RegisterWorkerRequest{
			RunId: "demo", WorkerInstanceId: sub, PlanContentDigest: sum[:],
		})
		if err != nil {
			t.Fatal(err)
		}
		fence[sub] = resp.GetFencingToken()
	}
	upload := func(sub string, n uint64) *workerv1.EvidenceReceipt {
		t.Helper()
		tok := IssueToken(testSecret, RoleWorker, sub)
		up, err := uploadBundle(incomingAuth(tok), m, &testUpload{
			RunId: "demo", WorkerId: sub, FencingToken: fence[sub],
			Bundle: zipBundle(t, map[string]uint64{"ops.completed": n}, []byte("p")),
		})
		if err != nil {
			t.Fatalf("upload %s: %v", sub, err)
		}
		return up
	}
	if up := upload("a", 1); !up.GetAccepted() {
		t.Fatalf("a: %+v", up)
	}
	if err := m.FinishPartial(op, "demo"); err != nil {
		t.Fatal(err)
	}
	if ph := phaseOf(t, m, "demo"); ph != PhaseCompleted {
		t.Fatalf("phase %s", ph)
	}
	up := upload("b", 5)
	merged := m.MergedCounters()["ops.completed"]
	if up.GetAccepted() {
		t.Fatalf("upload after the run completed was accepted, but the published fleet result does not include it (merged ops.completed=%d)", merged)
	}
}
