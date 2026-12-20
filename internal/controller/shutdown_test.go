package controller

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"google.golang.org/grpc/metadata"
)

// Shutdown ends every Session after it has sent what is queued for it,
// and waits for an evidence upload already under way instead of cutting
// it off; Stop, by contrast, closes every connection at once.
func TestShutdownEndsSessionsAndLetsUploadsFinish(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), MaxConcurrentUploads: 1})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	client := bufClient(t, m)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	auth := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+IssueToken(testSecret, RoleWorker, "w"))
	sum := digestOf(t, plan)
	reg, err := client.RegisterWorker(auth, &workerv1.RegisterWorkerRequest{RunId: "demo", WorkerInstanceId: "w", PlanContentDigest: sum[:]})
	if err != nil {
		t.Fatal(err)
	}
	sess, err := client.OpenSession(auth)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; ; i++ {
		m.mu.Lock()
		gen := m.workers["w"].sessGen
		m.mu.Unlock()
		if gen > 0 {
			break
		}
		if i > 1000 {
			t.Fatal("session never attached")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// Hold the only upload slot, so the upload waits inside the handler.
	m.uploads <- struct{}{}
	type upResult struct {
		res *workerv1.EvidenceReceipt
		err error
	}
	upDone := make(chan upResult, 1)
	go func() {
		res, err := uploadBundleClient(auth, client, &testUpload{
			RunId: "demo", WorkerId: "w", FencingToken: reg.GetFencingToken(),
			Bundle: minimalBundle(t),
		})
		upDone <- upResult{res, err}
	}()
	time.Sleep(200 * time.Millisecond)
	// A frame queued just before the shutdown still reaches the worker.
	if err := m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	shut := make(chan error, 1)
	go func() {
		sctx, scancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer scancel()
		shut <- m.Shutdown(sctx)
	}()
	var frames int
	for {
		f, err := sess.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("session ended with %v, want a clean end", err)
		}
		if f.GetScenarioCommand().GetStart() != nil {
			frames++
		}
	}
	if frames != 1 {
		t.Fatalf("got %d start frames before the session ended, want 1", frames)
	}
	select {
	case err := <-shut:
		t.Fatalf("Shutdown returned (%v) with an upload still in flight", err)
	case <-time.After(200 * time.Millisecond):
	}
	<-m.uploads
	up := <-upDone
	if up.err != nil || !up.res.GetAccepted() {
		t.Fatalf("upload during shutdown: %+v %v", up.res, up.err)
	}
	if err := <-shut; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}
