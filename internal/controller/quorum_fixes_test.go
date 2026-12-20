package controller

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/internal/logging"
	"github.com/dipjyotimetia/typhon/internal/pbtime"
	"google.golang.org/grpc/metadata"
)

// heartbeatGate is a log handler that holds the first worker heartbeat
// record until it is released, so a test can act in the gap the session
// handler leaves after it logs a heartbeat.
type heartbeatGate struct {
	once    sync.Once
	reached chan struct{}
	release chan struct{}
}

func (h *heartbeatGate) Enabled(context.Context, slog.Level) bool { return true }

func (h *heartbeatGate) Handle(_ context.Context, r slog.Record) error {
	var ev string
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == logging.KeyEvent {
			ev = a.Value.String()
			return false
		}
		return true
	})
	if ev != evHeartbeat {
		return nil
	}
	h.once.Do(func() {
		close(h.reached)
		<-h.release
	})
	return nil
}

func (h *heartbeatGate) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *heartbeatGate) WithGroup(string) slog.Handler      { return h }

// A seal applied while a Session is between taking a heartbeat and renewing
// the lease must not make the renewal use the pre-seal token: it would be
// refused as stale, the worker would stop, and a sealed execution cannot be
// sealed again.
func TestSealBetweenHeartbeatAndRenewalKeepsTheWorker(t *testing.T) {
	gate := &heartbeatGate{reached: make(chan struct{}), release: make(chan struct{})}
	r := newSealRun(t, t.TempDir(), "xsealgap", 3, 2, func(o *Options) {
		o.Logger = slog.New(gate)
		o.LeaseTTL = 20 * time.Second
	})
	r.register("a")
	r.register("b")
	client := bufClient(t, r.m)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	auth := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+IssueToken(testSecret, RoleWorker, "a"))
	stream, err := client.OpenSession(auth)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&workerv1.OpenSessionRequest{Frame: &workerv1.OpenSessionRequest_Heartbeat{Heartbeat: &workerv1.WorkerHeartbeat{SendTime: pbtime.Timestamp(1)}}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-gate.reached:
	case <-ctx.Done():
		t.Fatal("the heartbeat was never logged")
	}
	sealErr := make(chan error, 1)
	go func() { sealErr <- r.m.Seal(operator(), r.id) }()
	// The seal publishes its record without the lock and then applies it
	// under the lock; wait until it has applied.
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.m.mu.Lock()
		applied := r.m.sealed != nil
		r.m.mu.Unlock()
		if applied || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	close(gate.release)
	if err := <-sealErr; err != nil {
		t.Fatal(err)
	}
	// The worker keeps its session: it gets acks, not an Aborted end.
	if err := stream.Send(&workerv1.OpenSessionRequest{Frame: &workerv1.OpenSessionRequest_Heartbeat{Heartbeat: &workerv1.WorkerHeartbeat{SendTime: pbtime.Timestamp(2)}}}); err != nil {
		t.Fatal(err)
	}
	acks := 0
	for acks < 2 {
		f, err := stream.Recv()
		if err != nil {
			t.Fatalf("session ended across the seal after %d acks: %v", acks, err)
		}
		if f.GetHeartbeatAck() != nil {
			acks++
		}
	}
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	if l := r.m.leases["a"]; l.state != leaseActive || l.token != r.m.workers["a"].token {
		t.Fatalf("lease after the seal: %+v", l)
	}
}

// A strict worker may not store evidence before the start: receipts are
// keyed by slot, and the seal re-numbers the slots, so a pre-seal receipt
// would be judged against another worker's slot.
func TestStrictUploadBeforeStartIsRefused(t *testing.T) {
	r := newSealRun(t, t.TempDir(), "xsealearly", 3, 2)
	r.register("a")
	r.register("b")
	up, err := r.upload("a")
	if err == nil && up.GetAccepted() {
		t.Fatal("a strict upload before the start was stored")
	}
	if err == nil && up.GetRejectionReason() != "run is not started" {
		t.Fatalf("rejection %q", up.GetRejectionReason())
	}
	r.m.mu.Lock()
	n := len(r.m.receipts) + len(r.m.bundles)
	// Stands for a receipt left by an older build.
	r.m.receipts = map[int]*uploadReceipt{0: {}}
	r.m.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d receipts or bundles after a refused upload", n)
	}
	if err := r.m.Seal(operator(), r.id); err == nil {
		t.Fatal("sealed a fleet with stored evidence")
	}
}

// S2: a strict quorum's sealed workers are told a preparation bound that
// covers the driver's --prepare-timeout and the start lead, and a worker
// waits the longer of that and its default.
func TestSealedPrepareCarriesPreparationBound(t *testing.T) {
	r := newSealRun(t, t.TempDir(), "xsealprep", 3, 2, func(o *Options) { o.PrepareTimeout = 20 * time.Minute })
	r.register("a")
	r.register("b")
	if err := r.m.Seal(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	r.m.mu.Lock()
	prep := r.m.prepareLocked(r.m.workers["a"])
	lead := r.m.lead
	r.m.mu.Unlock()
	if got, want := pbtime.AsDuration(prep.GetPreparationTimeout()), 20*time.Minute+lead+prepareMargin; got != want {
		t.Fatalf("preparation bound %s, want %s", got, want)
	}
	if got := preparationTimeout(pbtime.AsDuration(prep.GetPreparationTimeout())); got <= 20*time.Minute {
		t.Fatalf("worker waits %s, under the driver's --prepare-timeout", got)
	}
	if got := preparationTimeout(0); got != defaultPreparationTimeout {
		t.Fatalf("an older controller's zero: %s", got)
	}
	if got := preparationTimeout(time.Minute); got != defaultPreparationTimeout {
		t.Fatalf("a shorter bound: %s", got)
	}
}
