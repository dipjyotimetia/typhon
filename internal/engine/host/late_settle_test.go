package host_test

import (
	"context"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/host"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	sdk "github.com/dipjyotimetia/typhon/pkg/adaptersdk"
)

// wireHandler is a stuckHandler that remembers the last op id (the host's
// wire id) it was given.
type wireHandler struct {
	stuckHandler
	wire atomic.Uint64
}

func (h *wireHandler) Execute(ctx context.Context, op *adapterv1.Operation) (*adapterv1.Outcome, error) {
	h.wire.Store(op.GetOpId())
	return h.stuckHandler.Execute(ctx, op)
}

// lateHost serves a wireHandler and returns a host dialled to it, its port
// and the late outcomes it reports.
func lateHost(t *testing.T) (*host.Host, port.AdapterPort, *wireHandler, chan lateCall) {
	t.Helper()
	sock := shortSock("settle")
	t.Cleanup(func() { _ = os.Remove(sock) })
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	hd := &wireHandler{stuckHandler: stuckHandler{started: make(chan struct{}, 4), release: make(chan struct{})}}
	sctx, stop := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = sdk.Serve(sctx, lis, hd)
	}()
	late := make(chan lateCall, 4)
	h := host.New(host.Options{CreditWindow: 4, OnLateOutcome: func(name string, out *adapterv1.Outcome, timedOut bool) {
		late <- lateCall{name, out.GetStatus(), timedOut}
	}})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	if err := h.Dial(ctx, "stuck", sock); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Shutdown(context.Background()); stop(); <-served })
	p, err := h.Port("stuck")
	if err != nil {
		t.Fatal(err)
	}
	return h, p, hd, late
}

func timeOutSlowOp(t *testing.T, p port.AdapterPort, hd *wireHandler) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	out, _ := p.Execute(ctx, port.ExecuteRequest{OpID: 1, Kind: "slow"})
	<-hd.started
	if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT {
		t.Fatalf("host answered %v, want TIMEOUT", out.GetStatus())
	}
}

// SettleLate waits for a timed-out op's late outcome, so the run's counts
// reconcile, and after it gives up no late outcome is reported: an op is
// either unanswered or completed late, never both.
func TestSettleLate(t *testing.T) {
	t.Run("answered while settling", func(t *testing.T) {
		h, p, hd, late := lateHost(t)
		timeOutSlowOp(t, p, hd)
		time.AfterFunc(100*time.Millisecond, func() { close(hd.release) })
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if n := h.SettleLate(ctx); n != 0 {
			t.Fatalf("SettleLate %d unanswered, want 0", n)
		}
		if c := <-late; c.status != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK || !c.timedOut {
			t.Fatalf("late outcome %+v", c)
		}
	})
	t.Run("answered after settling", func(t *testing.T) {
		h, p, hd, late := lateHost(t)
		timeOutSlowOp(t, p, hd)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		if n := h.SettleLate(ctx); n != 1 {
			t.Fatalf("SettleLate %d unanswered, want 1", n)
		}
		close(hd.release)
		select {
		case c := <-late:
			t.Fatalf("late outcome reported after it was counted unanswered: %+v", c)
		case <-time.After(200 * time.Millisecond):
		}
	})
}

// A sidecar that did the work but answers TIMEOUT (a Kafka record
// acknowledged after its deadline) reports it once as a late success,
// and the op is no longer unanswered.
func TestCompletedAfterDeadline(t *testing.T) {
	h, p, hd, late := lateHost(t)
	timeOutSlowOp(t, p, hd)
	if got := h.TimedOutUnanswered(); got != 1 {
		t.Fatalf("TimedOutUnanswered %d, want 1", got)
	}
	h.CompletedAfterDeadline("stuck", hd.wire.Load())
	if c := <-late; c.status != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK || !c.timedOut {
		t.Fatalf("late outcome %+v", c)
	}
	if got := h.TimedOutUnanswered(); got != 0 {
		t.Fatalf("TimedOutUnanswered %d after the work was reported done, want 0", got)
	}
	close(hd.release) // the sidecar's own answer follows: not reported again
	select {
	case c := <-late:
		t.Fatalf("op reported late twice: %+v", c)
	case <-time.After(200 * time.Millisecond):
	}
}
