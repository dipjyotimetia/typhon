package host_test

import (
	"context"
	"net"
	"os"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/host"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	sdk "github.com/dipjyotimetia/typhon/pkg/adaptersdk"
)

type lateCall struct {
	adapter  string
	status   adapterv1.OutcomeStatus
	timedOut bool
}

// A sidecar that finishes an op after the host timed it out (a Kafka
// record acknowledged after its deadline) must not have that outcome
// dropped: the host's answer stays TIMEOUT, and OnLateOutcome hears the
// late OK, so the run can say the work was done.
func TestLateOutcomeAfterTimeoutIsReported(t *testing.T) {
	for _, tc := range []struct {
		name     string
		timedOut bool
	}{{"timeout", true}, {"cancel", false}} {
		t.Run(tc.name, func(t *testing.T) {
			sock := shortSock("late")
			defer os.Remove(sock)
			lis, err := net.Listen("unix", sock)
			if err != nil {
				t.Fatal(err)
			}
			hd := &stuckHandler{started: make(chan struct{}, 4), release: make(chan struct{})}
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
			defer cancel()
			if err := h.Dial(ctx, "stuck", sock); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = h.Shutdown(context.Background()); stop(); <-served })
			p, err := h.Port("stuck")
			if err != nil {
				t.Fatal(err)
			}

			var opCtx context.Context
			var opCancel context.CancelFunc
			if tc.timedOut {
				opCtx, opCancel = context.WithTimeout(ctx, 100*time.Millisecond)
			} else {
				opCtx, opCancel = context.WithCancel(ctx)
				go func() { <-hd.started; opCancel() }()
			}
			defer opCancel()
			out, _ := p.Execute(opCtx, port.ExecuteRequest{OpID: 1, Kind: "slow"})
			want := adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED
			if tc.timedOut {
				want = adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT
				<-hd.started
			}
			if out.GetStatus() != want {
				t.Fatalf("host answered %v, want %v", out.GetStatus(), want)
			}
			select {
			case c := <-late:
				t.Fatalf("late outcome reported before the sidecar finished: %+v", c)
			case <-time.After(50 * time.Millisecond):
			}
			wantOpen := 0
			if tc.timedOut {
				wantOpen = 1
			}
			if got := h.TimedOutUnanswered(); got != wantOpen {
				t.Fatalf("TimedOutUnanswered %d before the late outcome, want %d", got, wantOpen)
			}
			close(hd.release) // the stuck handler ignores its context and finishes OK
			select {
			case c := <-late:
				if c.adapter != "stuck" || c.status != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK || c.timedOut != tc.timedOut {
					t.Fatalf("late outcome %+v, want stuck OK timedOut=%v", c, tc.timedOut)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("late outcome was dropped")
			}
			if got := h.TimedOutUnanswered(); got != 0 {
				t.Fatalf("TimedOutUnanswered %d after the late outcome, want 0", got)
			}

			// An op answered in time is not late.
			out, _ = p.Execute(ctx, port.ExecuteRequest{OpID: 2, Kind: "fast"})
			if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
				t.Fatalf("fast op: %v", out.GetStatus())
			}
			select {
			case c := <-late:
				t.Fatalf("in-time outcome reported late: %+v", c)
			case <-time.After(50 * time.Millisecond):
			}
		})
	}
}
