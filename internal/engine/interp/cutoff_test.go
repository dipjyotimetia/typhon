package interp

import (
	"context"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// cancelAdapter ends the run's context while the op is in flight, then
// returns the outcome it was given: an answer that arrived as the run
// ended (complete) or a cut-off call (partial).
type cancelAdapter struct {
	nopAdapter
	cancel context.CancelFunc
	out    *adapterv1.Outcome
}

func (a cancelAdapter) Execute(_ context.Context, req port.ExecuteRequest) (*adapterv1.Outcome, error) {
	a.cancel()
	return a.out, nil
}

// An op whose adapter returned a complete successful outcome as the run's
// context ended is a measured request, not a cut-off one.
func TestCompletedOutcomeAtTheCutIsRecorded(t *testing.T) {
	plan := basePlan(
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_OP, Kind: "http", FailureClass: 1},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_END},
	)
	for _, tc := range []struct {
		name    string
		out     *adapterv1.Outcome
		ok      bool
		errType string
	}{
		{"complete", &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK, DispatchTimeUnixNano: 10, CompleteTimeUnixNano: 20, NativeCode: 200}, true, ""},
		{"cut", &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT}, false, CutOffClass},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			res, err := Execute(ctx, Request{Plan: plan, Adapter: cancelAdapter{cancel: cancel, out: tc.out}, IntendedMono: 5})
			if err != nil {
				t.Fatal(err)
			}
			if res.Status != StatusAborted || len(res.Ops) != 1 {
				t.Fatalf("status %s ops %d, want aborted with one op", res.Status, len(res.Ops))
			}
			op := res.Ops[0]
			if op.OK != tc.ok || op.ErrorClass != tc.errType {
				t.Fatalf("op ok %v class %q, want %v %q", op.OK, op.ErrorClass, tc.ok, tc.errType)
			}
			if tc.ok && (op.Completed != 20 || op.NativeCode != 200 || !op.FirstOfJourney) {
				t.Fatalf("complete op recorded as %+v", op)
			}
		})
	}
}

// timeoutAdapter answers TIMEOUT with a native code, wait after the call,
// as a gRPC server that was sent the call's deadline can just before the
// client's own context ends.
type timeoutAdapter struct {
	nopAdapter
	wait time.Duration
	code int32
}

func (a timeoutAdapter) Execute(ctx context.Context, _ port.ExecuteRequest) (*adapterv1.Outcome, error) {
	opmeta.AddMessages(ctx, 1, 7)
	opmeta.AddBytes(ctx, 10, 70)
	time.Sleep(a.wait)
	now := time.Now().UnixNano()
	return &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT, NativeCode: a.code, ErrorClass: "timeout", DispatchTimeUnixNano: now, CompleteTimeUnixNano: now}, nil
}

// An op that timed out on the run's own deadline was cut off, with what it
// had exchanged; one that timed out on its own, or long before the end,
// timed out. So did one a server ended for a reason of its own a little
// before the end: a server that was sent the deadline cannot act on it much
// earlier than this side.
func TestTimeoutAtTheRunsEndIsACutOff(t *testing.T) {
	for _, tc := range []struct {
		name      string
		left      time.Duration
		wait      time.Duration
		code      int32
		opTimeout time.Duration
		class     string
	}{
		{"the run's deadline", 200 * time.Millisecond, 198 * time.Millisecond, 4, time.Minute, CutOffClass},
		{"the server's own timeout, near the end", 1040 * time.Millisecond, time.Second, 4, time.Minute, "timeout"},
		{"not a gRPC deadline", 200 * time.Millisecond, 100 * time.Millisecond, 0, time.Minute, "timeout"},
		{"the op's own", 40 * time.Millisecond, 0, 4, time.Millisecond, "timeout"},
		{"long before the end", time.Minute, 0, 4, 2 * time.Minute, "timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), tc.left)
			defer cancel()
			plan := basePlan(
				&planv1.Step{Opcode: planv1.Opcode_OPCODE_OP, Kind: "bidi", FailureClass: 1},
				&planv1.Step{Opcode: planv1.Opcode_OPCODE_END},
			)
			res, err := Execute(ctx, Request{Plan: plan, Adapter: timeoutAdapter{wait: tc.wait, code: tc.code}, OpTimeout: tc.opTimeout})
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Ops) != 1 || res.Ops[0].ErrorClass != tc.class {
				t.Fatalf("ops %+v, want class %q", res.Ops, tc.class)
			}
			op := res.Ops[0]
			if op.MsgsSent != 1 || op.MsgsRecv != 7 || op.BytesSent != 10 || op.BytesRecv != 70 {
				t.Fatalf("messages %d/%d bytes %d/%d", op.MsgsSent, op.MsgsRecv, op.BytesSent, op.BytesRecv)
			}
		})
	}
}
