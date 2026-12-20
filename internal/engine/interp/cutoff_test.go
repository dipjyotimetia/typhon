package interp

import (
	"context"
	"testing"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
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
