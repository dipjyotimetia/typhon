package interp

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// branchAdapter holds a "block" op until its context ends (or a long
// timeout) and answers a "slow" op OK after a short wait unless its
// context ends first. It records whether either saw its context end.
type branchAdapter struct {
	nopAdapter
	started   atomic.Int32
	cancelled atomic.Int32
}

func (b *branchAdapter) Execute(ctx context.Context, req port.ExecuteRequest) (*adapterv1.Outcome, error) {
	b.started.Add(1)
	wait := 5 * time.Second
	if req.Kind == "slow" {
		wait = 50 * time.Millisecond
	}
	select {
	case <-ctx.Done():
		b.cancelled.Add(1)
		return &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED, OpId: req.OpID}, nil
	case <-time.After(wait):
		return &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK, OpId: req.OpID}, nil
	}
}

// forkPlan forks the failing branch (an assert with class 4) and then the
// op branch of kind, and joins with joinPolicy.
func forkPlan(forkPolicy, joinPolicy uint32, kind string) *planv1.Plan {
	plan := basePlan(
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_FORK, TargetStepIndex: 4, FailOnBranchFailure: forkPolicy == 1},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_FORK, TargetStepIndex: 6, FailOnBranchFailure: forkPolicy == 1},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_JOIN, FailOnBranchFailure: joinPolicy == 1},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_END},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_ASSERT, ExpressionIndex: nil, FailureClass: 4},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_END},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_OP, Kind: kind},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_END},
	)
	plan.Expressions = []*planv1.Expression{{Cel: "false"}}
	return plan
}

// execWithin runs plan and fails the test if the journey takes longer than
// limit: a branch left running would hold it for the block op's 5 s.
func execWithin(t *testing.T, plan *planv1.Plan, ad port.AdapterPort, limit time.Duration) Result {
	t.Helper()
	start := time.Now()
	res := execOK(t, plan, Request{Adapter: ad, Pool: NewPool(4, 4, 1024), Clock: port.NewSystem()})
	if took := time.Since(start); took > limit {
		t.Fatalf("journey took %s, want under %s", took, limit)
	}
	return res
}

// The subtests run in synctest bubbles: the 5 s block op and the 50 ms slow
// op take no real time, and a journey's duration is exact.
func TestForkAbortCancelsSiblings(t *testing.T) {
	run := func(name string, f func(t *testing.T)) {
		t.Run(name, func(t *testing.T) { synctest.Test(t, f) })
	}
	run("failed branch under fork policy abort", func(t *testing.T) {
		ad := &branchAdapter{}
		res := execWithin(t, forkPlan(1, 1, "block"), ad, 2*time.Second)
		if res.Status != StatusFailed || res.FailureClass != 4 {
			t.Fatalf("status %s class %d, want failed class 4 (the branch's)", res.Status, res.FailureClass)
		}
		// The sibling was cut by its group, not failed by the target: its
		// op leaves no sample.
		if len(res.Ops) != 0 {
			t.Fatalf("cut sibling left %d op samples", len(res.Ops))
		}
	})
	run("join policy abort over fork policy wait", func(t *testing.T) {
		res := execWithin(t, forkPlan(0, 1, "block"), &branchAdapter{}, 2*time.Second)
		if res.Status != StatusFailed || res.FailureClass != 4 {
			t.Fatalf("status %s class %d, want failed class 4", res.Status, res.FailureClass)
		}
	})
	run("failed parent under fork policy abort", func(t *testing.T) {
		plan := basePlan(
			&planv1.Step{Opcode: planv1.Opcode_OPCODE_FORK, TargetStepIndex: 3, FailOnBranchFailure: true},
			&planv1.Step{Opcode: planv1.Opcode_OPCODE_ASSERT, ExpressionIndex: nil, FailureClass: 5},
			&planv1.Step{Opcode: planv1.Opcode_OPCODE_END},
			&planv1.Step{Opcode: planv1.Opcode_OPCODE_OP, Kind: "block"},
			&planv1.Step{Opcode: planv1.Opcode_OPCODE_END},
		)
		plan.Expressions = []*planv1.Expression{{Cel: "false"}}
		ad := &branchAdapter{}
		res := execWithin(t, plan, ad, 2*time.Second)
		if res.Status != StatusFailed || res.FailureClass != 5 {
			t.Fatalf("status %s class %d, want failed class 5 (the parent's)", res.Status, res.FailureClass)
		}
		// The branch may not have reached its op before the cut; if it
		// did, the op was cancelled.
		if ad.cancelled.Load() != ad.started.Load() {
			t.Fatalf("branch ops started %d, cancelled %d", ad.started.Load(), ad.cancelled.Load())
		}
	})
	run("policy wait lets siblings finish", func(t *testing.T) {
		ad := &branchAdapter{}
		res := execWithin(t, forkPlan(0, 0, "slow"), ad, 2*time.Second)
		if res.Status != StatusCompleted {
			t.Fatalf("status %s, want completed: wait ignores failed branches", res.Status)
		}
		if ad.cancelled.Load() != 0 || len(res.Ops) != 1 || !res.Ops[0].OK {
			t.Fatalf("sibling cancelled %d, ops %+v: wait must let it finish", ad.cancelled.Load(), res.Ops)
		}
	})
}
