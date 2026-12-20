package interp

import (
	"context"
	"testing"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"google.golang.org/protobuf/proto"
)

func benchExecute(b *testing.B, plan *planv1.Plan) {
	b.Helper()
	req := Request{
		Plan:         plan,
		Pool:         NewPool(1, 4, 64<<10),
		Clock:        port.NewVirtual(0),
		Adapter:      nopAdapter{},
		CaptureLimit: 64 << 10,
	}
	ctx := context.Background()
	if res, err := Execute(ctx, req); err != nil || res.Status != StatusCompleted {
		b.Fatalf("warmup: %v %v", res.Status, err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Execute(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkExecuteLoop is the dispatch loop alone: 10k LOOP/JUMP steps.
func BenchmarkExecuteLoop(b *testing.B) {
	benchExecute(b, hotPlan())
}

// BenchmarkExecuteJourney is a short journey: a CEL SET, a templated OP
// and an ASSERT.
func BenchmarkExecuteJourney(b *testing.B) {
	plan := basePlan(
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_SET, HandleSlot: 0, ExpressionIndex: proto.Uint32(0)},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_OP, Kind: "get", TemplateIndex: 0},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_ASSERT, ExpressionIndex: proto.Uint32(1)},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_END},
	)
	plan.Expressions = []*planv1.Expression{
		{Cel: `"user-" + string(arrival_index)`},
		{Cel: `slots[0] != ""`},
	}
	plan.Templates = []*planv1.Template{{Segments: []*planv1.TemplateSegment{
		{Part: &planv1.TemplateSegment_Literal{Literal: []byte("/users/")}},
		{Part: &planv1.TemplateSegment_Slot{Slot: 0}},
	}}}
	benchExecute(b, plan)
}
