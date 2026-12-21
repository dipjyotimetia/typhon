package interp

import (
	"context"
	"testing"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// replyAdapter plays a WebSocket-like exchange on a virtual clock: "send"
// writes for 100ns, then the generator stalls for 500ns before the journey
// reaches "recv", whose reply arrived during the stall and is already
// there. "recv" says it answers the send (opmeta.SetRequested); "push"
// claims a request time after the journey reached it.
type replyAdapter struct {
	fakeAdapter
	sentAt int64
}

func (r *replyAdapter) Execute(ctx context.Context, req port.ExecuteRequest) (*adapterv1.Outcome, error) {
	now := req.Clock.Mono()
	ok := adapterv1.OutcomeStatus_OUTCOME_STATUS_OK
	switch req.Kind {
	case "send":
		r.sentAt = now
		_ = req.Clock.Sleep(ctx, 100)
		done := req.Clock.Mono()
		_ = req.Clock.Sleep(ctx, 500) // the generator, not the target
		return &adapterv1.Outcome{Status: ok, DispatchTimeUnixNano: now, FirstByteTimeUnixNano: done, CompleteTimeUnixNano: done}, nil
	case "recv":
		opmeta.SetRequested(ctx, r.sentAt)
	case "push":
		opmeta.SetRequested(ctx, now+50)
	}
	return &adapterv1.Outcome{Status: ok, DispatchTimeUnixNano: now, FirstByteTimeUnixNano: now, CompleteTimeUnixNano: now}, nil
}

// TestReplyMeasuredFromItsRequest: a receive whose reply was already in
// hand when the journey reached it took the target's time from the send
// on; measuring it from when the journey got there (late, because the
// generator stalled) reported 0, less than the target took.
func TestReplyMeasuredFromItsRequest(t *testing.T) {
	plan := basePlan(
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_OP, Kind: "send"},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_OP, Kind: "recv"},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_OP, Kind: "push"},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_END},
	)
	ad := &replyAdapter{}
	res := execOK(t, plan, Request{Clock: port.NewVirtual(1000), Adapter: ad, SessionKey: "s", IntendedMono: 1000})
	if len(res.Ops) != 3 {
		t.Fatalf("ops %d", len(res.Ops))
	}
	send, recv, push := res.Ops[0], res.Ops[1], res.Ops[2]
	if send.Intended != 1000 || send.Completed-send.Intended != 100 {
		t.Fatalf("send intended %d completed %d", send.Intended, send.Completed)
	}
	if recv.Intended != ad.sentAt {
		t.Fatalf("recv intended %d, want the send's start %d", recv.Intended, ad.sentAt)
	}
	if lat := recv.Completed - recv.Intended; lat != 600 {
		t.Fatalf("recv latency %d, want 600 (send, stall, reply in hand)", lat)
	}
	// A request time after the journey reached the op moves nothing.
	if push.Intended != push.Dispatched {
		t.Fatalf("push intended %d, dispatched %d", push.Intended, push.Dispatched)
	}
}
