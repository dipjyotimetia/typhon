package adaptersdk_test

import (
	"context"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
)

// A long queue with most of it cancelled one op at a time: the cancelled
// ops are answered CANCELLED without running, and the live ones still run
// in arrival order once credit comes.
func TestCancelByIDSkipsCancelledQueuedOps(t *testing.T) {
	h := &recordingBlock{calls: map[uint64]bool{}}
	conn := serveBuf(t, h)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	stream, err := adapterv1.NewAdapterServiceClient(conn).Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	send := func(f *adapterv1.ExecuteRequest) {
		t.Helper()
		if err := stream.Send(f); err != nil {
			t.Fatal(err)
		}
	}
	op := func(id uint64) *adapterv1.ExecuteRequest {
		return &adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Operation{Operation: &adapterv1.Operation{OpId: id, Kind: "echo"}}}
	}
	cancelOp := func(id uint64) *adapterv1.ExecuteRequest {
		return &adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Cancel{Cancel: &adapterv1.Cancel{Target: &adapterv1.Cancel_OpId{OpId: id}}}}
	}
	credit := func(n uint32) *adapterv1.ExecuteRequest {
		return &adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Credit{Credit: &adapterv1.Credit{OpCount: n}}}
	}

	const n = 3000
	live := map[uint64]bool{1500: true, 2999: true}
	send(credit(1))
	send(op(1)) // holds the only credit
	for id := uint64(2); id <= n; id++ {
		send(op(id))
	}
	for id := uint64(2); id <= n; id++ {
		if !live[id] {
			send(cancelOp(id))
		}
	}
	cancelled := 0
	for cancelled < n-1-len(live) {
		fr, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		o := fr.GetOutcome()
		if o == nil {
			continue
		}
		if live[o.GetOpId()] || o.GetOpId() == 1 {
			t.Fatalf("op %d answered before it was cancelled or given credit: %v", o.GetOpId(), o.GetStatus())
		}
		if o.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED {
			t.Fatalf("op %d: status %v, want CANCELLED", o.GetOpId(), o.GetStatus())
		}
		cancelled++
		send(credit(1)) // the host grants one back for every outcome
	}
	// Free op 1's credit; the next op to run must be 1500, then 2999.
	send(cancelOp(1))
	wantNext := []uint64{1, 1500, 2999}
	for _, want := range wantNext {
		var got *adapterv1.Outcome
		for got == nil {
			fr, err := stream.Recv()
			if err != nil {
				t.Fatal(err)
			}
			got = fr.GetOutcome()
		}
		if got.GetOpId() != want {
			t.Fatalf("outcome for op %d, want %d", got.GetOpId(), want)
		}
		send(credit(1)) // as the host does for every outcome
		if want != 2999 {
			// Let the next one start, then cancel it to free the credit.
			next := wantNext[len(wantNext)-1]
			if want == 1 {
				next = 1500
			}
			deadline := time.Now().Add(5 * time.Second)
			for {
				h.mu.Lock()
				ran := h.calls[next]
				h.mu.Unlock()
				if ran {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("op %d never ran", next)
				}
				time.Sleep(time.Millisecond)
			}
			send(cancelOp(next))
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for id := range h.calls {
		if id != 1 && !live[id] {
			t.Fatalf("cancelled queued op %d ran", id)
		}
	}
	_ = stream.CloseSend()
}

// up_to_op_id answers every queued op at or below it, lowest id first.
func TestCancelUpToAnswersQueuedInOrder(t *testing.T) {
	h := &recordingBlock{calls: map[uint64]bool{}}
	conn := serveBuf(t, h)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	stream, err := adapterv1.NewAdapterServiceClient(conn).Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	send := func(f *adapterv1.ExecuteRequest) {
		t.Helper()
		if err := stream.Send(f); err != nil {
			t.Fatal(err)
		}
	}
	// No credit: everything queues.
	for id := uint64(1); id <= 50; id++ {
		send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Operation{Operation: &adapterv1.Operation{OpId: id, Kind: "echo"}}})
	}
	send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Cancel{Cancel: &adapterv1.Cancel{Target: &adapterv1.Cancel_UpToOpId{UpToOpId: 40}}}})
	for want := uint64(1); want <= 40; want++ {
		var o *adapterv1.Outcome
		for o == nil {
			fr, err := stream.Recv()
			if err != nil {
				t.Fatal(err)
			}
			o = fr.GetOutcome()
		}
		if o.GetOpId() != want || o.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED {
			t.Fatalf("outcome op %d %v, want op %d CANCELLED", o.GetOpId(), o.GetStatus(), want)
		}
	}
	_ = stream.CloseSend()
}
