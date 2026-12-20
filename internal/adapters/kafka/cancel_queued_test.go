package kafka

import (
	"context"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
)

// A produce op queued without credit and then named by a Cancel frame is
// not produced: it is answered CANCELLED without running, as the adapter
// SDK does (TestCancelDropsQueuedOps), not produced once credit arrives.
func TestCancelledQueuedProduceNotRun(t *testing.T) {
	c := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := c.Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	send := func(f *adapterv1.ExecuteRequest) {
		if err := stream.Send(f); err != nil {
			t.Fatal(err)
		}
	}
	send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Operation{Operation: &adapterv1.Operation{
		OpId: 1, Kind: "produce", Payload: []byte(`{"topic":"cx","value":"v"}`),
	}}})
	send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Cancel{Cancel: &adapterv1.Cancel{Target: &adapterv1.Cancel_OpId{OpId: 1}}}})
	time.Sleep(50 * time.Millisecond)
	send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Credit{Credit: &adapterv1.Credit{WindowOps: 1}}})
	for {
		fr, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		out := fr.GetOutcome()
		if out == nil {
			continue
		}
		if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED {
			t.Fatalf("cancelled queued op answered %s (captures %s): the record was produced after its cancel", out.GetStatus(), out.GetCapturesJson())
		}
		return
	}
}

// A Cancel frame with no target names no op, as in the
// adapter SDK's matchCancel: the queued op still runs once credit arrives.
func TestEmptyCancelNamesNoOp(t *testing.T) {
	c := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := c.Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	send := func(f *adapterv1.ExecuteRequest) {
		if err := stream.Send(f); err != nil {
			t.Fatal(err)
		}
	}
	send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Operation{Operation: &adapterv1.Operation{
		OpId: 1, Kind: "produce", Payload: []byte(`{"topic":"cx","value":"v"}`),
	}}})
	send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Cancel{Cancel: &adapterv1.Cancel{}}})
	time.Sleep(50 * time.Millisecond)
	send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Credit{Credit: &adapterv1.Credit{WindowOps: 1}}})
	for {
		fr, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		out := fr.GetOutcome()
		if out == nil {
			continue
		}
		if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
			t.Fatalf("op after an empty Cancel answered %s, want OK", out.GetStatus())
		}
		return
	}
}
