package adaptersdk

import (
	"context"
	"errors"
	"fmt"
	"testing"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
)

func TestMatchCancel(t *testing.T) {
	tests := []struct {
		name string
		id   uint64
		c    *adapterv1.Cancel
		want bool
	}{
		{name: "empty", id: 1, c: &adapterv1.Cancel{}},
		{name: "op id match", id: 4, c: &adapterv1.Cancel{Target: &adapterv1.Cancel_OpId{OpId: 4}}, want: true},
		{name: "op id other", id: 5, c: &adapterv1.Cancel{Target: &adapterv1.Cancel_OpId{OpId: 4}}},
		{name: "zero op id", id: 1, c: &adapterv1.Cancel{Target: &adapterv1.Cancel_OpId{}}},
		{name: "zero bound", id: 1, c: &adapterv1.Cancel{Target: &adapterv1.Cancel_UpToOpId{}}},
		{name: "bound below", id: 1, c: &adapterv1.Cancel{Target: &adapterv1.Cancel_UpToOpId{UpToOpId: 9}}, want: true},
		{name: "at bound", id: 9, c: &adapterv1.Cancel{Target: &adapterv1.Cancel_UpToOpId{UpToOpId: 9}}, want: true},
		{name: "past bound", id: 10, c: &adapterv1.Cancel{Target: &adapterv1.Cancel_UpToOpId{UpToOpId: 9}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := matchCancel(tt.id, tt.c); got != tt.want {
				t.Fatalf("matchCancel = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestMaterialize(t *testing.T) {
	op := &adapterv1.Operation{OpId: 3}
	tests := []struct {
		name                string
		out                 *adapterv1.Outcome
		err                 error
		wantSt              adapterv1.OutcomeStatus
		wantMsg             string
		wantD, wantF, wantC int64
	}{
		{name: "nil nil", wantSt: adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR, wantMsg: "nil outcome", wantD: 10, wantF: 10, wantC: 20},
		{name: "nil err", err: errors.New("boom"), wantSt: adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR, wantMsg: "boom", wantD: 10, wantF: 10, wantC: 20},
		{name: "nil cancelled", err: context.Canceled, wantSt: adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED, wantMsg: "context canceled", wantD: 10, wantF: 10, wantC: 20},
		{name: "outcome kept", out: &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK, DispatchTimeUnixNano: 12, FirstByteTimeUnixNano: 14, CompleteTimeUnixNano: 18}, wantSt: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK, wantD: 12, wantF: 14, wantC: 18},
		{name: "nil deadline", err: context.DeadlineExceeded, wantSt: adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT, wantMsg: "context deadline exceeded", wantD: 10, wantF: 10, wantC: 20},
		{name: "outcome deadline", out: &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR}, err: fmt.Errorf("call: %w", context.DeadlineExceeded), wantSt: adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT, wantMsg: "call: context deadline exceeded", wantD: 10, wantF: 10, wantC: 20},
		{name: "outcome cancelled", out: &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK}, err: context.Canceled, wantSt: adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED, wantMsg: "context canceled", wantD: 10, wantF: 10, wantC: 20},
		{name: "message kept", out: &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR, ErrorMessage: "own"}, err: errors.New("other"), wantSt: adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR, wantMsg: "own", wantD: 10, wantF: 10, wantC: 20},
		{name: "unset status nil err is ok", out: &adapterv1.Outcome{DispatchTimeUnixNano: 12, CompleteTimeUnixNano: 18}, wantSt: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK, wantD: 12, wantF: 12, wantC: 18},
		{name: "unset status with err is error", out: &adapterv1.Outcome{}, err: errors.New("boom"), wantSt: adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR, wantMsg: "boom", wantD: 10, wantF: 10, wantC: 20},
		{name: "unset status deadline", out: &adapterv1.Outcome{}, err: context.DeadlineExceeded, wantSt: adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT, wantMsg: "context deadline exceeded", wantD: 10, wantF: 10, wantC: 20},
		{name: "first clamps to completed", out: &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK, DispatchTimeUnixNano: 30, CompleteTimeUnixNano: 25}, wantSt: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK, wantD: 30, wantF: 25, wantC: 25},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := materialize(op, 10, 20, tt.out, tt.err)
			if got.GetOpId() != 3 || got.GetStatus() != tt.wantSt || got.GetErrorMessage() != tt.wantMsg {
				t.Fatalf("got id=%d %s %q", got.GetOpId(), got.GetStatus(), got.GetErrorMessage())
			}
			if got.GetDispatchTimeUnixNano() != tt.wantD || got.GetFirstByteTimeUnixNano() != tt.wantF || got.GetCompleteTimeUnixNano() != tt.wantC {
				t.Fatalf("stamps d=%d f=%d c=%d", got.GetDispatchTimeUnixNano(), got.GetFirstByteTimeUnixNano(), got.GetCompleteTimeUnixNano())
			}
		})
	}
}
