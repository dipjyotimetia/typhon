package interp

import (
	"testing"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
)

// Only an answer settles a request that got none; an op that never left or
// expects no reply says nothing.
func TestNoteAnswer(t *testing.T) {
	const (
		ok      = adapterv1.OutcomeStatus_OUTCOME_STATUS_OK
		failed  = adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR
		timeout = adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT
	)
	for _, tc := range []struct {
		name          string
		op            planv1.Opcode
		kind          string
		status        adapterv1.OutcomeStatus
		class         string
		before, after bool // Unanswered after a false, after a true
	}{
		{"answered", planv1.Opcode_OPCODE_OP, "get", ok, "", false, false},
		{"an error status is an answer", planv1.Opcode_OPCODE_OP, "get", failed, opmeta.ClassHTTPStatus, false, false},
		{"timeout", planv1.Opcode_OPCODE_OP, "get", timeout, opmeta.ClassTimeout, true, true},
		{"a sidecar's own timeout class", planv1.Opcode_OPCODE_OP, "x", timeout, "db_timeout", true, true},
		{"refused or reset", planv1.Opcode_OPCODE_OP, "get", failed, opmeta.ClassTransport, true, true},
		{"grpc unavailable", planv1.Opcode_OPCODE_OP, "unary", failed, opmeta.ClassUnavailable, true, true},
		{"never sent", planv1.Opcode_OPCODE_OP, "get", failed, opmeta.ClassRejected, false, true},
		{"generator fault", planv1.Opcode_OPCODE_OP, "get", failed, opmeta.ClassGeneratorFault, false, true},
		{"ws_send", planv1.Opcode_OPCODE_OP, "ws_send", ok, "", false, true},
		{"stream send", planv1.Opcode_OPCODE_STREAM_SEND, "", ok, "", false, true},
	} {
		for before, want := range map[bool]bool{false: tc.before, true: tc.after} {
			s := &Session{unanswered: before}
			s.noteAnswer(&planv1.Step{Opcode: tc.op, Kind: tc.kind}, &adapterv1.Outcome{Status: tc.status, ErrorClass: tc.class})
			if s.unanswered != want {
				t.Errorf("%s, unanswered %v before: %v, want %v", tc.name, before, s.unanswered, want)
			}
		}
	}
}
