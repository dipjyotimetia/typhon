package interp

import (
	"testing"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// TestErrorClassFromStatus pins the error class of an outcome with no
// class of its own: the status token, which names the failure counter. A
// renamed enum value must not rename the counter.
func TestErrorClassFromStatus(t *testing.T) {
	for st, want := range map[adapterv1.OutcomeStatus]string{
		adapterv1.OutcomeStatus_OUTCOME_STATUS_OK:              "",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_UNSPECIFIED:     port.StatusUnspecifiedClass,
		adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR:           "error",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT:         "timeout",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED:       "cancelled",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED:        "rejected",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_GENERATOR_FAULT: "generator_fault",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_ADAPTER_FAULT:   "adapter_fault",
	} {
		if got := errorClass(&adapterv1.Outcome{Status: st}); got != want {
			t.Errorf("errorClass(%s) = %q, want %q", st, got, want)
		}
	}
	if got := errorClass(&adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR, ErrorClass: "http_5xx"}); got != "http_5xx" {
		t.Errorf("adapter class not kept: %q", got)
	}
	// No status is classed status_unspecified even when the adapter set a
	// class, as the host classes it.
	if got := errorClass(&adapterv1.Outcome{ErrorClass: "http_5xx"}); got != port.StatusUnspecifiedClass {
		t.Errorf("unspecified status with a class: %q, want %q", got, port.StatusUnspecifiedClass)
	}
}
