package run

import (
	"testing"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/record"
)

// Only a late success is new information: the work was done after the host
// answered TIMEOUT (or CANCELLED). It is counted run-wide and per adapter.
func TestNoteLateOutcomeCountsLateSuccess(t *testing.T) {
	rec := record.New()
	ok := &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK}
	noteLateOutcome(rec, "kafka", ok, true)
	noteLateOutcome(rec, "kafka", ok, true)
	noteLateOutcome(rec, "kafka", ok, false)
	noteLateOutcome(rec, "kafka", &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT}, true)
	noteLateOutcome(rec, "kafka", &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED}, false)
	c := rec.Counters()
	for k, want := range map[string]uint64{
		CompletedAfterTimeoutKey:            2,
		CompletedAfterTimeoutKey + ".kafka": 2,
		CompletedAfterCancelKey:             1,
		CompletedAfterCancelKey + ".kafka":  1,
	} {
		if c[k] != want {
			t.Errorf("%s = %d, want %d", k, c[k], want)
		}
	}
}
