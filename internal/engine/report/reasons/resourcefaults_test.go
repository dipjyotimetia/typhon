package reasons

import (
	"strings"
	"testing"

	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// Running out of open files or ports says the requests were not sent, not
// whose fault it was: a target that stops answering holds connections open
// until the generator has none left. The reason must not clear the target,
// and points at it when the generator's own timing was healthy.
func TestResourceFaultsDoNotClearTheTarget(t *testing.T) {
	const slow = "so slow or missing answers may have held the connections open"
	rec := func(sig string, observed, limit float64) evidencev1.ValidityRecord {
		return evidencev1.ValidityRecord{Signal: sig, Observed: observed, Limit: limit, Comparison: "lte", Passed: observed <= limit}
	}
	for name, c := range map[string]struct {
		others []evidencev1.ValidityRecord
		target bool
	}{
		"healthy timing": {[]evidencev1.ValidityRecord{
			rec("p99_queue_wait", 1_240_000, 5_000_000), rec("p99_scheduler_lag", 690_000, 2_000_000), rec("p99_wake_delay", 630_000, 5_000_000)}, true},
		"closed loop, no lag samples": {[]evidencev1.ValidityRecord{
			rec("p99_queue_wait", 0, 5_000_000), rec("p99_scheduler_lag", 0, 2_000_000), rec("p99_wake_delay", 630_000, 5_000_000)}, true},
		"overloaded generator": {[]evidencev1.ValidityRecord{
			rec("p99_queue_wait", 816_000_000, 5_000_000), rec("p99_scheduler_lag", 1_879_000_000, 2_000_000), rec("p99_wake_delay", 1_332_000_000, 5_000_000)}, false},
		"one timing gate failed": {[]evidencev1.ValidityRecord{
			rec("p99_scheduler_lag", 690_000, 2_000_000), rec("p99_wake_delay", 57_000_000, 5_000_000)}, false},
		"one fleet worker overloaded": {[]evidencev1.ValidityRecord{
			rec("p99_wake_delay", 630_000, 5_000_000), rec("worker:w-1:p99_wake_delay", 57_000_000, 5_000_000)}, false},
		"timing not measured": {[]evidencev1.ValidityRecord{
			rec("p99_scheduler_lag", 0, 2_000_000), rec("p99_wake_delay", verdict.NotMeasuredValue, 5_000_000)}, false},
		"timing gates off": {nil, false},
	} {
		var got string
		for _, r := range Compute(Input{ExitCode: 2, Validity: append(c.others, rec(verdict.GeneratorResourceFaults, 10024, 0))}) {
			if r.Subject == verdict.GeneratorResourceFaults {
				got = r.Message
			}
		}
		if !strings.Contains(got, "ran out of open files or local ports") || !strings.Contains(got, "ulimit -n") {
			t.Errorf("%s: the cause and the remedy must stay: %s", name, got)
		}
		if strings.Contains(got, "not because the target failed") {
			t.Errorf("%s: clears the target: %s", name, got)
		}
		if strings.Contains(got, slow) != c.target {
			t.Errorf("%s: points at the target = %v, want %v: %s", name, !c.target, c.target, got)
		}
	}
}
