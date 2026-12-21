package reasons

import (
	"strings"
	"testing"

	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
)

// Backpressure is the adapter's window being full, usually a slow target:
// the reason must not blame the generator.
func TestBackpressureReasonNamesTheTarget(t *testing.T) {
	rs := Compute(Input{ExitCode: 2, Validity: []evidencev1.ValidityRecord{{
		Signal: "adapter_backpressure_time_fraction", Observed: 0.543, Limit: 0.01, Comparison: "lte",
	}}})
	if len(rs) == 0 {
		t.Fatal("no reason")
	}
	msg := rs[0].Message
	if strings.Contains(msg, "generator did not deliver") {
		t.Fatalf("blames the generator: %s", msg)
	}
	for _, want := range []string{"credit window", "broker quota", "keeps its credit until it finishes"} {
		if !strings.Contains(msg, want) {
			t.Errorf("message lacks %q: %s", want, msg)
		}
	}
}
