package reasons

import (
	"strings"
	"testing"

	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
)

// A run whose CPU went to new TLS connections is told so, once, with the
// remedy; one that merely made some handshakes is not.
func TestHandshakesNamedWhenTheyDominate(t *testing.T) {
	const say = "New TLS connections took most of this generator's CPU"
	run := func(sigs []string, c map[string]uint64) string {
		in := Input{ExitCode: 2, Counters: c}
		for _, s := range sigs {
			in.Validity = append(in.Validity, evidencev1.ValidityRecord{Signal: s, Observed: 18_000_000, Limit: 5_000_000, Comparison: "lte"})
		}
		var b strings.Builder
		for _, r := range Compute(in) {
			b.WriteString(r.Message + "\n")
		}
		return b.String()
	}
	cpu := []string{"p99_queue_wait", "p99_scheduler_lag", "p99_wake_delay"}
	p12 := map[string]uint64{"http.tls_handshakes": 14400, "ops.total": 14400, "cpu_nanos": 21_450_000_000}
	got := run(cpu, p12)
	if strings.Count(got, say) != 1 || !strings.Contains(got, "14,400 full handshakes for 14,400 requests") || !strings.Contains(got, "21.4 s of CPU") {
		t.Errorf("got %s", got)
	}
	if got := run([]string{"w-1:p99_queue_wait"}, p12); !strings.Contains(got, say) {
		t.Errorf("a worker's own signal: %s", got)
	}
	for name, c := range map[string]map[string]uint64{
		"few handshakes":    {"http.tls_handshakes": 40, "ops.total": 72000, "cpu_nanos": 15_000_000_000},
		"resumed":           {"http.tls_handshakes": 14400, "http.tls_resumed": 14390, "cpu_nanos": 9_000_000_000},
		"no CPU measured":   {"http.tls_handshakes": 14400},
		"no TLS connection": {"cpu_nanos": 9_000_000_000},
	} {
		if got := run(cpu, c); strings.Contains(got, say) {
			t.Errorf("%s: %s", name, got)
		}
	}
	if got := run([]string{"adapter_backpressure_time_fraction"}, p12); strings.Contains(got, say) {
		t.Errorf("not a CPU signal: %s", got)
	}
}
