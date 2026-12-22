package reasons

import (
	"strings"
	"testing"

	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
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
	p12 := map[string]uint64{"http.tls_handshakes": 14400, "ops.total": 14400, "cpu_nanos": 21_450_000_000, "http.tls_cpu_nanos": 14_300_000_000}
	got := run(cpu, p12)
	if strings.Count(got, say) != 1 || !strings.Contains(got, "14,400 full handshakes for 14,400 requests") || !strings.Contains(got, "14.3 s of its 21.4 s of CPU (66.7%, measured)") {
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
		// tls.keyExchange: X25519, 0.4 ms each: the CPU went elsewhere.
		"cheap handshakes": {"http.tls_handshakes": 14400, "ops.total": 14400, "cpu_nanos": 21_450_000_000, "http.tls_cpu_nanos": 5_760_000_000},
	} {
		if got := run(cpu, c); strings.Contains(got, say) {
			t.Errorf("%s: %s", name, got)
		}
	}
	if got := run([]string{"adapter_backpressure_time_fraction"}, p12); strings.Contains(got, say) {
		t.Errorf("not a CPU signal: %s", got)
	}
}

// Evidence from before handshakes were timed, and adapters that do not time
// theirs, get an estimate that says so, or nothing.
func TestHandshakesNotMeasured(t *testing.T) {
	for name, c := range map[string]struct {
		counters map[string]uint64
		want     string
	}{
		"old evidence": {map[string]uint64{"http.tls_handshakes": 14400, "ops.total": 14400, "cpu_nanos": 21_450_000_000},
			"may have taken much of this generator's CPU: it made 14,400 full handshakes for 14,400 requests, which typically cost 0.4 to 1.1 ms each: 5.8 to 15.8 s of its 21.4 s of CPU"},
		"gRPC beside HTTP": {map[string]uint64{"http.tls_handshakes": 100, "http.tls_cpu_nanos": 100_000_000, "grpc.tls_handshakes": 9000, "cpu_nanos": 10_000_000_000},
			"3.7 to 10.0 s of its 10.0 s of CPU"},
		"too few to matter": {map[string]uint64{"grpc.tls_handshakes": 1000, "cpu_nanos": 10_000_000_000}, ""},
	} {
		got := handshakeHint(c.counters, nil)
		if c.want == "" && got != "" || !strings.Contains(got, c.want) || strings.Contains(got, "took most") {
			t.Errorf("%s: %q", name, got)
		}
	}
}

// A remedy the plan already uses is not suggested.
func TestHandshakeRemedies(t *testing.T) {
	const (
		shared, resume, cheap = "connectionMode: shared", "tls.sessionResumption: shared", "tls.keyExchange"
		closes, cores         = "the target or a proxy closes them", "more cores"
	)
	c := map[string]uint64{"http.tls_handshakes": 14400, "ops.total": 14400, "cpu_nanos": 21_450_000_000, "http.tls_cpu_nanos": 14_300_000_000}
	for name, tc := range map[string]struct {
		options   map[string]string
		want, not []string
	}{
		"per user": {map[string]string{"connection_mode": "per_user"}, []string{shared, resume, cheap, cores}, []string{closes}},
		"per user, all in use": {map[string]string{"connection_mode": "per_user", "tls.session_resumption": "shared", "tls.key_exchange": "X25519"},
			[]string{shared, cores}, []string{resume, cheap}},
		"key exchange per host": {map[string]string{"connection_mode": "per_user", "tls.hosts.a.example.key_exchange": "X25519"}, []string{resume}, []string{cheap}},
		"shared pools":          {nil, []string{closes, cheap, cores}, []string{shared, resume}},
		"shared, no resumption": {map[string]string{"tls.session_resumption": "off"}, []string{closes, "tls.sessionResumption: off"}, []string{shared}},
	} {
		plan := &planv1.Plan{Capabilities: []*planv1.Capability{{Adapter: "http", Options: tc.options}}}
		got := handshakeHint(c, plan)
		for _, w := range tc.want {
			if !strings.Contains(got, w) {
				t.Errorf("%s: lacks %q: %s", name, w, got)
			}
		}
		for _, w := range tc.not {
			if strings.Contains(got, w) {
				t.Errorf("%s: suggests %q: %s", name, w, got)
			}
		}
	}
	// Without the plan what is in use is not known.
	if got := handshakeHint(c, nil); !strings.Contains(got, "unless the scenario already does") {
		t.Errorf("no plan: %s", got)
	}
}
