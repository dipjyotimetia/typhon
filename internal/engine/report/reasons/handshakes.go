package reasons

import (
	"cmp"
	"fmt"
	"strings"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/adapters/connobs"
	"github.com/dipjyotimetia/typhon/internal/engine/report/humanize"
)

// What a full TLS handshake costs the client where it was not measured, in
// nanoseconds of CPU: 0.4 ms with tls.keyExchange: X25519 and 1.1 ms with Go's
// default, on a 2.1 GHz Xeon core with a two-certificate ECDSA chain.
const (
	handshakeCPULow  = 400_000
	handshakeCPUHigh = 1_100_000
)

// handshakeHint says that new TLS connections are what the generator's CPU
// went to, and what to do about it; "" when they took less than half of it.
// The HTTP adapter measures what they took. For the others, and evidence
// without the measurement, it is an estimate, and says so, or nothing.
func handshakeHint(c map[string]uint64, plan *planv1.Plan) string {
	cpu := c["cpu_nanos"]
	var full, spent, unmeasured, most uint64
	adapter := ""
	for k, n := range c {
		a, ok := strings.CutSuffix(k, "."+connobs.Handshakes)
		if !ok {
			continue
		}
		mine := n - min(n, c[a+"."+connobs.Resumed])
		full += mine
		took, measured := c[a+"."+connobs.HandshakeCPU]
		if !measured {
			unmeasured += mine
			took = mine * handshakeCPUHigh
		} else {
			spent += took
		}
		if took > most || took == most && a < adapter {
			adapter, most = a, took
		}
	}
	if cpu == 0 || full == 0 {
		return ""
	}
	made := humanize.Plural(full, "full handshake", "full handshakes")
	if ops := c["ops.total"]; ops > 0 {
		made += " for " + humanize.Plural(ops, "request", "requests")
	}
	secs := func(n uint64) float64 { return float64(n) / 1e9 }
	low, high := min(spent+unmeasured*handshakeCPULow, cpu), min(spent+unmeasured*handshakeCPUHigh, cpu)
	switch {
	case 2*spent >= cpu:
		return fmt.Sprintf("New TLS connections took most of this generator's CPU: %s, %.1f s of its %.1f s of CPU (%s, measured). ",
			made, secs(spent), secs(cpu), humanize.Pct(float64(min(spent, cpu))/float64(cpu))) + handshakeRemedies(adapter, plan)
	case unmeasured > 0 && 2*high >= cpu:
		return fmt.Sprintf("New TLS connections may have taken much of this generator's CPU: it made %s, which typically cost 0.4 to 1.1 ms each: "+
			"%.1f to %.1f s of its %.1f s of CPU (an estimate: this evidence does not have what they took). ",
			made, secs(low), secs(high), secs(cpu)) + handshakeRemedies(adapter, plan)
	}
	return ""
}

// handshakeRemedies are the ways to spend less on the adapter's new TLS
// connections that the plan does not use yet.
func handshakeRemedies(adapter string, plan *planv1.Plan) string {
	const (
		reuse  = "reuse them (connectionMode: shared, several requests per journey)"
		resume = "resume sessions (tls.sessionResumption: shared)"
		cheap  = "offer the key exchanges your real clients do, if those are cheaper than the default (tls.keyExchange)"
		cores  = "If every visitor is new, leave more cores free or spread the load over more workers."
	)
	if plan == nil {
		return "If real clients keep their connections, " + reuse + " or " + resume + ", unless the scenario already does; or " + cheap + ". " + cores
	}
	perUser, resumption, keys := false, "", false
	for _, cp := range plan.GetCapabilities() {
		if cp.GetAdapter() != adapter {
			continue
		}
		for k, v := range cp.GetOptions() {
			switch {
			case k == "connection_mode":
				perUser = v == "per_user"
			case k == "tls.session_resumption":
				resumption = v
			case strings.HasPrefix(k, "tls.") && strings.HasSuffix(k, "session_resumption"):
				resumption = cmp.Or(resumption, v)
			case strings.HasPrefix(k, "tls.") && strings.HasSuffix(k, "key_exchange"):
				keys = true
			}
		}
	}
	var out, try []string
	pooled := adapter == "http" && !perUser
	switch {
	case pooled:
		out = append(out, "Connections are shared and kept open already, so the target or a proxy closes them: check its keep-alive settings.")
	case adapter == "http":
		try = append(try, reuse)
	default:
		try = append(try, "send several requests per connection")
	}
	switch {
	case resumption == "off":
		try = append(try, "let sessions resume (the scenario sets tls.sessionResumption: off)")
	case resumption != "shared" && !pooled:
		try = append(try, resume)
	}
	if len(try) > 0 {
		out = append(out, "If real clients keep their connections or sessions, "+strings.Join(try, " or ")+".")
	}
	if !keys {
		out = append(out, "Or "+cheap+".")
	}
	return strings.Join(append(out, cores), " ")
}
