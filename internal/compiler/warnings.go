package compiler

import (
	"fmt"
	"net/url"
	"strings"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/extadapter"
)

// Warnings are findings in a compiled plan that do not stop it from running
// but are likely not what the author meant. Callers print them; they are
// not diagnostics, so Compile still succeeds.
//
// closed:N is a fixed batch: all N arrivals are intended at the start of the
// run, a burst at t=0, and none after. It is not a closed loop. For N users
// that repeat the journey, write users: {count: N} instead.
func Warnings(plan *planv1.Plan) []string {
	var out []string
	for i, sc := range plan.GetScenarios() {
		model := sc.GetWorkloadModel()
		body, _, _ := strings.Cut(model, ",")
		if n, ok := strings.CutPrefix(body, "closed:"); ok {
			out = append(out, fmt.Sprintf(
				"scenario %d: workload %s sends all %s arrivals at once at the start of the run (a burst at t=0), not a closed loop; use users: {count: %s} for users that repeat the journey",
				i, model, n, n))
		}
	}
	for _, c := range plan.GetCapabilities() {
		if extadapter.IsSidecar(c) || c.GetAdapter() != "http" {
			continue
		}
		if u, err := url.Parse(c.GetOptions()["proxy"]); err == nil && u.User != nil {
			if _, has := u.User.Password(); has {
				out = append(out, "adapters.http.proxy holds a password, which the plan and the run's evidence keep readable; give the whole URL as a secret: proxy: secret://env/NAME")
			}
		}
	}
	return out
}
