package capacity

import (
	"context"
	"strings"
	"testing"
	"time"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
)

// ExecuteProbe lifts the 10,000-arrival safety cap (AutoHighLoad) from
// the total over all scenarios, as run.Execute counts it: two scenarios at
// 300/s over 20s are 6,000 each but 12,000 in all. The context is
// cancelled so a probe that does start ends at once.
func TestExecuteProbeLiftsCapForAllScenarios(t *testing.T) {
	plan := &planv1.Plan{
		Header: &planv1.Header{Name: "p"},
		Scenarios: []*planv1.Scenario{
			{WorkloadModel: "constant:1/s", OverloadPolicy: planv1.OverloadPolicy_OVERLOAD_POLICY_DROP},
			{WorkloadModel: "constant:1/s", OverloadPolicy: planv1.OverloadPolicy_OVERLOAD_POLICY_DROP},
		},
	}
	window := 20 * time.Second
	if n := Arrivals(300, window); n > 10000 {
		t.Fatalf("setup: per-scenario arrivals %d should stay under the cap", n)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	probe := ExecuteProbe(plan, run.Config{OutDir: t.TempDir()}, window)
	_, detail := probe(ctx, 300)
	if strings.Contains(detail, "safety cap") {
		t.Fatalf("ExecuteProbe auto-allows high load, yet a 2-scenario probe at 300/s x 20s (12,000 arrivals in all) was refused: %s", detail)
	}
}

func TestProbeArrivalsCountsSelectedScenarios(t *testing.T) {
	plan := &planv1.Plan{Scenarios: []*planv1.Scenario{{}, {}, {}}}
	if got := ProbeArrivals(plan, nil, 300, 20*time.Second); got != 18000 {
		t.Errorf("3 scenarios at 300/s x 20s = %d arrivals, want 18000", got)
	}
	if got := ProbeArrivals(plan, []uint32{1}, 300, 20*time.Second); got != 6000 {
		t.Errorf("1 selected scenario at 300/s x 20s = %d arrivals, want 6000", got)
	}
}
