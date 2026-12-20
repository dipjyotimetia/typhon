package run

import (
	"testing"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/extadapter"
)

// A sidecar's get or delete op does not reach the HTTP adapter, so its
// step is not declared with a phantom status="200" series.
func TestSidecarIDs(t *testing.T) {
	plan := &planv1.Plan{Capabilities: []*planv1.Capability{
		{Adapter: "http"},
		{Adapter: "redis", Options: map[string]string{extadapter.KeySocket: "/tmp/x.sock"}},
	}}
	ids := sidecarIDs(plan)
	if !ids[1] || ids[0] {
		t.Fatalf("sidecar ids %v, want only 1", ids)
	}
	if sidecarIDs(&planv1.Plan{}) != nil {
		t.Fatal("a plan without sidecars has none")
	}
}
