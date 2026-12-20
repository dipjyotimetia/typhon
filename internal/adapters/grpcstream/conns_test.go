package grpcstream

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
)

// Streams of different sessions spread over conns_per_target connections
// (default 4) instead of one shared connection; a session keeps its own.
func TestConnsPerTarget(t *testing.T) {
	addr := startSlowEcho(t)
	for _, tc := range []struct {
		config map[string]string
		want   int
	}{{nil, defaultConnsPerTarget}, {map[string]string{"conns_per_target": "1"}, 1}} {
		a := New()
		if err := a.Prepare(t.Context(), nil, tc.config); err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(map[string]any{"target": addr, "method": "/slow.Echo/Talk", "messages": []string{"a"}})
		for i := range 32 {
			out, err := a.Execute(t.Context(), fmt.Sprintf("s-%d", i), &adapterv1.Operation{OpId: 1, Kind: "bidi", Payload: raw})
			if err != nil || out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
				t.Fatalf("out %v err %v", out, err)
			}
		}
		a.mu.Lock()
		got := len(a.conns)
		a.mu.Unlock()
		if got != tc.want {
			t.Fatalf("config %v: %d connections for 32 sessions, want %d", tc.config, got, tc.want)
		}
		_ = a.Shutdown(context.Background())
	}
	if err := New().Prepare(t.Context(), nil, map[string]string{"conns_per_target": "0"}); err == nil {
		t.Fatal("conns_per_target 0 accepted")
	}
}
