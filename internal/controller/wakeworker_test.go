package controller

import (
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// A worker's own wake delay p99 is taken at upload, for fleet.json's
// per_worker and the warning that names the worst worker.
func TestInspectBundleKeepsWorkersWakeDelay(t *testing.T) {
	body := fakeBundle{
		counters: map[string]uint64{"ops.total": 1},
		latency:  map[string]int64{verdict.WakeDelaySeries: int64(7 * time.Millisecond)},
	}.zip(t)
	b, err := inspectBundle(body)
	if err != nil {
		t.Fatal(err)
	}
	if b.wakeP99Nano < int64(6*time.Millisecond) || b.wakeP99Nano > int64(8*time.Millisecond) {
		t.Fatalf("wake p99 %s, want about 7ms", time.Duration(b.wakeP99Nano))
	}
	m := &Manager{bundles: map[string]storedEvidence{"w1": b}}
	if got := m.perWorkerLocked()["w1"].WakeDelayP99Nano; got != b.wakeP99Nano {
		t.Fatalf("per_worker wake delay %d, want %d", got, b.wakeP99Nano)
	}
}
