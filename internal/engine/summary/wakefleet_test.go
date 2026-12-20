package summary

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/dipjyotimetia/typhon/internal/engine/report/reasons"
)

// A fleet's wake-delay warning names the worst worker, from fleet.json's
// per_worker wake_delay_p99_nano, not the merged series.
func TestFleetWakeDelayWarningReadsWorstWorker(t *testing.T) {
	dir := t.TempDir()
	fleet := `{"per_worker":{"w1":{"uploaded":true,"wake_delay_p99_nano":300000},"w2":{"uploaded":true,"wake_delay_p99_nano":9000000}}}`
	if err := os.WriteFile(filepath.Join(dir, "fleet.json"), []byte(fleet), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "counters.json"), []byte(`{}`), 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := FromEvidenceDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range s.Reasons {
		if r.Kind == reasons.KindWakeDelay {
			if r.Subject != "worker:w2:p99_wake_delay" || r.Observed == nil || *r.Observed != 9_000_000 {
				t.Fatalf("wake delay reason %+v", r)
			}
			return
		}
	}
	t.Fatalf("no wake delay warning: %+v", s.Reasons)
}
