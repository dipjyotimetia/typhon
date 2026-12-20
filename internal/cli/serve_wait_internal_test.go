package cli

import (
	"bytes"
	"context"
	"testing"

	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/internal/pbtime"
	"github.com/spf13/cobra"
)

// fakeRuns answers GetRun from a list of summaries, the last one repeated.
type fakeRuns struct{ seq []*workerv1.RunSummary }

func (f *fakeRuns) GetRun(context.Context, *workerv1.GetRunRequest) (*workerv1.GetRunResponse, error) {
	s := f.seq[0]
	if len(f.seq) > 1 {
		f.seq = f.seq[1:]
	}
	return &workerv1.GetRunResponse{Run: s}, nil
}

// Q5: --wait-admitted for a run never seen queued and without
// admit_time: a run past queued was admitted. A run shown queued that
// left the queue unadmitted is not.
func TestWaitForAdmissionNeverQueued(t *testing.T) {
	cmd := &cobra.Command{}
	cmd.SetOut(&bytes.Buffer{})
	old := &fakeRuns{seq: []*workerv1.RunSummary{{RunId: "r", Phase: workerv1.RunPhase_RUN_PHASE_VALIDATED}}}
	if err := waitForAdmission(t.Context(), cmd, old, "r", false); err != nil {
		t.Fatalf("never queued: %v", err)
	}
	left := &fakeRuns{seq: []*workerv1.RunSummary{{RunId: "r", Phase: workerv1.RunPhase_RUN_PHASE_ABORTED}}}
	if err := waitForAdmission(t.Context(), cmd, left, "r", true); err == nil {
		t.Fatal("a run that left the queue unadmitted was taken as admitted")
	}
	admitted := &fakeRuns{seq: []*workerv1.RunSummary{{RunId: "r", Phase: workerv1.RunPhase_RUN_PHASE_VALIDATED, AdmitTime: pbtime.Timestamp(1)}}}
	if err := waitForAdmission(t.Context(), cmd, admitted, "r", true); err != nil {
		t.Fatalf("admitted: %v", err)
	}
}
