package cli

import (
	"bytes"
	"context"
	"testing"

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/controller"
	"github.com/spf13/cobra"
)

// fakeRuns answers GetRun from a list of summaries, the last one repeated.
type fakeRuns struct{ seq []*workerv0.RunSummary }

func (f *fakeRuns) GetRun(context.Context, *workerv0.GetRunRequest) (*workerv0.RunSummary, error) {
	s := f.seq[0]
	if len(f.seq) > 1 {
		f.seq = f.seq[1:]
	}
	return s, nil
}

// Q5: --wait-admitted against a controller older than the queue, which
// never sets admitted_unix_nano: a run past queued was admitted. A run a
// queueing controller showed queued and that left it unadmitted is not.
func TestWaitForAdmissionOlderController(t *testing.T) {
	cmd := &cobra.Command{}
	cmd.SetOut(&bytes.Buffer{})
	old := &fakeRuns{seq: []*workerv0.RunSummary{{RunId: "r", Phase: string(controller.PhaseValidated)}}}
	if err := waitForAdmission(t.Context(), cmd, old, "r", false); err != nil {
		t.Fatalf("older controller: %v", err)
	}
	left := &fakeRuns{seq: []*workerv0.RunSummary{{RunId: "r", Phase: string(controller.PhaseAborted)}}}
	if err := waitForAdmission(t.Context(), cmd, left, "r", true); err == nil {
		t.Fatal("a run that left the queue unadmitted was taken as admitted")
	}
	admitted := &fakeRuns{seq: []*workerv0.RunSummary{{RunId: "r", Phase: string(controller.PhaseValidated), AdmittedUnixNano: 1}}}
	if err := waitForAdmission(t.Context(), cmd, admitted, "r", true); err != nil {
		t.Fatalf("admitted: %v", err)
	}
}
