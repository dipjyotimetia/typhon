package mockserver

import (
	"testing"
	"time"
)

// A run finishes after its drawn time; then its id starts again, and a
// finished workflow takes no signal. A running id is refused.
func TestWorkflowsFinish(t *testing.T) {
	tm := newTemporal(&Workflows{RunTime: Latency{Kind: "fixed", Fixed: Duration(20 * time.Millisecond)}}, 1)
	w, ok := tm.start("wf-1", "Order")
	if !ok {
		t.Fatal("start refused")
	}
	run1 := w.RunID
	if _, ok := tm.start("wf-1", "Order"); ok {
		t.Fatal("a running id started twice")
	}
	if got, _ := tm.get("wf-1"); got.Status != "RUNNING" {
		t.Fatalf("status %s", got.Status)
	}
	time.Sleep(25 * time.Millisecond)
	if got, _ := tm.get("wf-1"); got.Status != "COMPLETED" {
		t.Fatalf("after its run time: %s", got.Status)
	}
	if tm.signal("wf-1", "poke") {
		t.Fatal("a finished workflow took a signal")
	}
	w2, ok := tm.start("wf-1", "Order")
	if !ok || w2.RunID == run1 {
		t.Fatalf("restart %v %s", ok, w2.RunID)
	}
	if st := *tm.snapshot(); st != (WorkflowStats{Started: 2, Completed: 1, Open: 1, RejectedDuplicate: 1}) {
		t.Fatalf("%+v", st)
	}
}

// failRate fails runs on a seeded stream; the counts repeat.
func TestWorkflowsFail(t *testing.T) {
	run := func() WorkflowStats {
		tm := newTemporal(&Workflows{RunTime: Latency{Kind: "fixed"}, FailRate: 0.3}, 9)
		for i := range 1000 {
			tm.start("wf-"+string(rune('a'+i%26))+time.Duration(i).String(), "T")
		}
		return *tm.snapshot()
	}
	a, b := run(), run()
	if a != b || a.Started != 1000 || a.Completed+a.Failed != 1000 || a.Failed < 240 || a.Failed > 360 {
		t.Fatalf("%+v vs %+v", a, b)
	}
}

// Without the section a workflow runs until a complete signal, as before.
func TestWorkflowsRunForeverByDefault(t *testing.T) {
	tm := newTemporal(nil, 1)
	tm.start("w", "T")
	if _, ok := tm.start("w", "T"); ok {
		t.Fatal("restarted a running workflow")
	}
	if !tm.signal("w", "complete") {
		t.Fatal("signal refused")
	}
	if _, ok := tm.start("w", "T"); !ok {
		t.Fatal("a completed workflow did not restart")
	}
}
