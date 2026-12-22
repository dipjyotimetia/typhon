//go:build linux

package scheduler

import (
	"runtime"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// The timing thread asks for short turns, keeps its policy and nice value,
// and gives the turns back.
func TestTimingThreadTakesShortTurns(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	before, err := unix.SchedGetAttr(0, 0)
	if err != nil {
		t.Skip("no sched_getattr:", err)
	}
	restore := preciseTimingThread()
	during, err := unix.SchedGetAttr(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if during.Policy != before.Policy || during.Nice != before.Nice {
		t.Errorf("policy %d nice %d, was %d and %d", during.Policy, during.Nice, before.Policy, before.Nice)
	}
	// A kernel before 6.12 reports no slice for a normal thread.
	if before.Runtime != 0 && time.Duration(during.Runtime) != timingSlice {
		t.Errorf("slice %s, want %s", time.Duration(during.Runtime), timingSlice)
	}
	restore()
	after, err := unix.SchedGetAttr(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if after.Runtime != before.Runtime || after.Nice != before.Nice {
		t.Errorf("left with slice %s, nice %d; had %s and %d", time.Duration(after.Runtime), after.Nice, time.Duration(before.Runtime), before.Nice)
	}
}
