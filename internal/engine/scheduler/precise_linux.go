//go:build linux

package scheduler

import (
	"runtime"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// prSetTimerSlack is prctl's PR_SET_TIMERSLACK.
const prSetTimerSlack = 29

// preciseTimingThread locks the calling goroutine to its OS thread and
// sets that thread's timer slack to 1 ns, so nanosleep wakes within tens
// of microseconds instead of the default 50 us slack. It also asks the
// kernel for short turns on the CPU (shortTurns). The returned func restores
// the defaults and unlocks the thread.
func preciseTimingThread() func() {
	runtime.LockOSThread()
	longTurns := shortTurns()
	_, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, prSetTimerSlack, 1, 0)
	return func() {
		longTurns()
		if errno == 0 {
			// 0 restores the thread's default slack.
			_, _, _ = syscall.RawSyscall(syscall.SYS_PRCTL, prSetTimerSlack, 0, 0)
		}
		runtime.UnlockOSThread()
	}
}

// timingSlice is the turn shortTurns asks for, the kernel's shortest: an
// arrival's work takes a few microseconds.
const timingSlice = 100 * time.Microsecond

// shortTurns gives the calling thread a scheduling slice of timingSlice.
// Linux (6.12 and later) runs a waking thread at once in place of one with
// longer turns, where it would otherwise finish that one's turn of 3 ms or
// more: with every CPU busy, on TLS handshakes for example, each arrival
// that had to wait was that late. The thread gets no larger share of the
// CPU, and no privilege is needed. An older kernel ignores the slice. The
// returned func restores the default.
func shortTurns() func() {
	attr, err := unix.SchedGetAttr(0, 0)
	if err != nil || attr.Policy != unix.SCHED_NORMAL {
		return func() {} // an operator's real-time policy is better still
	}
	attr.Runtime = uint64(timingSlice)
	if unix.SchedSetAttr(0, attr, 0) != nil {
		return func() {}
	}
	return func() {
		attr.Runtime = 0 // the kernel's own
		_ = unix.SchedSetAttr(0, attr, 0)
	}
}

// preciseSleep blocks the thread for d with nanosleep, which, unlike a Go
// timer, is not rounded to the runtime's millisecond poll granularity.
func preciseSleep(d time.Duration) {
	ts := syscall.NsecToTimespec(int64(d))
	_ = syscall.Nanosleep(&ts, nil)
}
