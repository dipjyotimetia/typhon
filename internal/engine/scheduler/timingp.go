package scheduler

import (
	"os"
	"runtime"
	"strings"
	"sync"
)

// timingP holds GOMAXPROCS one P above the process's setting for each
// timing thread that is running.
//
// The timing thread sleeps between arrivals in a syscall, which gives its
// P up. When it wakes it needs a P again, and if the executors hold every
// P it waits in the runtime's global run queue until one of them yields,
// so the next arrivals go out late. Under load the runtime takes the P of
// a thread in a syscall within about 20 µs whenever no P is idle, so that
// happened on most sleeps once the executors kept every P busy, well
// before the CPU ran out. Measured against the reference server (2 ms):
// on 1 core at 6,500 req/s, scheduler lag p99 was 19 ms (invalid) in 1 of
// 3 runs and 0.7-0.9 ms in the others, and with the extra P 0.1-0.3 ms in
// 3 of 3, with slightly less CPU; on 2 cores at 10,000 req/s, 0.11-0.47
// ms against 0.06-0.31 ms, queue wait p99 about halved, for about 10%
// more CPU. Where the CPU itself runs out (2 cores at 15,000 req/s) it
// does not help.
//
// Also measured, and not adopted: holding the P through the sleep with a
// raw syscall (no better, and less steady: the runtime preempts a
// goroutine that never yields, and executors it readied wait on its P), a
// SCHED_FIFO timing thread (3 of 3 runs invalid: it takes the core from
// the threads it hands arrivals to), a 100 µs EEVDF slice (2 of 3
// invalid) and a 100 µs final spin instead of 30 µs (CPU it takes from
// the executors).
var timingP struct {
	mu sync.Mutex
	// active counts running timing threads; base is GOMAXPROCS before the
	// first of them raised it.
	active, base int
	// auto is whether base was the runtime's default, which follows CPU
	// affinity and the cgroup quota while the process runs (Go 1.25+).
	// Setting GOMAXPROCS explicitly turns that off for good, so the last
	// release goes back to the default rather than to base as a number.
	auto bool
}

// reserveTimingP raises GOMAXPROCS by one for the caller's timing thread
// and returns the func that gives it back. The last release restores the
// setting seen before the first reservation: the runtime's default, still
// automatic, when it was the default; else the value.
func reserveTimingP() (release func()) {
	timingP.mu.Lock()
	if timingP.active == 0 {
		timingP.base = runtime.GOMAXPROCS(0)
		timingP.auto = isDefaultGOMAXPROCS(timingP.base)
	}
	timingP.active++
	runtime.GOMAXPROCS(timingP.base + timingP.active)
	timingP.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			timingP.mu.Lock()
			defer timingP.mu.Unlock()
			timingP.active--
			if timingP.active == 0 && timingP.auto {
				runtime.SetDefaultGOMAXPROCS()
				return
			}
			runtime.GOMAXPROCS(timingP.base + timingP.active)
		})
	}
}

// isDefaultGOMAXPROCS reports whether cur, the process's GOMAXPROCS, is
// the runtime's default: the GOMAXPROCS environment variable is unset
// (a typhon local worker gets it set, and SetDefaultGOMAXPROCS ignores
// it) and the default is cur, so nothing in the process set another
// value. Checking means setting the default; a cur that differs is put
// back at once.
func isDefaultGOMAXPROCS(cur int) bool {
	if strings.TrimSpace(os.Getenv("GOMAXPROCS")) != "" {
		return false
	}
	runtime.SetDefaultGOMAXPROCS()
	if runtime.GOMAXPROCS(0) == cur {
		return true
	}
	runtime.GOMAXPROCS(cur)
	return false
}
