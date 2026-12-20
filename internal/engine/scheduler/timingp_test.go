package scheduler

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// A running timing thread holds GOMAXPROCS one above the setting, so it
// has a P to wake to, and the setting is back when the run ends.
func TestRunReservesTimingP(t *testing.T) {
	base := runtime.GOMAXPROCS(0)
	clock := port.NewSystem()
	start := clock.Mono()
	cfg := Config{StartMono: start, EndMono: start + int64(20*time.Millisecond), MaxArrivals: 10, ExecutorCount: 1}
	var during int
	if _, err := Run(context.Background(), planWith("constant:1000/s", "Drop"), cfg, clock, func(d Dispatch) {
		during = runtime.GOMAXPROCS(0)
		d.Done()
	}); err != nil {
		t.Fatal(err)
	}
	if during != base+1 {
		t.Fatalf("GOMAXPROCS during the run = %d, want %d", during, base+1)
	}
	if got := runtime.GOMAXPROCS(0); got != base {
		t.Fatalf("GOMAXPROCS after the run = %d, want %d", got, base)
	}
}

// Overlapping reservations add one P each and the last release restores
// the setting, whatever order they end in.
func TestReserveTimingPNests(t *testing.T) {
	base := runtime.GOMAXPROCS(0)
	a := reserveTimingP()
	b := reserveTimingP()
	if got := runtime.GOMAXPROCS(0); got != base+2 {
		t.Fatalf("two reservations: %d, want %d", got, base+2)
	}
	a()
	a() // a second call is a no-op
	if got := runtime.GOMAXPROCS(0); got != base+1 {
		t.Fatalf("one released: %d, want %d", got, base+1)
	}
	b()
	if got := runtime.GOMAXPROCS(0); got != base {
		t.Fatalf("both released: %d, want %d", got, base)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { reserveTimingP()() })
	}
	wg.Wait()
	if got := runtime.GOMAXPROCS(0); got != base {
		t.Fatalf("after concurrent reservations: %d, want %d", got, base)
	}
}

// Where GOMAXPROCS was set, by the environment (a typhon local worker) or
// in the process, the last release restores that value; where it was the
// runtime's default, it restores the default (still following affinity
// and the cgroup quota), which has the same value.
func TestReserveTimingPRestoresExplicitSetting(t *testing.T) {
	base := runtime.GOMAXPROCS(0)
	auto := isDefaultGOMAXPROCS(base)
	t.Cleanup(func() {
		if auto {
			runtime.SetDefaultGOMAXPROCS()
		} else {
			runtime.GOMAXPROCS(base)
		}
	})
	if base > 1 {
		runtime.GOMAXPROCS(base - 1) // set in the process, env unset
		reserveTimingP()()
		if got := runtime.GOMAXPROCS(0); got != base-1 {
			t.Fatalf("explicit %d: after release %d", base-1, got)
		}
	}
	t.Setenv("GOMAXPROCS", "3")
	runtime.GOMAXPROCS(3)
	reserveTimingP()()
	if got := runtime.GOMAXPROCS(0); got != 3 {
		t.Fatalf("GOMAXPROCS=3 in the environment: after release %d", got)
	}
}
