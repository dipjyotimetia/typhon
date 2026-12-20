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
