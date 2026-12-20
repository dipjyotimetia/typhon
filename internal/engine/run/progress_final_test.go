package run

import (
	"strings"
	"testing"
	"time"
)

// The last progress line comes a few milliseconds after the one before;
// its rate is the run's mean over the send window, of requests that left
// the generator, not the requests of those milliseconds.
func TestFinalProgressLineIsRunMean(t *testing.T) {
	start := time.Unix(1000, 0)
	now := start.Add(120*time.Second + 3*time.Millisecond)
	p := Progress{
		Elapsed: 120 * time.Second, Total: 120 * time.Second,
		Requests: 60_000, Errors: 1_000,
		WindowRequests: 5, Window: 3 * time.Millisecond, WindowP95: 9 * time.Millisecond,
	}
	c := map[string]uint64{"ops.total": 60_000, "ops.failed": 1_000, "ops.failed.generator_fault": 600}
	finalLine(&p, c, now, start, start.Add(120*time.Second).UnixNano(), 5*time.Second)
	line := progressLine(p)
	if !strings.Contains(line, " 495.0 req/s mean |") {
		t.Errorf("final line %q: want the run mean of sent requests, 59,400 / 120 s = 495.0 req/s mean", line)
	}
	if !strings.Contains(line, "p95 -") {
		t.Errorf("final line %q: a 3 ms window's p95 is not shown", line)
	}

	// A final window of at least half the print interval keeps its p95.
	p = Progress{Window: 3 * time.Second, WindowP95: 9 * time.Millisecond}
	finalLine(&p, c, now, start, 0, 5*time.Second)
	if p.WindowP95 != 9*time.Millisecond {
		t.Errorf("p95 of a 3 s final window dropped")
	}
	// Live lines are unchanged: no "mean".
	if strings.Contains(progressLine(Progress{WindowRequests: 10, Window: time.Second}), "mean") {
		t.Error("live line says mean")
	}
}
