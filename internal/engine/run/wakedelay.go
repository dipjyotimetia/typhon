package run

import (
	"math/rand/v2"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// wakeDelaySeries is the generator's wake delay: how long a goroutine of
// this process waited to run after what it waited for was ready (the
// p99_wake_delay gate, verdict.WakeDelaySeries).
//
// Latency is measured from each request's intended time to the moment an
// executor sees the response, so a response that sits readable on its
// socket while the generator's goroutines wait for a CPU counts as the
// target's time. Scheduler lag and queue wait only cover the time before a
// request is sent. With a 2 ms target at 3,000 req/s and every gate green,
// the reported p99 was 1.3-3.5 ms above the target's own p99 on 2-3 cores,
// and 23 ms above on one: the "waiting" phase grew, not the target.
//
// A probe stands in for a response: a kernel timer, which becomes
// readable at a known time through the same network poller that delivers
// responses, read by one goroutine that hands it over a channel to
// another, which records how late it ran after that time. That is the
// path of an HTTP or gRPC response: the connection's reader goroutine
// wakes from the poller and passes the response to the executor waiting
// for it. It costs about 500 wake-ups of each goroutine a second, whatever
// the load, and runs for closed-loop runs too, which have no scheduler lag.
const wakeDelaySeries = verdict.WakeDelaySeries

// Wake probe interval: uniform in [wakeProbeMin, wakeProbeMax), so the
// probe does not lock onto a periodic task such as the interval snapshot.
const (
	wakeProbeMin = 1 * time.Millisecond
	wakeProbeMax = 3 * time.Millisecond
)

func wakeProbeInterval() int64 {
	return int64(wakeProbeMin) + rand.Int64N(int64(wakeProbeMax-wakeProbeMin))
}

// startWakeProbe runs the wake-delay probe into its own recorder lane
// until the returned func is called. Where the platform has no probe
// (not Linux) or it cannot start, nothing is recorded: the summary shows
// no wake delay, and the p99_wake_delay gate records not measured
// (verdict.NotMeasured): the default gate passes so, one set with --gate
// fails rather than passing on no samples.
func (r *runner) startWakeProbe() (stop func()) {
	p, err := newWakeProbe()
	if err != nil || p == nil {
		return func() {}
	}
	rec := r.rec.Lane()
	// Buffered by one, as net/http hands a response to its caller.
	hop := make(chan int64, 1)
	done := make(chan struct{})
	go func() {
		defer close(hop)
		p.run(func(due int64) { hop <- due })
	}()
	go func() {
		defer close(done)
		for due := range hop {
			rec.Observe(wakeDelaySeries, max(p.now()-due, 0))
		}
	}()
	return func() {
		p.close()
		<-done
	}
}
