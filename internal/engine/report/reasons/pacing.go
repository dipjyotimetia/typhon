package reasons

import (
	"fmt"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/dipjyotimetia/typhon/internal/engine/report/humanize"
	"github.com/dipjyotimetia/typhon/internal/engine/report/phases"
)

// A step's pacing is a warning from this part of its latency on, unless it is
// under a millisecond: a cold start of a load on a target that answers in 0.3
// ms adds 0.02 ms to the mean.
const (
	pacedShare = 0.05
	pacedLeast = time.Millisecond
)

// Paced is the step whose latency holds the largest part of the HTTP
// adapter's own pacing of TLS dials (the paced phase). The zero value is none.
type Paced struct {
	Step string // <scenario>.<step>
	Stat string // "p99" or "mean"
	// Waited and Latency are that statistic over every request of the step,
	// in nanoseconds: what they waited for the bound (0 for most), and how
	// long they took.
	Waited, Latency float64
	// Requests waited, of Of.
	Requests, Of int64
}

func (p Paced) share() float64 {
	if p.Latency <= 0 {
		return 0
	}
	return p.Waited / p.Latency
}

// PacingOf reads a run's phase and latency series, by evidence key.
func PacingOf[H phases.Hist](phaseHists map[string]H, latency map[string]*hdr.Histogram) Paced {
	var worst Paced
	for k, h := range phaseHists {
		step, ok := strings.CutPrefix(k, phases.Prefix+phases.Paced+":")
		if !ok || strings.Contains(step, "@") {
			continue
		}
		l := latency[step+".latency_nano"]
		if l == nil || l.TotalCount() == 0 || h.TotalCount() == 0 {
			continue
		}
		n, of := h.TotalCount(), max(l.TotalCount(), h.TotalCount())
		mean := Paced{Step: step, Stat: "mean", Requests: n, Of: of,
			Waited: h.Mean() * float64(n) / float64(of), Latency: l.Mean()}
		p99 := mean
		p99.Stat, p99.Waited, p99.Latency = "p99", 0, float64(l.ValueAtPercentile(99))
		// The requests that did not wait are not in the series: the 1% that
		// waited longest are this part of those that did.
		if top := float64(of) / 100; float64(n) > top {
			p99.Waited = float64(h.ValueAtPercentile(100 * (1 - top/float64(n))))
		}
		for _, p := range []Paced{p99, mean} {
			if s, w := p.share(), worst.share(); s > w || s == w && p.Step < worst.Step {
				worst = p
			}
		}
	}
	return worst
}

// pacingWarning says that a material part of a step's latency is the wait for
// this process's own bound on dials.
func pacingWarning(p Paced) *Reason {
	if p.share() < pacedShare || p.Waited < float64(pacedLeast) {
		return nil
	}
	const u = humanize.UnitNanos
	waited := "1% of all waited " + humanize.FormatUnit(u, p.Waited) + " or more"
	if p.Stat == "mean" {
		waited = "over all of them that is " + humanize.FormatUnit(u, p.Waited) + " on average"
	}
	obs, lim := p.Waited, pacedShare*p.Latency
	return &Reason{
		Kind: KindPaced, Severity: Warn, Subject: p.Step, Observed: &obs, Limit: &lim, Comparison: "lte", Count: uint64(p.Requests),
		Message: fmt.Sprintf("Up to about %s of the %s latency of %s is Typhon's own wait, not the target's: it paces the TLS connections it opens, "+
			"and %s of %s requests waited for that (the paced phase); %s, of a %s of %s. "+
			"Leave the start out of an objective (window: \"5s..\"), or set adapters.http.maxPendingDials: 0 to open every connection at once, if this machine has the CPU for the handshakes.",
			humanize.Pct(min(p.share(), 1)), p.Stat, humanize.Series(p.Step+".latency_nano"), humanize.Group(p.Requests), humanize.Group(p.Of), waited, p.Stat, humanize.FormatUnit(u, p.Latency)),
	}
}
