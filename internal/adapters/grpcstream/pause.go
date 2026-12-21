package grpcstream

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"time"
)

// maxPause bounds one pause, so a typo cannot hold a stream for hours.
const maxPause = time.Hour

// pause is the wait between a stream's messages: lo when hi is 0, else
// drawn uniformly from [lo, hi] per wait, from a source seeded by the op,
// so a rerun of the same plan waits the same way.
type pause struct {
	lo, hi time.Duration
	seed   uint64
	rng    *rand.Rand
}

// parsePause reads a pause: "" (none), a duration ("20ms") or a range
// ("10ms-50ms"), as a step's pause is written.
func parsePause(s string) (pause, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return pause{}, nil
	}
	bad := errors.New("pause must be a duration such as 20ms or a range such as 10ms-50ms, up to 1h")
	lo, hi, isRange := strings.Cut(s, "-")
	a, err := time.ParseDuration(strings.TrimSpace(lo))
	if err != nil || a < 0 || a > maxPause {
		return pause{}, bad
	}
	p := pause{lo: a}
	if isRange {
		b, err := time.ParseDuration(strings.TrimSpace(hi))
		if err != nil || b < a || b > maxPause {
			return pause{}, bad
		}
		if b > a {
			p.hi = b
		}
	}
	return p, nil
}

// next is the length of the next wait.
func (p *pause) next() time.Duration {
	if p.hi == 0 {
		return p.lo
	}
	if p.rng == nil {
		p.rng = rand.New(rand.NewPCG(p.seed, 0x9e3779b97f4a7c15))
	}
	return p.lo + time.Duration(p.rng.Int64N(int64(p.hi-p.lo)+1))
}

// wait sleeps for the next wait, or until ctx ends.
func (p *pause) wait(ctx context.Context) error {
	d := p.next()
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
