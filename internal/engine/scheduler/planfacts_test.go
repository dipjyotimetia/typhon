package scheduler

import (
	"testing"
	"time"
)

func TestIntervalFor(t *testing.T) {
	for _, c := range []struct{ hard, want time.Duration }{
		{30 * time.Second, time.Second},
		{10 * time.Minute, 5 * time.Second},
		{2 * time.Hour, 10 * time.Second},
		{4 * time.Hour, 10 * time.Second},
		{24 * time.Hour, time.Minute},
		{72 * time.Hour, 3 * time.Minute},
		{7*24*time.Hour + time.Second, 421 * time.Second},
	} {
		if got := IntervalFor(c.hard); got != c.want {
			t.Errorf("IntervalFor(%s) = %s, want %s", c.hard, got, c.want)
		}
		if n := c.hard / IntervalFor(c.hard); n > MaxIntervals {
			t.Errorf("IntervalFor(%s) leaves %d intervals, more than %d", c.hard, n, MaxIntervals)
		}
	}
}
