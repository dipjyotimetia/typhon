package reasons

import (
	"strings"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// The part of a step's latency that is Typhon's own pacing is a warning when it
// is material, by the statistic it weighs on most, and names the option.
func TestPacedWaitIsAWarning(t *testing.T) {
	series := func(groups ...[2]int64) *hdr.Histogram { // count, ms
		h := iev.NewLatencyHistogram()
		for _, g := range groups {
			_ = h.RecordValues(g[1]*int64(time.Millisecond), g[0])
		}
		return h
	}
	for name, c := range map[string]struct {
		latency, paced *hdr.Histogram
		want           []string
	}{
		"cold start in the p99": {series([2]int64{8800, 620}, [2]int64{200, 690}), series([2]int64{60, 20}, [2]int64{140, 70}),
			[]string{"10.1% of the p99 latency of shop / pay", "200 of 9,000 requests", "maxPendingDials: 0", "690 ms"}},
		"fewer than 1% waited": {series([2]int64{100000, 620}), series([2]int64{200, 100}), nil},
		"short waits":          {series([2]int64{1000, 620}), series([2]int64{500, 5}), nil},
		"the mean":             {series([2]int64{995, 1}, [2]int64{5, 500}), series([2]int64{5, 400}), []string{"of the mean latency of shop / pay", "5 of 1,000 requests"}},
		"microseconds":         {series([2]int64{71750, 1}, [2]int64{250, 6}), series([2]int64{250, 5}), nil},
		"not paced":            {series([2]int64{1000, 620}), nil, nil},
	} {
		hists := map[string]*hdr.Histogram{"shop.pay.latency_nano": c.latency}
		if c.paced != nil {
			hists["phase_nano:paced"], hists["phase_nano:paced:shop.pay"] = c.paced, c.paced
		}
		var got string
		for _, r := range Compute(Input{Paced: PacingOf(hists, hists)}) {
			if r.Severity != Warn || r.Kind != KindPaced {
				t.Errorf("%s: %+v", name, r)
			}
			got += r.Message
		}
		if (got == "") != (c.want == nil) {
			t.Errorf("%s: %q", name, got)
		}
		for _, w := range c.want {
			if !strings.Contains(got, w) {
				t.Errorf("%s: lacks %q: %s", name, w, got)
			}
		}
	}
}
