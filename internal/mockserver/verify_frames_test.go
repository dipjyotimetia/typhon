package mockserver

import (
	"strings"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

// The round-3 mixed run's ws.message row: 4 error frames, answered in
// milliseconds, that a receive without failOn did not know for answers and
// waited its 5s out on. They put 6.9 ms on the client's mean of 2,986
// requests, and nothing on the target. They are left out of both sides;
// everything else is compared as strictly as before.
func TestCompareErrorFramesTheClientWaitedPast(t *testing.T) {
	const n, frames = 2986, 4
	const gap = 200 * time.Microsecond // the network and both stacks
	row := func(shift time.Duration, timeouts int, unrecognised uint64, tol Tolerance) Row {
		st := newStats()
		h := hdr.New(1_000, int64(time.Hour), 3)
		for i := range n {
			d := 3*time.Millisecond + time.Duration(i)*22*time.Millisecond/n
			o := Observation{Service: d, Total: d}
			if i%700 == 0 && i/700 < frames {
				o.Failed, o.Kind = true, "error_frame"
			}
			st.Observe(EPWSMessage, o)
			c := d + gap + shift
			if i%700 == 0 && i/700 < timeouts {
				c = 5 * time.Second
			}
			_ = h.RecordValue(c.Nanoseconds())
		}
		sum := ClientSummary{
			Metrics:    map[string]clientMetric{"chat.ack.latency_nano": {Count: n, Errors: frames, MeanMS: h.Mean() / 1e6, P50MS: float64(h.ValueAtQuantile(50)) / 1e6, P95MS: float64(h.ValueAtQuantile(95)) / 1e6, P99MS: float64(h.ValueAtQuantile(99)) / 1e6}},
			Histograms: map[string]*hdr.Histogram{"chat.ack.latency_nano": h},
			Counters:   map[string]uint64{"messages.chat.ack.unrecognised": unrecognised},
		}
		return Compare(sum, st.Snapshot(), []Mapping{{Endpoint: EPWSMessage, Steps: []string{"chat.ack"}}}, tol)[0]
	}
	tight := Tolerance{OverheadMS: 0.5, UnderMS: 0.25}
	for _, tc := range []struct {
		name         string
		shift        time.Duration
		timeouts     int
		unrecognised uint64
		tol          Tolerance
		ok           bool
	}{
		{"the campaign's row", 0, frames, frames, DefaultTolerance, true},
		{"at a tight tolerance", 0, frames, frames, tight, true},
		{"failOn on the step", 0, 0, 0, tight, true},
		{"waits the run did not count", 0, frames, 0, DefaultTolerance, false},
		{"one more wait than error frames", 0, frames + 1, frames + 1, tight, false},
		{"1 ms too low", -1200 * time.Microsecond, frames, frames, DefaultTolerance, false},
		{"1 ms too high", time.Millisecond, frames, frames, tight, false},
		{"1 ms too high, with failOn", time.Millisecond, 0, 0, tight, false},
	} {
		r := row(tc.shift, tc.timeouts, tc.unrecognised, tc.tol)
		if r.OK() != tc.ok {
			t.Errorf("%s: ok %v, note %q, problems %v", tc.name, r.OK(), r.Note, r.Problems)
		}
		if noted := strings.Contains(r.Note, "4 of the 4 error frames"); noted != (tc.unrecognised > 0) {
			t.Errorf("%s: note %q", tc.name, r.Note)
		}
		if tc.shift != 0 && len(r.Problems) != 4 {
			t.Errorf("%s: %d of p50, p95, p99 and mean flagged: %v", tc.name, len(r.Problems), r.Problems)
		}
	}
}

// except_error_frames holds the times of the other messages, and counts
// the capacity's rejections as the error frames they are.
func TestStatsExceptErrorFrames(t *testing.T) {
	s := newStats()
	for range 9 {
		s.Observe(EPWSMessage, Observation{Service: 10 * time.Millisecond, Total: 10 * time.Millisecond})
	}
	if s.Snapshot().Endpoints[EPWSMessage].ExceptErrorFrames != nil {
		t.Fatal("except_error_frames without any")
	}
	s.Observe(EPWSMessage, Observation{Service: time.Second, Total: time.Second, Failed: true, Kind: "error_frame"})
	s.Observe(EPWSMessage, Observation{Total: time.Second, Rejected: true, Kind: "rejected"})
	e := s.Snapshot().Endpoints[EPWSMessage]
	x := e.ExceptErrorFrames
	if x == nil || x.ErrorFrames != 2 || x.Count != 9 || x.Service.MaxMS > 11 || x.Total.MaxMS > 11 || e.ExceptHung != nil {
		t.Fatalf("snapshot %+v, except error frames %+v", e, x)
	}
}
