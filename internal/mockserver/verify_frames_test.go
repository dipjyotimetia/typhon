package mockserver

import (
	"math"
	"slices"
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
		h, waits := hdr.New(1_000, int64(time.Hour), 3), hdr.New(1_000, int64(time.Hour), 3)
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
				_ = waits.RecordValue(c.Nanoseconds())
			}
			_ = h.RecordValue(c.Nanoseconds())
		}
		sum := ClientSummary{
			Metrics:    map[string]clientMetric{"chat.ack.latency_nano": {Count: n, Errors: frames, MeanMS: h.Mean() / 1e6, P50MS: float64(h.ValueAtQuantile(50)) / 1e6, P95MS: float64(h.ValueAtQuantile(95)) / 1e6, P99MS: float64(h.ValueAtQuantile(99)) / 1e6}},
			Histograms: map[string]*hdr.Histogram{"chat.ack.latency_nano": h, "unrecognised_nano:chat.ack": waits},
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

// framesRow compares one ws_receive step with the server's record of st:
// lat are the client's latencies and waits those of its unrecognised
// receives. Without evidence only summary.json is there.
func framesRow(st *Stats, lat, waits []time.Duration, errs int64, evidence bool) Row {
	h, u := hdr.New(1_000, int64(time.Hour), 3), hdr.New(1_000, int64(time.Hour), 3)
	var nanos uint64
	for _, d := range lat {
		_ = h.RecordValue(d.Nanoseconds())
	}
	for _, d := range waits {
		_ = u.RecordValue(d.Nanoseconds())
		nanos += uint64(d.Nanoseconds())
	}
	f := figures(h)
	sum := ClientSummary{
		Metrics:  map[string]clientMetric{"chat.ack.latency_nano": {Count: int64(len(lat)), Errors: errs, P50MS: f[0], P95MS: f[1], P99MS: f[2], MeanMS: f[3]}},
		Counters: map[string]uint64{"messages.chat.ack.unrecognised": uint64(len(waits)), "messages.chat.ack.unrecognised_nano": nanos},
	}
	if evidence {
		sum.Histograms = map[string]*hdr.Histogram{"chat.ack.latency_nano": h, "unrecognised_nano:chat.ack": u}
	}
	return Compare(sum, st.Snapshot(), []Mapping{{Endpoint: EPWSMessage, Steps: []string{"chat.ack"}}}, DefaultTolerance)[0]
}

// chatServer answered n messages in 3 ms each, frames of them with an
// error frame.
func chatServer(n, frames int) *Stats {
	st := newStats()
	for i := range n {
		o := Observation{Service: 3 * time.Millisecond, Total: 3 * time.Millisecond}
		if i < frames {
			o.Failed, o.Kind = true, "error_frame"
		}
		st.Observe(EPWSMessage, o)
	}
	return st
}

func repeated(d time.Duration, n int) []time.Duration {
	return slices.Repeat([]time.Duration{d}, n)
}

// Only the receives the run says it left unanswered are left out, not
// whichever were slowest: 4 answered requests that Typhon timed at 5 s
// instead of 3 ms are a mismatch, though 4 others waited past an error
// frame for 100 ms.
func TestCompareLeavesOutExactlyTheWaits(t *testing.T) {
	ms := time.Millisecond
	waits := repeated(100*ms, 4)
	wrong := slices.Concat(repeated(3*ms, 992), waits, repeated(5*time.Second, 4))
	if r := framesRow(chatServer(1000, 4), wrong, waits, 4, true); r.OK() {
		t.Errorf("4 answered requests timed at 5 s verified: client %v, note %q", r.Client, r.Note)
	}
	right := slices.Concat(repeated(3*ms, 996), waits)
	if r := framesRow(chatServer(1000, 4), right, waits, 4, true); !r.OK() {
		t.Errorf("the waits alone: %v", r.Problems)
	}
}

// With most error frames known for answers (failOn on another step), the
// server's figures keep them, as the client's do.
func TestCompareFewWaitsOfManyErrorFrames(t *testing.T) {
	ms := time.Millisecond
	st := newStats()
	for i := range 1000 {
		o := Observation{Service: 20 * ms, Total: 20 * ms}
		if i < 400 {
			o = Observation{Service: ms, Total: ms, Failed: true, Kind: "error_frame"}
		}
		st.Observe(EPWSMessage, o)
	}
	waits := repeated(time.Second, 1)
	if r := framesRow(st, slices.Concat(repeated(ms, 399), waits, repeated(20*ms, 600)), waits, 400, true); !r.OK() {
		t.Errorf("both right: %v", r.Problems)
	}
	if r := framesRow(st, slices.Concat(repeated(ms, 399), waits, repeated(40*ms, 600)), waits, 400, true); r.OK() {
		t.Error("answers timed at twice their time verified")
	}
}

// Without the evidence histograms the mean is compared, less the exact sum
// of the waits from summary.json. What cannot be compared at all is never
// reported as verified.
func TestCompareWaitsWithoutHistograms(t *testing.T) {
	ms := time.Millisecond
	waits := repeated(5*time.Second, 1)
	slow := slices.Concat(repeated(900*ms, 999), waits)
	if r := framesRow(chatServer(1000, 1), slow, waits, 1, false); r.OK() {
		t.Errorf("client mean %.0f ms against 3 ms verified: note %q", r.Client[3], r.Note)
	}
	fine := slices.Concat(repeated(3*ms, 999), waits)
	if r := framesRow(chatServer(1000, 1), fine, waits, 1, false); !r.OK() || !r.MeanOnly || math.Abs(r.Client[3]-3) > 0.1 {
		t.Errorf("the wait alone: mean only %v, mean %.2f ms, %v", r.MeanOnly, r.Client[3], r.Problems)
	}
	// More waits than error frames: which of them to leave out is not
	// known from a sum.
	if r := framesRow(chatServer(1000, 1), slices.Concat(repeated(3*ms, 998), waits, waits), repeated(5*time.Second, 2), 1, false); r.OK() {
		t.Error("a wait no error frame explains verified")
	}
	// Recorded waits that are not in the step's latencies.
	if r := framesRow(chatServer(1000, 1), fine, repeated(time.Second, 1), 1, true); r.OK() {
		t.Error("evidence that contradicts itself verified")
	}
	// A run that counted the wait and did not record its latency.
	sum := ClientSummary{
		Metrics:  map[string]clientMetric{"chat.ack.latency_nano": {Count: 1000, Errors: 1, P50MS: 900, P95MS: 900, P99MS: 900, MeanMS: 900}},
		Counters: map[string]uint64{"messages.chat.ack.unrecognised": 1},
	}
	if r := Compare(sum, chatServer(1000, 1).Snapshot(), []Mapping{{Endpoint: EPWSMessage, Steps: []string{"chat.ack"}}}, DefaultTolerance)[0]; r.OK() {
		t.Errorf("a latency that was not compared verified: %q", r.Note)
	}
}

// Hung requests without the histogram to leave them out by: the row says
// that only its counts were compared, not "ok".
func TestCompareHungWithoutHistogramSaysSo(t *testing.T) {
	st := chatServer(0, 0)
	st.Observe(EPProduct, Observation{Service: ms5, Total: ms5})
	st.Observe(EPProduct, Observation{Service: time.Second, Total: time.Second, Failed: true, Kind: "hang"})
	sum := ClientSummary{Metrics: map[string]clientMetric{"s.a.latency_nano": {Count: 2, Errors: 1, MeanMS: 900}}}
	rows := Compare(sum, st.Snapshot(), []Mapping{{Endpoint: EPProduct, Steps: []string{"s.a"}}}, DefaultTolerance)
	var out strings.Builder
	WriteRows(&out, rows)
	if first, _, _ := strings.Cut(out.String()[strings.Index(out.String(), EPProduct):], "\n"); !strings.HasSuffix(first, "counts only") {
		t.Errorf("row %q", first)
	}
}

const ms5 = 5 * time.Millisecond
