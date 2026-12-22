package mockserver

import (
	"bytes"
	"strings"
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

func cutoffRow(count, errs, srvCount, srvErrs int64, counters map[string]uint64) Row {
	off := false
	snap := Snapshot{Endpoints: map[string]EndpointSnapshot{EPProducts: {Count: srvCount, Errors: srvErrs}}}
	sum := ClientSummary{Counters: counters, Metrics: map[string]clientMetric{"s.a.latency_nano": {Count: count, Errors: errs}}}
	return Compare(sum, snap, []Mapping{{Endpoint: EPProducts, Steps: []string{"s.a"}, Latency: &off}}, DefaultTolerance)[0]
}

// Finding 3 of the round-3 campaign: the requests the run's end cut off
// account for a difference, up to their number and only the way they can.
func TestCompareCutOffRequests(t *testing.T) {
	uncounted := map[string]uint64{"cut_off.s.a.uncounted": 2}
	counted := map[string]uint64{"cut_off.s.a.counted": 2}
	for _, tc := range []struct {
		name                           string
		count, errs, srvCount, srvErrs int64
		counters                       map[string]uint64
		ok                             bool
	}{
		{"both reached the server", 100, 1, 102, 3, uncounted, true},
		{"one reached the server", 100, 1, 101, 2, uncounted, true},
		{"neither reached it", 100, 1, 100, 1, uncounted, true},
		{"one more than was cut off", 100, 1, 103, 3, uncounted, false},
		{"more errors than were cut off", 100, 1, 102, 4, uncounted, false},
		{"the server has fewer", 100, 1, 99, 1, uncounted, false},
		{"counted ones never arrived", 100, 2, 98, 0, counted, true},
		{"counted ones arrived", 100, 2, 100, 2, counted, true},
		{"counted ones cannot add requests", 100, 2, 101, 2, counted, false},
		{"another step's cut-offs do not count", 100, 1, 101, 1, map[string]uint64{"ops.cut_off": 5, "cut_off.s.b.uncounted": 5}, false},
		{"none cut off", 100, 1, 101, 1, nil, false},
		// A cut-off request the server never counted cannot be one of its
		// errors.
		{"errors with no extra request", 1000, 0, 1000, 50, map[string]uint64{"cut_off.s.a.uncounted": 50}, false},
		{"more errors than extra requests", 100, 0, 110, 11, map[string]uint64{"cut_off.s.a.uncounted": 50}, false},
		{"as many errors as extra requests", 100, 0, 110, 10, map[string]uint64{"cut_off.s.a.uncounted": 50}, true},
		// Counted ones are errors of the client's already.
		{"counted ones cannot add errors", 100, 2, 100, 4, counted, false},
		{"one of two counted ones arrived, one error too many", 100, 2, 99, 2, counted, false},
		{"one of two counted ones arrived and failed", 100, 2, 99, 1, counted, true},
	} {
		r := cutoffRow(tc.count, tc.errs, tc.srvCount, tc.srvErrs, tc.counters)
		if r.OK() != tc.ok {
			t.Errorf("%s: ok %v, problems %v", tc.name, r.OK(), r.Problems)
		}
		differs := tc.count != tc.srvCount || tc.errs != tc.srvErrs
		if said := strings.Contains(r.Note, "cut off at the end"); said != (tc.ok && differs) {
			t.Errorf("%s: note %q", tc.name, r.Note)
		}
	}
}

// A stream that failed early sent fewer than perOp frames; the run's own
// message count says how many.
func TestCompareStreamMessages(t *testing.T) {
	off := false
	maps := []Mapping{{Endpoint: EPGRPCTalk, Steps: []string{"s.talk"}, PerOp: 10, Latency: &off}}
	sum := ClientSummary{Metrics: map[string]clientMetric{"s.talk.latency_nano": {Count: 100, Errors: 3}}, Counters: map[string]uint64{"messages.s.talk.sent": 982}}
	srv := func(n int64) Snapshot {
		return Snapshot{Endpoints: map[string]EndpointSnapshot{EPGRPCTalk: {Count: n}}}
	}
	if r := Compare(sum, srv(982), maps, DefaultTolerance)[0]; !r.OK() || r.ClientCount != 982 {
		t.Fatalf("client %d, %v", r.ClientCount, r.Problems)
	}
	for _, n := range []int64{981, 983, 1000} {
		if Compare(sum, srv(n), maps, DefaultTolerance)[0].OK() {
			t.Errorf("server %d matched 982 messages", n)
		}
	}
	// One cut stream leaves one frame in doubt, not ten.
	sum.Counters["cut_off.s.talk.counted"] = 1
	if r := Compare(sum, srv(981), maps, DefaultTolerance)[0]; !r.OK() {
		t.Errorf("one frame in flight at the cut: %v", r.Problems)
	}
	if Compare(sum, srv(980), maps, DefaultTolerance)[0].OK() {
		t.Error("two frames missing with one stream cut off matched")
	}
}

func TestCompareNotExercised(t *testing.T) {
	sum := ClientSummary{Metrics: map[string]clientMetric{"s.a.latency_nano": {Count: 10, P50MS: 1, P95MS: 1, P99MS: 1, MeanMS: 1}}}
	one := EndpointSnapshot{Count: 10, P50MS: 1, P95MS: 1, P99MS: 1, MeanMS: 1}
	snap := Snapshot{Endpoints: map[string]EndpointSnapshot{EPProducts: one, EPCart: one}}
	rows := Compare(sum, snap, []Mapping{
		{Endpoint: "http.refresh", Steps: []string{"s.refresh"}},
		{Endpoint: EPProducts, Steps: []string{"s.a", "s.a_retry"}},
		{Endpoint: EPCart, Steps: []string{"s.typo"}},
	}, DefaultTolerance)
	if r := rows[0]; !r.OK() || !r.Idle {
		t.Errorf("0 on both sides: idle %v %v", r.Idle, r.Problems)
	}
	if r := rows[1]; !r.OK() || r.MeanOnly || !strings.Contains(r.Note, "s.a_retry") {
		t.Errorf("a step that never ran: %+v", r)
	}
	if rows[2].OK() {
		t.Error("requests the server saw from a step the run has no metric for matched")
	}
	var buf bytes.Buffer
	WriteRows(&buf, rows)
	if !strings.Contains(buf.String(), "not exercised") {
		t.Error(buf.String())
	}
}

// A hung request cut off at the end is in the server's hung count but not
// in the client's histogram: a real slow request must not be dropped for
// it, and only as many as were cut off may be excused.
func TestCompareHungRequestsCutOff(t *testing.T) {
	// 10 requests of 1 to 10 ms reached both sides; 3 more hung and were
	// cut off, so only the server has them.
	client, answered := hdr.New(1, 60_000_000_000, 3), hdr.New(1, 60_000_000_000, 3)
	for i := int64(1); i <= 10; i++ {
		_ = client.RecordValue(i * 1_000_000)
		_ = answered.RecordValue(i * 1_000_000)
	}
	ms := func(q float64) float64 { return float64(answered.ValueAtQuantile(q)) / 1e6 }
	d := Timing{MeanMS: answered.Mean() / 1e6, P50MS: ms(50), P95MS: ms(95), P99MS: ms(99)}
	snap := Snapshot{Endpoints: map[string]EndpointSnapshot{EPProducts: {Count: 13, Errors: 3,
		ErrorsByKind: map[string]int64{"hang": 3}, ExceptHung: &ExceptHung{Count: 10, Service: d, Total: d}}}}
	sum := ClientSummary{
		Metrics:    map[string]clientMetric{"s.a.latency_nano": {Count: 10}},
		Histograms: map[string]*hdr.Histogram{"s.a.latency_nano": client},
		Counters:   map[string]uint64{"cut_off.s.a.uncounted": 3},
	}
	maps := []Mapping{{Endpoint: EPProducts, Steps: []string{"s.a"}}}
	if r := Compare(sum, snap, maps, DefaultTolerance)[0]; !r.OK() || !strings.Contains(r.Note, "without its 0 slowest") {
		t.Fatalf("note %q problems %v", r.Note, r.Problems)
	}
	sum.Counters = nil
	if Compare(sum, snap, maps, DefaultTolerance)[0].OK() {
		t.Fatal("matched with nothing cut off")
	}
}
