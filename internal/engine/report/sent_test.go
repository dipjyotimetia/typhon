package report

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

// Requests that failed on the generator (generator_fault) never reached
// the target: the rates count the requests that left the generator, and
// the ones that did not are shown apart. A9 reported 14,622.6 req/s from
// 877,359 ops of which 2,975 never left.
func TestRatesExcludeRequestsNotSent(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	ev := &Evidence{
		Start: start, End: start.Add(10 * time.Second), SendWindow: 10 * time.Second,
		Counters: map[string]uint64{"ops.total": 1_000, "ops.failed": 100, "ops.failed.generator_fault": 100},
	}
	for i := range 10 {
		ev.Intervals = append(ev.Intervals, Interval{Start: start.Add(time.Duration(i) * time.Second), End: start.Add(time.Duration(i+1) * time.Second),
			Counters: map[string]uint64{"ops.total": 100, "ops.failed": 10, "ops.failed.generator_fault": 10}})
	}
	var buf bytes.Buffer
	if err := WriteText(ev, &buf, TextOptions{}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{"1,000", "90/s mean", "90/s peak", "not sent", "never reached the target"} {
		if !strings.Contains(out, want) {
			t.Errorf("text summary lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "100/s mean") {
		t.Errorf("rate counts requests that were not sent:\n%s", out)
	}

	tl := newTimeline(ev, 300)
	ks := kpis(ev, tl, nil, nil, 500*time.Millisecond)
	for _, k := range ks {
		switch k.Label {
		case "Throughput":
			if k.Value != "90/s" {
				t.Errorf("throughput KPI %q, want 90/s", k.Value)
			}
		case "Requests":
			if !strings.Contains(k.Note, "100 not sent") {
				t.Errorf("requests KPI note %q", k.Note)
			}
		}
	}
}
