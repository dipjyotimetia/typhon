package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// A closed-loop run, which has no scheduler lag or queue wait, still
// records the generator's wake delay, and the opt-in gate judges it.
func TestWakeDelayRecordedForClosedLoop(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the wake probe is Linux only")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	src := "name: fix\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: s\n    users: {count: 2, think: 20ms}\n    slots: 1\n    steps:\n" +
		"      - name: call\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n      - end: true\n"
	sum, err := Execute(context.Background(), Config{
		Plan: compileYAML(t, src), OutDir: filepath.Join(t.TempDir(), "out"), AllowHosts: []string{"127.0.0.1"}, HardEnd: time.Second,
		Gates: map[string]verdict.Gate{"p99_wake_delay": {Comparison: "lte", Limit: time.Hour.Seconds() * 1e9}},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := sum.Histograms[wakeDelaySeries]
	// One sample every 1-3 ms over about a second.
	if h == nil || h.TotalCount() < 100 {
		t.Fatalf("wake delay samples: %v", h)
	}
	if _, _, ok := validity(sum.Report, "p99_wake_delay"); !ok {
		t.Fatalf("no p99_wake_delay record: %+v", sum.Report.Validity)
	}
}

// The probe hands over due times on the probe's clock, never early, and
// stops when closed.
func TestWakeProbeDeliversAndStops(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the wake probe is Linux only")
	}
	p, err := newWakeProbe()
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan int64, 1024)
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.run(func(due int64) {
			if now := p.now(); now < due {
				t.Errorf("delivered %d ns before its due time", due-now)
			}
			got <- due
		})
	}()
	time.Sleep(50 * time.Millisecond)
	p.close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("probe did not stop when closed")
	}
	close(got)
	var n int
	var last int64
	for due := range got {
		if due-last < int64(wakeProbeMin) && last != 0 {
			t.Fatalf("due times %d apart, want at least %s", due-last, wakeProbeMin)
		}
		last = due
		n++
	}
	// 50 ms at one every 1-3 ms.
	if n < 10 {
		t.Fatalf("%d deliveries in 50 ms", n)
	}
}
