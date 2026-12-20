package verdict

import (
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

// p99_wake_delay is opt-in: the default and CI gates leave it out, so a
// starved generator alone does not change the verdict; set, it judges the
// wake_delay_nano p99 like the other p99 timing gates.
func TestWakeDelayGateIsOptIn(t *testing.T) {
	starved := map[string]*hdr.Histogram{WakeDelaySeries: queueWaitHist(t, 1000, 20_000_000)}
	if _, ok := DefaultGates()["p99_wake_delay"]; ok {
		t.Fatal("p99_wake_delay is a default gate")
	}
	if _, ok := CIGates()["p99_wake_delay"]; ok {
		t.Fatal("p99_wake_delay is a CI gate")
	}
	if r := Evaluate(Input{Histograms: starved, Gates: DefaultGates()}); r.ExitCode != 0 {
		t.Fatalf("default gates, wake delay 20 ms: exit %d", r.ExitCode)
	}
	if !KnownSignal("p99_wake_delay") {
		t.Fatal("p99_wake_delay must be a known signal so --gate can set it")
	}
	gates := DefaultGates()
	gates["p99_wake_delay"] = Gate{Comparison: "lte", Limit: WakeDelayLimit}
	r := Evaluate(Input{Histograms: starved, Gates: gates})
	if r.ExitCode != 2 {
		t.Fatalf("opted in, wake delay 20 ms: exit %d, want 2", r.ExitCode)
	}
	var found bool
	for i := range r.Validity {
		if v := &r.Validity[i]; v.Signal == "p99_wake_delay" {
			found = true
			if v.Passed || v.Observed < 19_000_000 || v.Limit != WakeDelayLimit {
				t.Fatalf("p99_wake_delay record %+v", v.String())
			}
		}
	}
	if !found {
		t.Fatal("no p99_wake_delay record")
	}
	healthy := map[string]*hdr.Histogram{WakeDelaySeries: queueWaitHist(t, 1000, 100_000)}
	if r := Evaluate(Input{Histograms: healthy, Gates: gates}); r.ExitCode != 0 {
		t.Fatalf("wake delay 100 µs: exit %d %+v", r.ExitCode, r.Validity)
	}
	// Older bundles and other platforms have no series: it passes on nothing.
	if r := Evaluate(Input{Gates: gates}); r.ExitCode != 0 {
		t.Fatalf("no wake delay series: exit %d", r.ExitCode)
	}
	if !HistogramSeries(nil, gates)(WakeDelaySeries) || HistogramSeries(nil, DefaultGates())(WakeDelaySeries) {
		t.Fatal("the series is read only when the gate is set")
	}
}

// Below MinLagSamples one sample over the limit is tolerated, as for the
// other p99 timing gates.
func TestWakeDelaySmallSampleAllowance(t *testing.T) {
	gates := map[string]Gate{"p99_wake_delay": {Comparison: "lte", Limit: WakeDelayLimit}}
	h := queueWaitHist(t, 20, 10_000)
	_ = h.RecordValue(50_000_000)
	if r := Evaluate(Input{Histograms: map[string]*hdr.Histogram{WakeDelaySeries: h}, Gates: gates}); r.ExitCode != 0 {
		t.Fatalf("one blip: exit %d", r.ExitCode)
	}
	_ = h.RecordValue(50_000_000)
	if r := Evaluate(Input{Histograms: map[string]*hdr.Histogram{WakeDelaySeries: h}, Gates: gates}); r.ExitCode != 2 {
		t.Fatalf("two blips: exit %d", r.ExitCode)
	}
}
