package verdict

import (
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"

	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
)

// p99_wake_delay is a default gate (ADR-037), 5 ms by default and 10 ms
// in the CI profile, judged on the wake_delay_nano p99 like the other p99
// timing gates.
func TestWakeDelayGateIsDefault(t *testing.T) {
	if g := DefaultGates()["p99_wake_delay"]; g.Comparison != "lte" || g.Limit != WakeDelayGateLimit || g.Explicit {
		t.Fatalf("default gate %+v", g)
	}
	if g := CIGates()["p99_wake_delay"]; g.Limit != CIWakeDelayGateLimit {
		t.Fatalf("CI gate %+v", g)
	}
	if !KnownSignal("p99_wake_delay") {
		t.Fatal("p99_wake_delay must be a known signal so --gate can set it")
	}
	starved := map[string]*hdr.Histogram{WakeDelaySeries: queueWaitHist(t, 1000, 20_000_000)}
	r := Evaluate(Input{Histograms: starved, Gates: DefaultGates()})
	if r.ExitCode != 2 {
		t.Fatalf("wake delay 20 ms: exit %d, want 2", r.ExitCode)
	}
	var found bool
	for i := range r.Validity {
		if v := &r.Validity[i]; v.Signal == "p99_wake_delay" {
			found = true
			if v.Passed || v.Observed < 19_000_000 || v.Limit != WakeDelayGateLimit || NotMeasured(v) {
				t.Fatalf("p99_wake_delay record %+v", v.String())
			}
		}
	}
	if !found {
		t.Fatal("no p99_wake_delay record")
	}
	if r := Evaluate(Input{Histograms: starved, Gates: CIGates()}); r.ExitCode != 2 {
		t.Fatalf("CI profile, wake delay 20 ms: exit %d, want 2", r.ExitCode)
	}
	// A busy machine's 3 ms passes the default gate.
	busy := map[string]*hdr.Histogram{WakeDelaySeries: queueWaitHist(t, 1000, 3_000_000)}
	if r := Evaluate(Input{Histograms: busy, Gates: DefaultGates()}); r.ExitCode != 0 {
		t.Fatalf("wake delay 3 ms: exit %d %+v", r.ExitCode, r.Validity)
	}
	healthy := map[string]*hdr.Histogram{WakeDelaySeries: queueWaitHist(t, 1000, 100_000)}
	if r := Evaluate(Input{Histograms: healthy, Gates: DefaultGates()}); r.ExitCode != 0 {
		t.Fatalf("wake delay 100 µs: exit %d %+v", r.ExitCode, r.Validity)
	}
	off := DefaultGates()
	delete(off, "p99_wake_delay")
	if r := Evaluate(Input{Histograms: starved, Gates: off}); r.ExitCode != 0 {
		t.Fatalf("gate off, wake delay 20 ms: exit %d", r.ExitCode)
	}
	if !HistogramSeries(nil, DefaultGates())(WakeDelaySeries) || HistogramSeries(nil, off)(WakeDelaySeries) {
		t.Fatal("the series is read only when the gate is set")
	}
}

// Other platforms (or a probe that could not start) record no series.
// The default gate then passes and records not measured, as a default
// gate passes where a run has no data; one the operator set fails rather
// than pass on nothing. Neither records 0, a value never measured.
func TestWakeDelayNotMeasured(t *testing.T) {
	explicit := DefaultGates()
	explicit["p99_wake_delay"] = Gate{Comparison: "lte", Limit: WakeDelayGateLimit, Explicit: true}
	for _, hs := range []map[string]*hdr.Histogram{nil, {WakeDelaySeries: queueWaitHist(t, 0, 0)}} {
		r := Evaluate(Input{Histograms: hs, Gates: DefaultGates()})
		if r.ExitCode != 0 || r.Invalid {
			t.Fatalf("default gate, no samples: exit %d, want 0", r.ExitCode)
		}
		rec := wakeRecord(t, r)
		if !rec.Passed || rec.Observed != NotMeasuredValue || !NotMeasured(rec) {
			t.Fatalf("default gate, no samples: record %v", rec.String())
		}
		r = Evaluate(Input{Histograms: hs, Gates: explicit})
		if r.ExitCode != 2 || !r.Invalid {
			t.Fatalf("explicit gate, no samples: exit %d, want 2", r.ExitCode)
		}
		rec = wakeRecord(t, r)
		if rec.Passed || rec.Observed != NotMeasuredValue || !NotMeasured(rec) {
			t.Fatalf("explicit gate, no samples: record %v", rec.String())
		}
	}
	// While a run is still going (abortOnFail), an empty series is not yet
	// a verdict.
	if r := Evaluate(Input{Gates: explicit, Partial: true}); r.ExitCode != 0 {
		t.Fatalf("partial, no samples yet: exit %d", r.ExitCode)
	}
	// Bundles from before the marker recorded an explicit gate's empty
	// series as a failed 0.
	legacy := &evidencev1.ValidityRecord{Signal: "worker:w1:p99_wake_delay", Observed: 0, Limit: 2_000_000, Comparison: "lte"}
	if !NotMeasured(legacy) {
		t.Fatal("legacy not-measured record not recognised")
	}
	if NotMeasured(&evidencev1.ValidityRecord{Signal: "p99_wake_delay", Observed: 3_000_000, Limit: 2_000_000, Comparison: "lte"}) {
		t.Fatal("a measured failure read as not measured")
	}
}

func wakeRecord(t *testing.T, r Report) *evidencev1.ValidityRecord {
	t.Helper()
	for i := range r.Validity {
		if v := &r.Validity[i]; v.Signal == "p99_wake_delay" {
			return v
		}
	}
	t.Fatal("no p99_wake_delay record")
	return nil
}

// Below MinLagSamples one sample over the limit is tolerated, as for the
// other p99 timing gates.
func TestWakeDelaySmallSampleAllowance(t *testing.T) {
	gates := map[string]Gate{"p99_wake_delay": {Comparison: "lte", Limit: WakeDelayGateLimit}}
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
