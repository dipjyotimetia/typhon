package plantoken

import (
	"testing"
	"time"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"google.golang.org/protobuf/proto"
)

type stepIDs struct {
	name string
	get  func(*planv1.Step) uint32
	set  func(*planv1.Step, uint32)
	idx  func(*planv1.Step) *uint32
}

func allStepIDs() []stepIDs {
	return []stepIDs{
		{"metric", StepMetricID, SetStepMetricID, func(s *planv1.Step) *uint32 { return s.MetricIndex }},
		{"expr", StepExprID, SetStepExprID, func(s *planv1.Step) *uint32 { return s.ExpressionIndex }},
		{"key expr", StepKeyExprID, SetStepKeyExprID, func(s *planv1.Step) *uint32 { return s.KeyExpressionIndex }},
	}
}

func TestStepIDs(t *testing.T) {
	for _, h := range allStepIDs() {
		t.Run(h.name, func(t *testing.T) {
			if got := h.get(nil); got != 0 {
				t.Fatalf("nil step id = %d, want 0", got)
			}
			st := &planv1.Step{}
			if got := h.get(st); got != 0 {
				t.Fatalf("unset id = %d, want 0", got)
			}
			for _, c := range []struct{ id, index uint32 }{{1, 0}, {2, 1}, {7, 6}, {1 << 31, 1<<31 - 1}, {^uint32(0), ^uint32(0) - 1}} {
				h.set(st, c.id)
				if p := h.idx(st); p == nil || *p != c.index {
					t.Fatalf("set id %d: index = %v, want %d", c.id, p, c.index)
				}
				if got := h.get(st); got != c.id {
					t.Fatalf("set id %d: get = %d", c.id, got)
				}
			}
			h.set(st, 0)
			if p := h.idx(st); p != nil {
				t.Fatalf("set id 0: index = %d, want unset", *p)
			}
		})
	}
}

// TestStepIndexZeroSurvivesTheWire checks that index 0 (id 1) is not lost
// as a zero value when the step is encoded.
func TestStepIndexZeroSurvivesTheWire(t *testing.T) {
	for _, h := range allStepIDs() {
		st := &planv1.Step{}
		h.set(st, 1)
		b, err := proto.MarshalOptions{Deterministic: true}.Marshal(st)
		if err != nil {
			t.Fatal(err)
		}
		var back planv1.Step
		if err := proto.Unmarshal(b, &back); err != nil {
			t.Fatal(err)
		}
		if got := h.get(&back); got != 1 {
			t.Fatalf("%s: id after round trip = %d, want 1", h.name, got)
		}
		empty, _ := proto.Marshal(&planv1.Step{})
		if len(b) == len(empty) {
			t.Fatalf("%s: index 0 was not encoded", h.name)
		}
	}
}

func TestHardEnd(t *testing.T) {
	cases := []struct {
		name       string
		header     *planv1.Header
		wantOffset time.Duration
		wantAbs    int64
	}{
		{"no header", nil, 0, 0},
		{"default", &planv1.Header{}, 0, 0},
		{"offset", &planv1.Header{HardEndOffsetNano: int64(90 * time.Second)}, 90 * time.Second, 0},
		{"absolute", &planv1.Header{HardEndUnixNano: 1_766_188_800_000_000_000}, 0, 1_766_188_800_000_000_000},
		{"absolute wins", &planv1.Header{HardEndOffsetNano: int64(time.Minute), HardEndUnixNano: 1_766_188_800_000_000_000}, 0, 1_766_188_800_000_000_000},
		{"negative absolute is no deadline", &planv1.Header{HardEndOffsetNano: int64(time.Minute), HardEndUnixNano: -5}, time.Minute, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			offset, abs := HardEnd(&planv1.Plan{Header: c.header})
			if offset != c.wantOffset || abs != c.wantAbs {
				t.Fatalf("HardEnd = %v, %d; want %v, %d", offset, abs, c.wantOffset, c.wantAbs)
			}
		})
	}
	if offset, abs := HardEnd(nil); offset != 0 || abs != 0 {
		t.Fatalf("HardEnd(nil) = %v, %d", offset, abs)
	}
}

func TestThresholdStatistic(t *testing.T) {
	for _, tc := range []struct {
		th   *planv1.Threshold
		want string
	}{
		{nil, ""},
		{&planv1.Threshold{Statistic: planv1.Statistic_STATISTIC_P99}, "p99"},
		{&planv1.Threshold{Slo: "slo:availability:pay"}, "slo:availability:pay"},
		{&planv1.Threshold{Slo: "slo-report:latency:300000000:pay", Statistic: planv1.Statistic_STATISTIC_P99}, "slo-report:latency:300000000:pay"},
	} {
		if got := ThresholdStatistic(tc.th); got != tc.want {
			t.Errorf("ThresholdStatistic(%v) = %q, want %q", tc.th, got, tc.want)
		}
	}
}
