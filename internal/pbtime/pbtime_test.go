package pbtime

import (
	"math"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestTimestampZeroIsUnset(t *testing.T) {
	if ts := Timestamp(0); ts != nil {
		t.Fatalf("Timestamp(0) = %v, want nil", ts)
	}
	if got := UnixNano(nil); got != 0 {
		t.Fatalf("UnixNano(nil) = %d, want 0", got)
	}
}

func TestTimestampRoundTrip(t *testing.T) {
	cases := []int64{
		1,
		-1,
		999_999_999,
		1_000_000_000,
		-1_000_000_001,
		1_766_188_800_123_456_789, // a wall-clock instant in 2025
		1_766_188_800_000_000_000,
		1e18, // the old absolute hard-end floor
		1e18 - 1,
		math.MaxInt64,
		math.MinInt64,
		math.MinInt64 + 1,
	}
	for _, n := range cases {
		ts := Timestamp(n)
		if ts == nil {
			t.Fatalf("Timestamp(%d) = nil", n)
		}
		if err := ts.CheckValid(); n > 0 && n < 1<<62 && err != nil {
			t.Fatalf("Timestamp(%d) invalid: %v", n, err)
		}
		if ts.GetNanos() < 0 || ts.GetNanos() >= 1e9 {
			t.Fatalf("Timestamp(%d) nanos %d not normalised", n, ts.GetNanos())
		}
		if got := UnixNano(ts); got != n {
			t.Fatalf("UnixNano(Timestamp(%d)) = %d", n, got)
		}
	}
}

func TestTimestampMatchesTime(t *testing.T) {
	now := time.Now()
	ts := Timestamp(now.UnixNano())
	if !ts.AsTime().Equal(time.Unix(0, now.UnixNano())) {
		t.Fatalf("Timestamp(now) = %v, want %v", ts.AsTime(), now)
	}
	if got, want := UnixNano(timestamppb.New(now)), now.UnixNano(); got != want {
		t.Fatalf("UnixNano(New(now)) = %d, want %d", got, want)
	}
}

// TestClockOffsetArithmetic checks that the heartbeat clock-offset math
// gives the same result through Timestamp messages as on the int64 values.
func TestClockOffsetArithmetic(t *testing.T) {
	send := int64(1_766_188_800_123_456_789)
	recv := send + 3_456_789
	ack := recv + 1_000
	back := ack + 2_222_222
	want := ((recv - send) + (ack - back)) / 2
	s, r, a := UnixNano(Timestamp(send)), UnixNano(Timestamp(recv)), UnixNano(Timestamp(ack))
	if got := ((r - s) + (a - back)) / 2; got != want {
		t.Fatalf("offset via Timestamp = %d, want %d", got, want)
	}
}

func TestDurationZeroIsUnset(t *testing.T) {
	if d := Duration(0); d != nil {
		t.Fatalf("Duration(0) = %v, want nil", d)
	}
	if got := AsDuration(nil); got != 0 {
		t.Fatalf("AsDuration(nil) = %v, want 0", got)
	}
}

func TestDurationRoundTrip(t *testing.T) {
	cases := []time.Duration{
		1,
		-1,
		50 * time.Millisecond,
		time.Second,
		-time.Second - 1,
		10 * time.Minute,
		24*time.Hour + 123456789,
		math.MaxInt64,
		math.MinInt64,
	}
	for _, d := range cases {
		m := Duration(d)
		if m == nil {
			t.Fatalf("Duration(%d) = nil", d)
		}
		if err := m.CheckValid(); err != nil {
			t.Fatalf("Duration(%d) invalid: %v", d, err)
		}
		if got := AsDuration(m); got != d {
			t.Fatalf("AsDuration(Duration(%d)) = %d", d, got)
		}
	}
}

func TestAsDurationSaturates(t *testing.T) {
	huge := &durationpb.Duration{Seconds: 315_576_000_000}
	if got := AsDuration(huge); got != math.MaxInt64 {
		t.Fatalf("AsDuration(huge) = %d, want MaxInt64", got)
	}
	if got := AsDuration(&durationpb.Duration{Seconds: -315_576_000_000}); got != math.MinInt64 {
		t.Fatalf("AsDuration(-huge) = %d, want MinInt64", got)
	}
}
