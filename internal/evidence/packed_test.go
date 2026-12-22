package evidence

import (
	"bytes"
	"math"
	"math/rand/v2"
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

// A packed histogram encodes to the same bytes as the dense one with the
// same samples, and reads the same percentiles: bundles written from
// either are indistinguishable.
func TestPackedEncodesLikeDense(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for _, n := range []int{0, 1, 7, 1000, 50_000} {
		d, p := NewLatencyHistogram(), NewPackedHistogram()
		for range n {
			var v int64
			switch rng.IntN(4) {
			case 0:
				v = rng.Int64N(2_000) // below the floor: clamped
			case 1:
				v = 1_000_000 + rng.Int64N(500_000_000)
			case 2:
				v = rng.Int64N(HighestTrackableNano * 2) // above: clamped
			default:
				v = int64(rng.ExpFloat64() * 5e6)
			}
			RecordClamped(p, v)
			if v < LowestTrackableNano {
				v = LowestTrackableNano
			} else if v > HighestTrackableNano {
				v = HighestTrackableNano
			}
			_ = d.RecordValue(v)
		}
		db, err := Compress(d)
		if err != nil {
			t.Fatal(err)
		}
		pb, err := p.Encode()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(db, pb) {
			t.Fatalf("n=%d: packed encoding differs from dense", n)
		}
		back := Dense(p)
		for _, q := range []float64{0, 50, 90, 99, 99.9, 100} {
			if a, b := d.ValueAtPercentile(q), back.ValueAtPercentile(q); a != b {
				t.Fatalf("n=%d p%v: dense %d, packed %d", n, q, a, b)
			}
		}
		if d.TotalCount() != p.TotalCount() || d.Max() != p.Max() || d.Min() != p.Min() {
			t.Fatalf("n=%d: totals or extrema differ", n)
		}
	}
}

// A payload decoded sparse reads the same statistics as decoded dense, so
// the report and summary.json may hold either.
func TestDecompressPackedReadsLikeDense(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for _, n := range []int{1, 5, 1000, 50_000} {
		d := NewLatencyHistogram()
		for range n {
			_ = d.RecordValue(LowestTrackableNano + int64(rng.ExpFloat64()*3e6))
		}
		raw, err := Compress(d)
		if err != nil {
			t.Fatal(err)
		}
		dd, err := Decompress(raw)
		if err != nil {
			t.Fatal(err)
		}
		p, err := DecompressPacked(raw)
		if err != nil {
			t.Fatal(err)
		}
		for _, q := range []float64{0, 1, 50, 90, 95, 99, 99.9, 100} {
			if a, b := dd.ValueAtPercentile(q), p.ValueAtPercentile(q); a != b {
				t.Fatalf("n=%d p%v: dense %d, packed %d", n, q, a, b)
			}
		}
		if dd.TotalCount() != p.TotalCount() || dd.Max() != p.Max() || dd.Min() != p.Min() || dd.Mean() != p.Mean() {
			t.Fatalf("n=%d: count/min/max/mean differ: dense %d %d %d %v, packed %d %d %d %v", n,
				dd.TotalCount(), dd.Min(), dd.Max(), dd.Mean(), p.TotalCount(), p.Min(), p.Max(), p.Mean())
		}
	}
	if _, err := DecompressPacked([]byte("junk")); err == nil {
		t.Error("junk payload decoded")
	}
}

// EncodePacked reuses a pooled compressor and writes the payload itself;
// its bytes must equal the library's Encode for any content, including an
// empty histogram, counts that need the ninth LEB128 byte, values at both
// ends of the range, and a histogram reset and reused.
func TestEncodePackedMatchesLibrary(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	check := func(name string, p *hdr.PackedHistogram) {
		t.Helper()
		want, err := p.Encode()
		if err != nil {
			t.Fatal(err)
		}
		got, err := EncodePacked(p)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s: EncodePacked differs from Encode\n got %q\nwant %q", name, got, want)
		}
	}
	p := NewPackedHistogram()
	check("empty", p)
	for trial := range 200 {
		p.Reset()
		n := rng.IntN(3000)
		for range n {
			var v int64
			switch rng.IntN(5) {
			case 0:
				v = rng.Int64N(5_000)
			case 1:
				v = rng.Int64N(HighestTrackableNano * 2)
			case 2:
				v = HighestTrackableNano
			default:
				v = int64(rng.ExpFloat64()*float64(rng.Int64N(1e9)+1)) + 1
			}
			RecordClamped(p, v)
		}
		if trial%10 == 0 {
			_ = p.RecordValues(int64(rng.Int64N(1e9))+LowestTrackableNano, 1<<62+rng.Int64N(1<<60))
		}
		if trial%7 == 0 {
			_ = p.RecordValues(LowestTrackableNano, 1<<40)
		}
		check("random", p)
	}
	one := NewPackedHistogram()
	RecordClamped(one, LowestTrackableNano)
	check("lowest", one)
	top := NewPackedHistogram()
	RecordClamped(top, HighestTrackableNano)
	check("highest", top)
}

// EncodePacked reuses its compressor: encoding an interval allocates only
// the output, not a new deflate state. The least of many calls counts: under
// the race detector sync.Pool drops a share of what is put back, so some
// calls do start a new one.
func TestEncodePackedAllocations(t *testing.T) {
	p := NewPackedHistogram()
	for i := range 1000 {
		RecordClamped(p, int64(i)*37_000+1_000)
	}
	_, _ = EncodePacked(p)
	least := math.Inf(1)
	for range 50 {
		least = min(least, testing.AllocsPerRun(1, func() { _, _ = EncodePacked(p) }))
	}
	if least > 10 {
		t.Fatalf("EncodePacked allocates %v times per call, want at most 10", least)
	}
}

// A nil histogram is an error, not a nil dereference.
func TestEncodePackedNil(t *testing.T) {
	if b, err := EncodePacked(nil); err == nil || b != nil {
		t.Fatalf("EncodePacked(nil) = %q, %v; want an error", b, err)
	}
}
