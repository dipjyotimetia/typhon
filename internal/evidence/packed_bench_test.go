package evidence

import (
	"math/rand/v2"
	"testing"
)

// BenchmarkPackedToProto encodes one interval's worth of a latency series,
// as the recorder does for every series on every snapshot.
func BenchmarkPackedToProto(b *testing.B) {
	p := NewPackedHistogram()
	r := rand.New(rand.NewPCG(1, 2))
	for range 1000 {
		RecordClamped(p, int64(r.ExpFloat64()*5e6)+200_000)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := PackedToProto("op:get", p); err != nil {
			b.Fatal(err)
		}
	}
}
