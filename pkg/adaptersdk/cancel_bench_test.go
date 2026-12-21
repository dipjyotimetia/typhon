package adaptersdk

import (
	"context"
	"testing"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
)

// Cancelling one op must not cost a walk of every op in flight: with
// 20,000 ops running (a mass timeout), each cancel is a lookup (about
// 85 ns here, against 155 us for the walk it replaced).
func BenchmarkCancelOneOf20k(b *testing.B) {
	const n = 20000
	st := &execLoop{active: make(map[uint64]context.CancelFunc, n), queued: map[uint64]*adapterv1.Operation{}}
	for i := uint64(1); i <= n; i++ {
		st.active[i] = func() {}
	}
	frames := make([]*adapterv1.Cancel, n)
	for i := range frames {
		frames[i] = &adapterv1.Cancel{Target: &adapterv1.Cancel_OpId{OpId: uint64(i + 1)}}
	}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		st.applyCancel(frames[i%n])
	}
}

// A cancelled queued op leaves its queue entry behind until drain reaches
// it; many cancels behind a stuck head compact the queue so it does not
// keep their payloads.
func TestCancelCompactsQueue(t *testing.T) {
	st := &execLoop{active: map[uint64]context.CancelFunc{}, queued: map[uint64]*adapterv1.Operation{}}
	for i := uint64(1); i <= 1000; i++ {
		op := &adapterv1.Operation{OpId: i}
		st.pending = append(st.pending, op)
		st.queued[i] = op
	}
	// Remove from queued directly (applyCancel would also send outcomes,
	// which needs a stream), then let one cancel of an unknown id compact.
	for i := uint64(2); i <= 1000; i++ {
		delete(st.queued, i)
	}
	st.applyCancel(&adapterv1.Cancel{Target: &adapterv1.Cancel_OpId{OpId: 5000}})
	if len(st.pending) != 1 || st.pending[0].GetOpId() != 1 {
		t.Fatalf("pending after compaction: %d entries", len(st.pending))
	}
	if st.queueDepth != 1 {
		t.Fatalf("queueDepth %d, want 1", st.queueDepth)
	}
}
