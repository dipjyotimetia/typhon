package record

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func TestUpdateBatchesUnderOneLock(t *testing.T) {
	r := New()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 1000 {
				r.Update(func(tx Tx) {
					tx.Add("ops.total", 1)
					tx.Observe("s.get.latency_nano", 1_000_000)
					tx.NoteLag(1000)
					tx.NoteMiss("queue_full")
				})
			}
		})
	}
	wg.Wait()
	c := r.Counters()
	if c["ops.total"] != 8000 || c[counterLagSamples] != 8000 || c["missed_arrival.queue_full"] != 8000 {
		t.Fatalf("counters %v", c)
	}
	if h := r.Histograms()["s.get.latency_nano"]; h == nil || h.TotalCount() != 8000 {
		t.Fatal("histogram samples lost")
	}
	snap := r.Snapshot(0, 1)
	if snap.GetCounters().GetValues()["ops.total"] != 8000 {
		t.Fatal("interval counters not updated")
	}
}

func BenchmarkJourneyUpdates(b *testing.B) {
	r := New()
	b.Run("per-call", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			r.Add("ops.total", 1)
			r.Add("s.get.latency_nano.total", 1)
			r.Add("s.get.latency_nano", 1)
			r.Observe("s.get.latency_nano", 1_000_000)
			r.Add("completed", 1)
		}
	})
	b.Run("batched", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			r.Update(func(tx Tx) {
				tx.Add("ops.total", 1)
				tx.Add("s.get.latency_nano.total", 1)
				tx.Add("s.get.latency_nano", 1)
				tx.Observe("s.get.latency_nano", 1_000_000)
				tx.Add("completed", 1)
			})
		}
	})
}

// BenchmarkParallelJourneyUpdates is the executors' hot path: many
// goroutines recording a journey's counters and latency at once, into one
// recorder (every goroutine on one lock) or spread over GOMAXPROCS lanes.
func BenchmarkParallelJourneyUpdates(b *testing.B) {
	journey := func(tx Tx) {
		tx.Add("ops.total", 1)
		tx.Add("s.get.latency_nano.total", 1)
		tx.Add("s.get.latency_nano", 1)
		tx.Observe("s.get.latency_nano", 1_000_000)
		tx.Add("completed", 1)
	}
	b.Run("shared", func(b *testing.B) {
		r := New()
		b.SetParallelism(16)
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				r.Update(journey)
			}
		})
	})
	b.Run("lanes", func(b *testing.B) {
		r := New()
		lanes := r.Lanes(runtime.GOMAXPROCS(0))
		var next atomic.Int64
		b.SetParallelism(16)
		b.RunParallel(func(pb *testing.PB) {
			l := lanes[int(next.Add(1))%len(lanes)]
			for pb.Next() {
				l.Update(journey)
			}
		})
	})
}

// BenchmarkSnapshot cuts an interval of a one-step plan: 17 series of
// 1,000 samples each, encoded as the status goroutine does every interval.
func BenchmarkSnapshot(b *testing.B) {
	r := New()
	series := make([]string, 17)
	for i := range series {
		series[i] = fmt.Sprintf("series:%d", i)
	}
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		for _, s := range series {
			for j := range 1000 {
				r.Observe(s, int64(j)*13_000+500_000)
			}
		}
		b.StartTimer()
		_ = r.SnapshotWith(0, 1, nil)
	}
}
