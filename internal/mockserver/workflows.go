package mockserver

import (
	"container/heap"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

// Workflows make the Temporal mock's workflows finish: each run lasts a
// time drawn from RunTime and then completes, or fails with probability
// FailRate. A finished workflow's id can be started again (a new run);
// a running one's cannot (409).
type Workflows struct {
	RunTime  Latency `json:"runTime" yaml:"runTime"`
	FailRate float64 `json:"failRate,omitempty" yaml:"failRate,omitempty"`
}

func (w *Workflows) validate() error {
	if w == nil {
		return nil
	}
	if err := w.RunTime.validate(); err != nil {
		return fmt.Errorf("runTime: %w", err)
	}
	if !(w.FailRate >= 0 && w.FailRate <= 1) {
		return errors.New("failRate must be within 0..1")
	}
	return nil
}

// WorkflowStats are the runs started since the reset, those that
// completed or failed since, the runs open now, and starts refused
// because the id was still running.
type WorkflowStats struct {
	Started           int64 `json:"started"`
	Completed         int64 `json:"completed"`
	Failed            int64 `json:"failed"`
	Open              int64 `json:"open"`
	RejectedDuplicate int64 `json:"rejectedDuplicate"`
}

// runs draws each run's time and outcome and finishes runs lazily, on
// the next call after their time: no timers. Guarded by temporalState.mu.
type runs struct {
	cfg     Workflows
	rng     *rand.Rand
	pending runHeap
	stats   WorkflowStats
}

func newRuns(w *Workflows, seed uint64) *runs {
	if w == nil {
		return nil
	}
	return &runs{cfg: *w, rng: rand.New(rand.NewPCG(streamSeed(seed, EPTemporalStart+"#run")))}
}

// begin draws a new run's end and outcome.
func (r *runs) begin(w *workflow, now time.Time) {
	w.endAt = now.Add(r.cfg.RunTime.draw(r.rng))
	w.fails = r.rng.Float64() < r.cfg.FailRate
	heap.Push(&r.pending, w)
	r.stats.Started++
}

// settle finishes every run whose time has come.
func (r *runs) settle(now time.Time) {
	for len(r.pending) > 0 && !r.pending[0].endAt.After(now) {
		w := heap.Pop(&r.pending).(*workflow)
		if w.Status != "RUNNING" {
			continue // ended by a signal
		}
		if w.fails {
			w.Status = "FAILED"
			r.stats.Failed++
		} else {
			w.Status = "COMPLETED"
			r.stats.Completed++
		}
	}
}

func (r *runs) snapshot() *WorkflowStats {
	st := r.stats
	st.Open = 0
	for _, w := range r.pending {
		if w.Status == "RUNNING" {
			st.Open++
		}
	}
	return &st
}

type runHeap []*workflow

func (h runHeap) Len() int           { return len(h) }
func (h runHeap) Less(i, j int) bool { return h[i].endAt.Before(h[j].endAt) }
func (h runHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *runHeap) Push(x any)        { *h = append(*h, x.(*workflow)) }
func (h *runHeap) Pop() any {
	old := *h
	w := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	return w
}
