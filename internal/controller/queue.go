package controller

import (
	"sync"

	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
)

// frameQueue is a worker's ordered inbox of control frames. Unlike a
// channel it can take a frame back at the front, so an OpenSession stream that
// fails to send hands the frame to the next stream without reordering it
// behind later commands (a Pause must not overtake its Resume).
type frameQueue struct {
	mu     sync.Mutex
	frames []*workerv1.OpenSessionResponse
	depth  int
	// ready holds one token whenever frames may be waiting.
	ready chan struct{}
}

func newFrameQueue(depth int) *frameQueue {
	return &frameQueue{depth: depth, ready: make(chan struct{}, 1)}
}

// room reports whether n more frames fit under the depth bound.
func (q *frameQueue) room(n int) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.frames)+n <= q.depth
}

// push appends a frame, or reports false when the queue is full.
func (q *frameQueue) push(f *workerv1.OpenSessionResponse) bool {
	q.mu.Lock()
	if len(q.frames) >= q.depth {
		q.mu.Unlock()
		return false
	}
	q.frames = append(q.frames, f)
	q.mu.Unlock()
	q.signal()
	return true
}

// pushForce appends a frame whatever the depth bound. Only Abort and
// StopWorker use it, after dropCommands, so the queue stays small.
func (q *frameQueue) pushForce(f *workerv1.OpenSessionResponse) {
	q.mu.Lock()
	q.frames = append(q.frames, f)
	q.mu.Unlock()
	q.signal()
}

// dropCommands removes every queued scenario command (Start, Pause,
// Resume, Abort). Stop frames stay.
func (q *frameQueue) dropCommands() {
	q.mu.Lock()
	kept := q.frames[:0]
	for _, f := range q.frames {
		if f.GetScenarioCommand() == nil {
			kept = append(kept, f)
		}
	}
	for i := len(kept); i < len(q.frames); i++ {
		q.frames[i] = nil
	}
	q.frames = kept
	q.mu.Unlock()
}

// pushState queues a Pause or Resume in place of any Pause or Resume still
// queued: only the latest run state matters. It reports false when the
// queue is still full.
func (q *frameQueue) pushState(f *workerv1.OpenSessionResponse) bool {
	q.mu.Lock()
	kept := q.frames[:0]
	for _, old := range q.frames {
		if !isStateCommand(old) {
			kept = append(kept, old)
		}
	}
	for i := len(kept); i < len(q.frames); i++ {
		q.frames[i] = nil
	}
	q.frames = kept
	q.mu.Unlock()
	return q.push(f)
}

func isStateCommand(f *workerv1.OpenSessionResponse) bool {
	cmd := f.GetScenarioCommand()
	return cmd != nil && (cmd.GetPause() != nil || cmd.GetResume() != nil)
}

// pushFront puts frames back at the head in their order. It ignores the
// depth bound: these frames were already admitted once.
func (q *frameQueue) pushFront(fs ...*workerv1.OpenSessionResponse) {
	if len(fs) == 0 {
		return
	}
	q.mu.Lock()
	q.frames = append(append([]*workerv1.OpenSessionResponse(nil), fs...), q.frames...)
	q.mu.Unlock()
	q.signal()
}

// pop takes the oldest frame.
func (q *frameQueue) pop() (*workerv1.OpenSessionResponse, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.frames) == 0 {
		return nil, false
	}
	f := q.frames[0]
	q.frames[0] = nil
	q.frames = q.frames[1:]
	return f, true
}

func (q *frameQueue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.frames)
}

func (q *frameQueue) signal() {
	select {
	case q.ready <- struct{}{}:
	default:
	}
}
