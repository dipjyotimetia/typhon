// Package admission models a server's finite capacity for the mock and
// reference servers: a fixed number of workers, a bounded wait queue in
// front of them and immediate rejection beyond it. A load test against a
// target with a model like this finds a knee, where latency climbs and
// then requests are turned away, instead of a server that scales forever.
package admission

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

// ErrRejected is returned by Acquire when the request is turned away:
// every worker is busy and the queue is full, or the wait timed out.
var ErrRejected = errors.New("admission: over capacity")

// Limiter admits at most Workers requests at once and lets up to Queue
// more wait, in arrival order, for a free worker. The zero of *Limiter
// (nil) admits everything at once.
type Limiter struct {
	slots   chan struct{}
	queue   int64
	timeout time.Duration
	waiting atomic.Int64
}

// New returns a limiter with workers slots and a queue of queue waiters.
// timeout, when positive, bounds a wait; a request that waits longer is
// rejected. workers < 1 returns nil, which admits everything.
func New(workers, queue int, timeout time.Duration) *Limiter {
	if workers < 1 {
		return nil
	}
	return &Limiter{slots: make(chan struct{}, workers), queue: int64(max(queue, 0)), timeout: timeout}
}

// Acquire takes a worker slot, waiting in the queue when all are busy. It
// returns how long it waited. The error is ErrRejected when the request is
// turned away, or ctx's error when ctx ends while it waits. On success the
// caller must call Release.
func (l *Limiter) Acquire(ctx context.Context) (time.Duration, error) {
	if l == nil {
		return 0, nil
	}
	select {
	case l.slots <- struct{}{}:
		return 0, nil
	default:
	}
	if l.waiting.Add(1) > l.queue {
		l.waiting.Add(-1)
		return 0, ErrRejected
	}
	defer l.waiting.Add(-1)
	start := time.Now()
	var expired <-chan time.Time
	if l.timeout > 0 {
		t := time.NewTimer(l.timeout)
		defer t.Stop()
		expired = t.C
	}
	select {
	case l.slots <- struct{}{}:
		return time.Since(start), nil
	case <-expired:
		return time.Since(start), ErrRejected
	case <-ctx.Done():
		return time.Since(start), ctx.Err()
	}
}

// Release frees the slot Acquire took.
func (l *Limiter) Release() {
	if l != nil {
		<-l.slots
	}
}

// InService is how many requests hold a slot now.
func (l *Limiter) InService() int {
	if l == nil {
		return 0
	}
	return len(l.slots)
}

// Waiting is how many requests are queued now.
func (l *Limiter) Waiting() int {
	if l == nil {
		return 0
	}
	return int(l.waiting.Load())
}
