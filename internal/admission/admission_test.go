package admission

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestNilAdmitsEverything(t *testing.T) {
	l := New(0, 5, 0)
	if l != nil {
		t.Fatal("workers 0 built a limiter")
	}
	for range 3 {
		if q, err := l.Acquire(context.Background()); q != 0 || err != nil {
			t.Fatalf("nil limiter: %v %v", q, err)
		}
	}
	l.Release()
	if l.InService() != 0 || l.Waiting() != 0 {
		t.Fatal("nil limiter reports load")
	}
}

func TestQueueThenReject(t *testing.T) {
	l := New(1, 1, 0)
	ctx := context.Background()
	if _, err := l.Acquire(ctx); err != nil {
		t.Fatal(err)
	}
	got := make(chan time.Duration, 1)
	go func() {
		q, err := l.Acquire(ctx)
		if err != nil {
			t.Error(err)
		}
		got <- q
	}()
	for l.Waiting() != 1 {
		time.Sleep(time.Millisecond)
	}
	if _, err := l.Acquire(ctx); !errors.Is(err, ErrRejected) {
		t.Fatalf("over queue: %v, want ErrRejected", err)
	}
	time.Sleep(20 * time.Millisecond)
	l.Release()
	if q := <-got; q < 15*time.Millisecond {
		t.Fatalf("queued %v, want at least 15ms", q)
	}
	if l.InService() != 1 {
		t.Fatalf("in service %d", l.InService())
	}
	l.Release()
}

func TestQueueTimeoutAndCancel(t *testing.T) {
	l := New(1, 4, 20*time.Millisecond)
	if _, err := l.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	if q, err := l.Acquire(context.Background()); !errors.Is(err, ErrRejected) || q < 15*time.Millisecond {
		t.Fatalf("timeout: %v after %v", err, q)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := l.Acquire(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled wait: %v", err)
	}
	if l.Waiting() != 0 {
		t.Fatalf("%d still waiting", l.Waiting())
	}
}
