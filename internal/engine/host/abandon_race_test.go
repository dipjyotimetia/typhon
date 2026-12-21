package host

import (
	"testing"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
)

// Regression: when the receive loop took an op's waiter (to deliver its
// outcome) just before the caller gave up, abandon marked the op
// abandoned anyway: it stayed unanswered forever and its outcome was lost.
// abandon now refuses, and the caller reads the outcome.
func TestAbandonAfterReceiveLoopTookWaiter(t *testing.T) {
	a := &adapter{onLate: func(string, *adapterv1.Outcome, bool) {}}
	ch := make(chan *adapterv1.Outcome, 1)
	a.pending = map[uint64]chan *adapterv1.Outcome{7: ch}
	delete(a.pending, 7) // the receive loop took it
	if a.abandon(7, true) {
		t.Fatal("abandoned an op whose outcome is being delivered")
	}
	if len(a.abandoned) != 0 {
		t.Fatalf("abandoned %v", a.abandoned)
	}
	a.pending[8] = ch
	if !a.abandon(8, true) || !a.abandoned[8] {
		t.Fatal("a waiting op was not abandoned")
	}
}
