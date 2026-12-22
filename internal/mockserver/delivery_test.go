package mockserver

import (
	"testing"
	"time"
)

func invariant(t *testing.T, st SubscriptionStats) {
	t.Helper()
	if st.Published != st.Acked+st.Backlog+st.Outstanding+st.Dropped+st.DeadLettered {
		t.Fatalf("published %d != acked + backlog + outstanding + dropped + deadLettered: %+v", st.Published, st)
	}
}

// An unacknowledged delivery comes back after its deadline, an ack of the
// expired delivery is ignored, and a message is dead-lettered past
// maxDeliveryAttempts.
func TestAtLeastOnceRedelivers(t *testing.T) {
	p := newPubSub(map[string]string{"s": "t"}, 100)
	p.atLeastOnce(&Delivery{AckDeadline: Duration(20 * time.Millisecond), MaxDeliveryAttempts: 2}, 1)
	p.publish("t", []psMessage{{Data: "a"}, {Data: "b"}})
	msgs, ids, _, _ := p.take("s", 2)
	if len(msgs) != 2 {
		t.Fatalf("took %d", len(msgs))
	}
	p.ack(ids[:1]) // a is acked, b is not
	invariant(t, p.snapshot()["s"])
	time.Sleep(30 * time.Millisecond)
	again, ids2, _, _ := p.take("s", 2)
	if len(again) != 1 || again[0].Data != "b" {
		t.Fatalf("redelivered %v", again)
	}
	p.ack(ids[1:]) // the expired delivery's ack is ignored
	st := p.snapshot()["s"]
	if st.Acked != 1 || st.Redelivered != 1 || st.Expired != 1 || st.Outstanding != 1 || st.Delivered != 3 {
		t.Fatalf("after redelivery %+v", st)
	}
	invariant(t, st)
	time.Sleep(30 * time.Millisecond)
	st = p.snapshot()["s"]
	if st.DeadLettered != 1 || st.Outstanding != 0 || st.Backlog != 0 {
		t.Fatalf("after the second deadline %+v", st)
	}
	invariant(t, st)
	p.ack(ids2) // too late too
	if st := p.snapshot()["s"]; st.Acked != 1 {
		t.Fatalf("a late ack counted: %+v", st)
	}
}

// A lost ack delivers the message once more; the seeded stream decides
// which, so the count repeats.
func TestAtLeastOnceDuplicates(t *testing.T) {
	run := func() SubscriptionStats {
		p := newPubSub(map[string]string{"s": "t"}, 10_000)
		p.atLeastOnce(&Delivery{DuplicateRate: 0.1}, 7)
		msgs := make([]psMessage, 2000)
		p.publish("t", msgs)
		for {
			got, ids, _, _ := p.take("s", 50)
			if len(got) == 0 {
				break
			}
			p.ack(ids)
		}
		return p.snapshot()["s"]
	}
	a, b := run(), run()
	if a != b {
		t.Fatalf("not repeatable: %+v vs %+v", a, b)
	}
	if a.Acked != 2000 || a.Duplicates < 150 || a.Duplicates > 250 || a.Redelivered != a.Duplicates || a.Delivered != 2000+a.Duplicates {
		t.Fatalf("%+v", a)
	}
	invariant(t, a)
}

// Without the section a pulled message is gone (at most once), as before.
func TestAtMostOnceByDefault(t *testing.T) {
	p := newPubSub(map[string]string{"s": "t"}, 100)
	p.atLeastOnce(nil, 1)
	p.publish("t", []psMessage{{Data: "a"}})
	_, ids, _, _ := p.take("s", 1)
	if ids[0] != "s:1" {
		t.Fatalf("ack id %q", ids[0])
	}
	if st := p.snapshot()["s"]; st.Redelivered != 0 || st.Outstanding != 0 || st.Backlog != 0 {
		t.Fatalf("%+v", st)
	}
}
