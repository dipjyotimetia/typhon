package mockserver

import (
	"errors"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"
)

// Delivery makes the Pub/Sub mock deliver at least once, as the real
// service does: a pulled message is outstanding until acknowledged, and
// goes back to the head of its subscription's queue when its ack deadline
// passes; an acknowledgement is lost now and then (the message is
// delivered again); past MaxDeliveryAttempts a message is dead-lettered.
type Delivery struct {
	// AckDeadline is how long a delivery waits for its ack (default 10s).
	AckDeadline Duration `json:"ackDeadline,omitempty" yaml:"ackDeadline,omitempty"`
	// DuplicateRate is the share of acks lost: the message is delivered
	// once more.
	DuplicateRate float64 `json:"duplicateRate,omitempty" yaml:"duplicateRate,omitempty"`
	// MaxDeliveryAttempts drops a message whose deadline passed this many
	// times (0: never).
	MaxDeliveryAttempts int `json:"maxDeliveryAttempts,omitempty" yaml:"maxDeliveryAttempts,omitempty"`
}

func (d *Delivery) validate() error {
	if d == nil {
		return nil
	}
	if d.AckDeadline != 0 && d.AckDeadline < Duration(time.Millisecond) {
		return errors.New("ackDeadline must be at least 1ms")
	}
	if !(d.DuplicateRate >= 0 && d.DuplicateRate <= 1) {
		return errors.New("duplicateRate must be within 0..1")
	}
	if d.MaxDeliveryAttempts < 0 {
		return errors.New("maxDeliveryAttempts must not be negative")
	}
	return nil
}

// atLeastOnce is the delivery state shared by the subscriptions; it is
// guarded by pubsubState.mu.
type atLeastOnce struct {
	deadline    time.Duration
	dupRate     float64
	maxAttempts int
	rng         *rand.Rand
}

func newAtLeastOnce(d *Delivery, seed uint64) *atLeastOnce {
	if d == nil {
		return nil
	}
	a := &atLeastOnce{deadline: d.AckDeadline.d(), dupRate: d.DuplicateRate, maxAttempts: d.MaxDeliveryAttempts,
		rng: rand.New(rand.NewPCG(streamSeed(seed, EPPubSubPull+"#dup")))}
	if a.deadline == 0 {
		a.deadline = 10 * time.Second
	}
	return a
}

// inflight is one delivery waiting for its ack.
type inflight struct {
	msg      psMessage
	deadline time.Time
}

// msgState is a message's deliveries so far, and whether its ack was
// already lost once.
type msgState struct {
	attempts int
	duped    bool
}

// alSub is a subscription's at-least-once state.
type alSub struct {
	out                                            map[string]*inflight // by ack ID
	order                                          []string             // ack IDs in deadline order
	state                                          map[string]*msgState // by message ID
	redelivered, duplicates, expired, deadLettered int64
}

func newALSub() *alSub {
	return &alSub{out: map[string]*inflight{}, state: map[string]*msgState{}}
}

// expire returns the deliveries whose deadline passed by now to the head
// of s's queue, or dead-letters them. Deadlines are in delivery order, so
// it stops at the first one still running.
func (a *atLeastOnce) expire(s *subscription, now time.Time) {
	al := s.al
	var back []psMessage
	i := 0
	for ; i < len(al.order); i++ {
		id := al.order[i]
		f := al.out[id]
		if f == nil {
			continue // acknowledged
		}
		if f.deadline.After(now) {
			break
		}
		delete(al.out, id)
		al.expired++
		st := al.state[f.msg.MessageID]
		if a.maxAttempts > 0 && st != nil && st.attempts >= a.maxAttempts {
			al.deadLettered++
			delete(al.state, f.msg.MessageID)
			continue
		}
		back = append(back, f.msg)
	}
	al.order = al.order[i:]
	if len(al.order) == 0 {
		al.order = nil
	}
	if len(back) > 0 {
		s.queue = append(back, s.queue...)
	}
}

// deliver records msgs, taken from sub's queue, as outstanding and
// returns their ack IDs: sub:messageId:attempt, so an ack of an expired
// delivery is ignored.
func (a *atLeastOnce) deliver(sub string, s *subscription, msgs []psMessage, now time.Time) []string {
	al := s.al
	ids := make([]string, len(msgs))
	for i, m := range msgs {
		st := al.state[m.MessageID]
		if st == nil {
			st = &msgState{}
			al.state[m.MessageID] = st
		}
		st.attempts++
		if st.attempts > 1 {
			al.redelivered++
		}
		id := sub + ":" + m.MessageID + ":" + strconv.Itoa(st.attempts)
		al.out[id] = &inflight{msg: m, deadline: now.Add(a.deadline)}
		al.order = append(al.order, id)
		ids[i] = id
	}
	return ids
}

// ack acknowledges one delivery of s; a lost ack (duplicateRate, once per
// message) puts the message back at the head of the queue instead.
func (a *atLeastOnce) ack(s *subscription, id string) {
	al := s.al
	f := al.out[id]
	if f == nil {
		return
	}
	delete(al.out, id)
	st := al.state[f.msg.MessageID]
	if a.dupRate > 0 && st != nil && !st.duped && a.rng.Float64() < a.dupRate {
		st.duped = true
		al.duplicates++
		s.queue = append([]psMessage{f.msg}, s.queue...)
		s.wake()
		return
	}
	s.acked++
	delete(al.state, f.msg.MessageID)
}

// subOf is the subscription an ack ID names.
func subOf(id string) string {
	name, _, _ := strings.Cut(id, ":")
	return name
}
