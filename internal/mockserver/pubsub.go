package mockserver

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// pullWait is how long a pull waits for a message before answering with
// none, like the real service's pull without returnImmediately.
const pullWait = time.Second

type psMessage struct {
	Data        string `json:"data"`
	MessageID   string `json:"messageId"`
	PublishTime string `json:"publishTime"`
}

type subscription struct {
	topic string
	queue []psMessage
	// ready is closed and replaced whenever a message is queued.
	ready chan struct{}
	// Counts since the last reset (see SubscriptionStats).
	published, delivered, acked, dropped int64
	// al is the at-least-once state, with the pubsub section.
	al *alSub
}

// pubsubState is a Pub/Sub REST API in memory: topics, subscriptions
// bound to them, and at-most-once delivery (a pulled message is not
// redelivered) unless the pubsub section asks for at-least-once.
type pubsubState struct {
	mu     sync.Mutex
	topics map[string]bool
	subs   map[string]*subscription
	outst  map[string]struct{}
	limit  int
	seq    uint64
	// al delivers at least once (nil: at most once).
	al *atLeastOnce
}

func newPubSub(subs map[string]string, limit int) *pubsubState {
	p := &pubsubState{topics: map[string]bool{}, subs: map[string]*subscription{}, outst: map[string]struct{}{}, limit: limit}
	for sub, topic := range subs {
		p.topics[topic] = true
		p.subs[sub] = p.newSub(topic)
	}
	return p
}

func (p *pubsubState) newSub(topic string) *subscription {
	s := &subscription{topic: topic, ready: make(chan struct{})}
	if p.al != nil {
		s.al = newALSub()
	}
	return s
}

// atLeastOnce turns on at-least-once delivery; call it before serving.
func (p *pubsubState) atLeastOnce(d *Delivery, seed uint64) {
	p.al = newAtLeastOnce(d, seed)
	if p.al != nil {
		for _, s := range p.subs {
			s.al = newALSub()
		}
	}
}

func (p *pubsubState) publish(topic string, msgs []psMessage) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.topics[topic] = true
	ids := make([]string, len(msgs))
	now := time.Now().UTC().Format(time.RFC3339Nano)
	for i := range msgs {
		p.seq++
		msgs[i].MessageID = strconv.FormatUint(p.seq, 10)
		msgs[i].PublishTime = now
		ids[i] = msgs[i].MessageID
	}
	for _, s := range p.subs {
		if s.topic != topic {
			continue
		}
		s.queue = append(s.queue, msgs...)
		s.published += int64(len(msgs))
		if over := len(s.queue) - p.limit; over > 0 {
			if s.al != nil {
				for _, m := range s.queue[:over] {
					delete(s.al.state, m.MessageID)
				}
			}
			s.queue = append(s.queue[:0:0], s.queue[over:]...)
			s.dropped += int64(over)
		}
		s.wake()
	}
	return ids
}

// wake tells every waiting pull that s's queue has messages.
func (s *subscription) wake() {
	close(s.ready)
	s.ready = make(chan struct{})
}

// nextDue is how long until sub's earliest ack deadline returns a
// message to its queue; ok is false when no delivery is outstanding.
func (p *pubsubState) nextDue(sub string) (d time.Duration, ok bool) {
	if p.al == nil {
		return 0, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if s := p.subs[sub]; s != nil {
		// Deadlines are in delivery order; an acknowledged one is gone
		// from out.
		for _, id := range s.al.order {
			if f := s.al.out[id]; f != nil {
				return time.Until(f.deadline), true
			}
		}
	}
	return 0, false
}

// take removes up to n messages from sub; ok is false for an unknown
// subscription. ready is closed when more arrive.
func (p *pubsubState) take(sub string, n int) (msgs []psMessage, ackIDs []string, ready <-chan struct{}, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.subs[sub]
	if s == nil {
		return nil, nil, nil, false
	}
	var now time.Time
	if p.al != nil {
		now = time.Now()
		p.al.expire(s, now)
	}
	if n > len(s.queue) {
		n = len(s.queue)
	}
	msgs = append([]psMessage(nil), s.queue[:n]...)
	s.queue = s.queue[n:]
	s.delivered += int64(n)
	if p.al != nil {
		return msgs, p.al.deliver(sub, s, msgs, now), s.ready, true
	}
	for _, m := range msgs {
		id := sub + ":" + m.MessageID
		ackIDs = append(ackIDs, id)
		if len(p.outst) < p.limit {
			p.outst[id] = struct{}{}
		}
	}
	return msgs, ackIDs, s.ready, true
}

// ack forgets acknowledged messages, counting each still outstanding
// against its subscription. With at-least-once delivery an ack of a
// delivery whose deadline passed is ignored.
func (p *pubsubState) ack(ids []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.al != nil {
		for _, id := range ids {
			if s := p.subs[subOf(id)]; s != nil && s.al != nil {
				p.al.ack(s, id)
			}
		}
		return
	}
	for _, id := range ids {
		if _, ok := p.outst[id]; !ok {
			continue
		}
		delete(p.outst, id)
		name, _, _ := strings.Cut(id, ":")
		if s := p.subs[name]; s != nil {
			s.acked++
		}
	}
}

// snapshot is every subscription's counts.
func (p *pubsubState) snapshot() map[string]SubscriptionStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make(map[string]SubscriptionStats, len(p.subs))
	now := time.Now()
	for name, s := range p.subs {
		st := SubscriptionStats{Published: s.published, Delivered: s.delivered, Acked: s.acked, Dropped: s.dropped}
		if s.al != nil {
			p.al.expire(s, now)
			st.Outstanding = int64(len(s.al.out))
			st.Redelivered, st.Duplicates, st.Expired, st.DeadLettered = s.al.redelivered, s.al.duplicates, s.al.expired, s.al.deadLettered
		}
		st.Backlog = int64(len(s.queue))
		out[name] = st
	}
	return out
}

// reset zeroes the counts; the backlog carries over as published, so
// published = delivered + backlog + dropped still holds.
func (p *pubsubState) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range p.subs {
		s.published, s.delivered, s.acked, s.dropped = int64(len(s.queue)), 0, 0, 0
		if s.al != nil {
			s.published += int64(len(s.al.out))
			s.al.redelivered, s.al.duplicates, s.al.expired, s.al.deadLettered = 0, 0, 0, 0
		}
	}
}

func (s *Server) pubsubRoutes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("Ok\n")) })
	mux.HandleFunc("/v1/projects/{project}/topics/{topic}", s.handleTopic)
	mux.HandleFunc("/v1/projects/{project}/subscriptions/{sub}", s.handleSubscription)
	return mux
}

// scriptedPS answers a scripted error (kind status) the Pub/Sub way.
func scriptedPS(w http.ResponseWriter, f *failure) {
	if f.retryAfter != "" {
		w.Header().Set("Retry-After", f.retryAfter)
	}
	psError(w, f.status, "scripted failure")
}

func psError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"error": map[string]any{"code": status, "message": msg}})
}

func splitAction(seg string) (name, action string) {
	name, action, _ = strings.Cut(seg, ":")
	return name, action
}

func (s *Server) handleTopic(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	topic, action := splitAction(r.PathValue("topic"))
	switch {
	case r.Method == http.MethodPut && action == "":
		s.pubsub.mu.Lock()
		s.pubsub.topics[topic] = true
		s.pubsub.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]string{"name": "projects/" + r.PathValue("project") + "/topics/" + topic})
	case r.Method == http.MethodPost && action == "publish":
		raw, _ := readBody(r)
		start := time.Now()
		var req struct {
			Messages []psMessage `json:"messages"`
		}
		if json.Unmarshal(raw, &req) != nil || len(req.Messages) == 0 {
			psError(w, http.StatusBadRequest, "publish needs messages")
			s.stats.Observe(EPPubSubPublish, Observation{Service: time.Since(start), Total: time.Since(entry), Failed: true, Kind: statusKey(http.StatusBadRequest), In: len(raw)})
			return
		}
		o, err := s.work(r.Context(), EPPubSubPublish)
		if rejected(err) {
			psError(w, s.beh.overflowStatus(EPPubSubPublish), "over capacity")
			s.stats.Observe(EPPubSubPublish, Observation{Service: time.Since(start) - o.queued, Queue: o.queued, Total: time.Since(entry), Rejected: true, Kind: "rejected", In: len(raw)})
			return
		}
		if err != nil {
			s.cancelled(EPPubSubPublish, entry, start, o.queued, len(raw))
			return
		}
		if o.fail != nil {
			scriptedPS(w, o.fail)
			s.stats.Observe(EPPubSubPublish, Observation{Service: time.Since(start) - o.queued, Queue: o.queued, Total: time.Since(entry), Failed: true, Kind: o.fail.key, Stall: o.stall, In: len(raw)})
			return
		}
		ids := s.pubsub.publish(topic, req.Messages)
		out, _ := json.Marshal(map[string]any{"messageIds": ids})
		service := time.Since(start) - o.queued
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(out)
		s.stats.Observe(EPPubSubPublish, Observation{Service: service, Queue: o.queued, Total: time.Since(entry), Stall: o.stall, In: len(raw), Out: len(out)})
	default:
		psError(w, http.StatusNotFound, "unsupported topic method")
	}
}

func (s *Server) handleSubscription(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	sub, action := splitAction(r.PathValue("sub"))
	switch {
	case r.Method == http.MethodPut && action == "":
		raw, _ := readBody(r)
		var req struct {
			Topic string `json:"topic"`
		}
		_ = json.Unmarshal(raw, &req)
		topic := req.Topic[strings.LastIndexByte(req.Topic, '/')+1:]
		if topic == "" {
			psError(w, http.StatusBadRequest, "subscription needs a topic")
			return
		}
		s.pubsub.mu.Lock()
		if s.pubsub.subs[sub] == nil {
			s.pubsub.subs[sub] = s.pubsub.newSub(topic)
		}
		s.pubsub.topics[topic] = true
		s.pubsub.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]string{"name": "projects/" + r.PathValue("project") + "/subscriptions/" + sub, "topic": req.Topic})
	case r.Method == http.MethodPost && action == "pull":
		s.handlePull(w, r, entry, sub)
	case r.Method == http.MethodPost && action == "acknowledge":
		raw, _ := readBody(r)
		var req struct {
			AckIDs []string `json:"ackIds"`
		}
		_ = json.Unmarshal(raw, &req)
		s.pubsub.ack(req.AckIDs)
		writeJSON(w, http.StatusOK, map[string]any{})
	default:
		psError(w, http.StatusNotFound, "unsupported subscription method")
	}
}

func (s *Server) handlePull(w http.ResponseWriter, r *http.Request, entry time.Time, sub string) {
	raw, _ := readBody(r)
	start := time.Now()
	var req struct {
		MaxMessages int `json:"maxMessages"`
	}
	_ = json.Unmarshal(raw, &req)
	if req.MaxMessages < 1 {
		req.MaxMessages = 1
	}
	o, err := s.work(r.Context(), EPPubSubPull)
	if rejected(err) {
		psError(w, s.beh.overflowStatus(EPPubSubPull), "over capacity")
		s.stats.Observe(EPPubSubPull, Observation{Service: time.Since(start) - o.queued, Queue: o.queued, Total: time.Since(entry), Rejected: true, Kind: "rejected", In: len(raw)})
		return
	}
	if err != nil {
		s.cancelled(EPPubSubPull, entry, start, o.queued, len(raw))
		return
	}
	if o.fail != nil {
		scriptedPS(w, o.fail)
		s.stats.Observe(EPPubSubPull, Observation{Service: time.Since(start) - o.queued, Queue: o.queued, Total: time.Since(entry), Failed: true, Kind: o.fail.key, Stall: o.stall, In: len(raw)})
		return
	}
	deadline := time.NewTimer(pullWait)
	defer deadline.Stop()
	type received struct {
		AckID   string    `json:"ackId"`
		Message psMessage `json:"message"`
	}
	var got []received
	for {
		msgs, ids, ready, ok := s.pubsub.take(sub, req.MaxMessages)
		if !ok {
			psError(w, http.StatusNotFound, "Subscription does not exist: "+sub)
			s.stats.Observe(EPPubSubPull, Observation{Service: time.Since(start) - o.queued, Queue: o.queued, Total: time.Since(entry), Failed: true, Kind: statusKey(http.StatusNotFound), Stall: o.stall, In: len(raw)})
			return
		}
		for i, m := range msgs {
			got = append(got, received{AckID: ids[i], Message: m})
		}
		if len(got) > 0 {
			break
		}
		// A delivery whose ack deadline passes comes back to the queue
		// with nothing to announce it: look again then.
		var due <-chan time.Time
		if d, ok := s.pubsub.nextDue(sub); ok {
			due = time.After(d)
		}
		select {
		case <-ready:
			continue
		case <-due:
			continue
		case <-deadline.C:
		case <-r.Context().Done():
			return
		}
		break
	}
	out, _ := json.Marshal(map[string]any{"receivedMessages": got})
	service := time.Since(start) - o.queued
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(out)
	// An empty pull is not a server error: the client decides what nothing
	// to read means.
	s.stats.Observe(EPPubSubPull, Observation{Service: service, Queue: o.queued, Total: time.Since(entry), Stall: o.stall, In: len(raw), Out: len(out)})
}
