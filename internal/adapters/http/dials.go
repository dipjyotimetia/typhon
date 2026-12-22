package httpadapter

import (
	"cmp"
	"container/list"
	"context"
	"crypto/tls"
	"net"
	"net/http/httptrace"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dipjyotimetia/typhon/internal/adapters/connobs"
)

// Pending dials. When a pool has no idle connection net/http dials for
// every request, and finishes a dial even when another connection has
// served its request. A cleartext connect costs microseconds, but a TLS
// handshake costs about a millisecond of CPU on each side, so 6,000
// requests a second starting on an empty pool opened up to 6,300
// connections in 5 s where a few dozen do, and stalled the generator's
// scheduler for a second (which released more overdue arrivals, which
// dialled too).
//
// So the adapter bounds the TLS dials in progress per host. A request whose
// dial waits its turn takes the first connection that becomes free, as it
// would anyway (net/http queues it for one), and its dial is then abandoned
// before it opened anything. The wait is in the request's blocked phase and
// its latency.
//
// Over HTTP/2 this leaves many requests waiting for each new connection;
// h2conn.go keeps them within the streams the server takes.
//
// This is a bound on dials in progress, never on connections: a target that
// needs many gets them. The bound starts at one per CPU (a handshake is
// mostly CPU, so more would only take turns on it). While the oldest waiting
// dial has seen no connection come free for a dialTick, it doubles each tick
// if more dials at once would help:
//
//   - the dials wait for the network: they take no longer than a few of the
//     host's round trips (its fastest TCP connect), or none has connected
//     yet; or
//   - they take no longer than the fastest one did, so they do not slow
//     each other down.
//
// Up to a point: dials that wait for the network show nothing until they
// are back, two round trips after they were started, and doubling through
// that time opened 6,300 connections to a target 50 ms away at 6,000
// requests a second, where 300 do: seconds of this process's CPU. So the bound grows no
// further than what keeps a quarter of the CPUs busy with dials, from what a
// handshake has cost here and how long a dial waits for the network
// (cpuCapLocked).
//
// Otherwise a CPU, here or at the target, is what they wait for, and more
// of them would only make each slower: the bound stays, but not for ever.
// Once the oldest has waited dialMaxWait the bound grows every dialForceGap:
// it doubles up to the same cap, which rises with the age of a dial that
// hangs while none finishes, and beyond the cap it grows by what it started
// at. So every waiting dial starts in the end, and dials that hang after
// connecting, or a journey's forked branches, cannot block the others.
//
// It also doubles, at most every dialReview, while waiting serves nobody: fewer
// than a quarter as many waiting requests got a connection another one freed
// as had to dial after all. A target that closes every connection gets
// its dials unpaced within a second, for none of them can be saved.
//
// It does not apply where waiting cannot pay off: with connectionMode
// perUser no user can take another's connection, so each dial starts at
// once. Nor to cleartext, whose connects are cheap. An explicit
// max_pending_dials is the plan's own number: it covers every dial and never
// grows; 0 turns all of this off.
//
// It applies through a proxy as well (proxy.go), per target: a connection
// costs this process and the target the same handshake there, an HTTPS proxy
// one more and any proxy a connection of its own to the target, and a
// request takes a connection another one freed just the same. The tunnel
// counts as part of the TCP connect, so the round trips a dial is measured
// against are those to the target, not to a proxy next door.
const (
	minDials     = 2
	dialTick     = 20 * time.Millisecond
	dialMaxWait  = 250 * time.Millisecond
	dialForceGap = 50 * time.Millisecond
	// dialReview is how long the bound watches whether waiting pays off
	// before it doubles because it does not.
	dialReview = 100 * time.Millisecond
	// dialLate is how late a tick shows that this process is short of
	// CPU: its own delay, not the target, is then why no dial finished.
	dialLate = 10 * time.Millisecond
	// dialSlack is how much slower than the fastest dial seen the dials
	// of a tick may be, on average, before they count as contended.
	dialSlack = 2
	// handshakeCPU is what a handshake is taken to cost this process until
	// one was measured, and dialCPU what the rest of a new connection does
	// (the connect, its goroutines and buffers).
	handshakeCPU = time.Millisecond
	dialCPU      = 300 * time.Microsecond
	// dialCPUShare is the part of the CPUs dials may keep busy: one in
	// this many. The others send requests on the connections there are.
	dialCPUShare = 4
	// dialRTTs is how many round trips a dial takes when nothing but the
	// network holds it up: 2 with TLS 1.3, 3 with 1.2, and some room.
	dialRTTs = 4
	// dialWindow is how long a grown bound outlives the need for it: at
	// its end the bound falls to twice the most dials then in progress,
	// so a later storm (the target dropped every connection) meets it.
	dialWindow = 10 * time.Second
	// tlsHandshakeTimeout bounds one handshake, as net/http's default
	// transport does.
	tlsHandshakeTimeout = 10 * time.Second
)

// dialMode is what the adapter does with a host's dials.
type dialMode struct {
	base  int  // the bound to start at; 0 is no bound
	fixed bool // base is the plan's own and never grows
}

// dialModeFor reads max_pending_dials.
func dialModeFor(config map[string]string, perUser bool) (dialMode, error) {
	if raw := config["max_pending_dials"]; raw != "" {
		n, err := intConfig(config, "max_pending_dials", 0)
		return dialMode{base: n, fixed: true}, err
	}
	if perUser {
		return dialMode{}, nil
	}
	return dialMode{base: max(minDials, runtime.GOMAXPROCS(0))}, nil
}

// covers reports whether dials of this kind are bounded.
func (m dialMode) covers(overTLS bool) bool { return m.base > 0 && (overTLS || m.fixed) }

// dialGate bounds an adapter's dials in progress, per host and port.
type dialGate struct {
	mode  dialMode
	count connobs.Counter
	mu    sync.Mutex
	hosts map[string]*hostDials
}

func newDialGate(m dialMode, count connobs.Counter) *dialGate {
	return &dialGate{mode: m, count: count, hosts: map[string]*hostDials{}}
}

// hostDials is the gate of one host.
type hostDials struct {
	mode dialMode

	mu     sync.Mutex
	limit  int
	active list.List // of time.Time: when each dial in progress started
	queue  list.List // of *dialTicket, oldest first
	ticks  bool      // a tick is scheduled
	due    time.Time // when it should run
	forced time.Time // when the bound last grew for want of an answer

	// Of the current tick: dials that connected and their total time, and
	// whether a waiting dial's request ended before any connection came.
	done    int
	took    time.Duration
	starved bool
	// Of the run: the fastest dial and the fastest TCP connect.
	fastest, rtt time.Duration
	// compute is the least a dial's handshake took of this process's time,
	// and wait the least a dial waited for the network. Not averages: dials
	// that contend for a CPU, here or at the target, wait longer, and would
	// make room for more of them.
	compute, wait time.Duration
	last          time.Time // when a dial last finished

	// Since the review began: waiting requests that were served by a
	// connection another one freed, and that got to dial themselves.
	review      time.Time
	served, own int

	// Of the current window: its start and the most dials in progress.
	window time.Time
	peak   int
}

// dialTicket is one dial waiting its turn.
type dialTicket struct {
	since time.Time
	ready chan struct{} // closed when the dial may start
	// el is the ticket's place in the queue, then the dial's among those
	// in progress.
	el      *list.Element
	granted bool
}

func (g *dialGate) host(addr string) *hostDials {
	g.mu.Lock()
	defer g.mu.Unlock()
	h := g.hosts[addr]
	if h == nil {
		h = &hostDials{mode: g.mode, limit: g.mode.base, window: time.Now()}
		g.hosts[addr] = h
	}
	return h
}

// errDialAbandoned ends a dial whose request no longer waits for it, so no
// request sees it.
var errDialAbandoned = errDial("dial abandoned: its request no longer needs a connection")

type errDial string

func (e errDial) Error() string { return string(e) }

// dialSlot is one dial in progress. A nil dialSlot is an unbounded one.
type dialSlot struct {
	h     *hostDials
	el    *list.Element
	start time.Time
	// compute is the time the handshake spent other than waiting to read.
	compute time.Duration
}

// computed notes the dial's own time in its handshake with the target.
func (s *dialSlot) computed(d time.Duration) {
	if s != nil {
		s.compute = d
	}
}

// connected notes that the dial's TCP connect finished.
func (s *dialSlot) connected() {
	if s == nil {
		return
	}
	took := time.Since(s.start)
	s.h.mu.Lock()
	if s.h.rtt == 0 || took < s.h.rtt {
		s.h.rtt = took
	}
	s.h.mu.Unlock()
}

// leave ends the dial. ok says it connected (and shook hands).
func (s *dialSlot) leave(ok bool) {
	if s == nil {
		return
	}
	s.leaveAt(time.Now(), ok)
}

func (s *dialSlot) leaveAt(now time.Time, ok bool) {
	h, took := s.h, now.Sub(s.start)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.active.Remove(s.el)
	if ok {
		h.last = now
		h.done++
		h.took += took
		if h.fastest == 0 || took < h.fastest {
			h.fastest = took
		}
		if h.wait == 0 {
			// Whether connections are reused shows from the first one on.
			h.review, h.served, h.own = now, 0, 0
		}
		if wait := max(took-s.compute, 1); h.wait == 0 || wait < h.wait {
			h.wait = wait
		}
		if s.compute > 0 && (h.compute == 0 || s.compute < h.compute) {
			h.compute = s.compute
		}
	}
	h.grantLocked(now)
}

// enter waits until a dial to addr may start; the slot's leave must be
// called when it is over.
func (g *dialGate) enter(ctx context.Context, addr string) (*dialSlot, error) {
	w := waitOf(ctx)
	served, ended := w.gone()
	if isClosed(served) || isClosed(ended) {
		g.count.Abandon()
		return nil, errDialAbandoned
	}
	h := g.host(addr)
	t := h.join()
	if !isClosed(t.ready) {
		var err error
		select {
		case <-t.ready:
		case <-served:
			err = errDialAbandoned
		case <-ended:
			err = errDialAbandoned
		case <-ctx.Done():
			err = ctx.Err()
		}
		if err != nil {
			h.quit(t, !isClosed(served))
			g.count.Abandon()
			return nil, err
		}
	}
	return &dialSlot{h: h, el: t.el, start: time.Now()}, nil
}

// join starts a dial (its ticket is ready) or queues it.
func (h *hostDials) join() *dialTicket { return h.joinAt(time.Now()) }

func (h *hostDials) joinAt(now time.Time) *dialTicket {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.shrinkLocked(now)
	h.reviewLocked(now)
	t := &dialTicket{since: now, ready: make(chan struct{})}
	t.el = h.queue.PushBack(t)
	h.grantLocked(now)
	if !t.granted && !h.ticks && !h.mode.fixed {
		h.ticks = true
		h.startTickLocked(now)
		time.AfterFunc(dialTick, h.tick)
	}
	return t
}

// reviewLocked raises the bound when waiting serves nobody (see the top of
// this file). It needs a few rounds of dials to judge by, and forgets what
// it counted before a quiet spell.
func (h *hostDials) reviewLocked(now time.Time) {
	// A connection to a distant target takes round trips to come back.
	age, span := now.Sub(h.review), max(dialReview, 2*h.wait)
	if h.mode.fixed || age < span {
		return
	}
	enough := h.own >= 2*h.limit
	if enough && age < 10*span && 4*h.served < h.own {
		h.limit = min(2*h.limit, 1<<20)
	}
	if enough || age >= 10*span {
		h.review, h.served, h.own = now, 0, 0
	}
}

// startTickLocked clears the tick's counts.
func (h *hostDials) startTickLocked(now time.Time) {
	h.done, h.took, h.starved = 0, 0, false
	h.due = now.Add(dialTick)
}

// grantLocked starts waiting dials while the bound allows.
func (h *hostDials) grantLocked(now time.Time) {
	for h.active.Len() < h.limit && h.queue.Len() > 0 {
		t := h.queue.Remove(h.queue.Front()).(*dialTicket)
		t.granted = true
		if now.After(t.since) {
			h.own++
		}
		t.el = h.active.PushBack(now)
		h.peak = max(h.peak, h.active.Len())
		close(t.ready)
	}
}

// quit takes back a dial that waited. starved says its request ended
// without a connection.
func (h *hostDials) quit(t *dialTicket, starved bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.starved = h.starved || starved
	if !starved {
		h.served++
	}
	if t.granted {
		h.active.Remove(t.el)
		h.grantLocked(time.Now())
		return
	}
	h.queue.Remove(t.el)
}

// tick raises the bound when waiting does not pay off (see the top of this
// file). It runs every dialTick while dials wait.
func (h *hostDials) tick() {
	if h.tickAt(time.Now()) {
		time.AfterFunc(dialTick, h.tick)
	}
}

// tickAt is the tick at now; it reports whether another must follow.
func (h *hostDials) tickAt(now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	head := h.queue.Front()
	if head == nil && !h.starved {
		h.ticks = false
		return false
	}
	var waited time.Duration
	if head != nil {
		waited = now.Sub(head.Value.(*dialTicket).since)
	}
	grow := (waited >= dialTick || h.starved) && now.Sub(h.due) < dialLate && h.moreHelpsLocked(now)
	force := waited >= dialMaxWait && now.Sub(h.forced) >= dialForceGap
	if limit := min(2*h.limit, h.cpuCapLocked(now)); (grow || force) && limit > h.limit {
		h.limit = limit
	} else if force {
		h.limit += h.mode.base
	}
	if force {
		h.forced = now
	}
	h.grantLocked(now)
	h.startTickLocked(now)
	return true
}

// moreHelpsLocked reports whether more dials at once would connect more:
// the ones in progress wait for the network, not for a CPU they share.
func (h *hostDials) moreHelpsLocked(now time.Time) bool {
	if h.rtt == 0 {
		return true // none has connected: a distant target, or a silent one
	}
	var took time.Duration
	if h.done > 0 {
		took = h.took / time.Duration(h.done)
	} else if front := h.active.Front(); front != nil {
		took = now.Sub(front.Value.(time.Time))
	}
	return took <= max(dialRTTs*h.rtt, dialSlack*h.fastest)
}

// cpuCapLocked is how many dials at once keep dialCPUShare of the CPUs busy:
// each needs one while it computes and none while it waits for the network.
func (h *hostDials) cpuCapLocked(now time.Time) int {
	cost, wait := cmp.Or(h.compute, handshakeCPU)+dialCPU, h.wait
	if front := h.active.Front(); front != nil && now.Sub(h.last) > dialMaxWait {
		// None is back yet, or for long: as far as is known, they take as
		// long as the oldest has.
		wait = max(wait, now.Sub(front.Value.(time.Time)))
	}
	n := int64(h.mode.base) * int64(wait+cost) / int64(dialCPUShare*cost)
	return int(min(max(n, int64(h.mode.base)), 1<<20))
}

// shrinkLocked lowers a grown bound that is no longer needed.
func (h *hostDials) shrinkLocked(now time.Time) {
	if h.mode.fixed || now.Sub(h.window) < dialWindow {
		return
	}
	h.limit = max(h.mode.base, min(h.limit, 2*h.peak))
	h.window, h.peak = now, h.active.Len()
}

// connWait says whether a request still waits for a connection, for the
// dial net/http started for it: the dial's context keeps the request's
// values but not its end. One per op; a redirect or a resend waits again.
type connWait struct {
	// h1 is set for a request net/http sends over HTTP/1.1 only.
	h1 bool

	mu sync.Mutex
	// got is that the current attempt has a connection, over that the op
	// ended. Their channels are made when a dial asks (gone), so a
	// request on a pooled connection makes none.
	got, over     bool
	served, ended chan struct{}
	// skip is how many TLSHandshakeDone calls net/http will make for
	// handshakes dialTLS already reported.
	skip int
	// turn ends the current attempt so that the request starts afresh
	// (roundTripH2). In that attempt, given is that it had a connection and
	// struck that one had no stream left for it.
	turn          context.CancelCauseFunc
	given, struck bool
}

type connWaitKey struct{}

func waitOf(ctx context.Context) *connWait {
	w, _ := ctx.Value(connWaitKey{}).(*connWait)
	return w
}

// gone returns channels closed when the current attempt has a connection
// and when the op is over; nil (never) without a connWait.
func (w *connWait) gone() (served, ended <-chan struct{}) {
	if w == nil {
		return nil, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.served == nil {
		w.served = make(chan struct{})
		if w.got {
			close(w.served)
		}
	}
	if w.ended == nil {
		w.ended = make(chan struct{})
		if w.over {
			close(w.ended)
		}
	}
	return w.served, w.ended
}

// attempt starts a fresh pass through net/http, which turn ends.
func (w *connWait) attempt(turn context.CancelCauseFunc) {
	w.mu.Lock()
	w.turn, w.given, w.struck = turn, false, false
	w.mu.Unlock()
}

// strike notes that the request was given a connection with no stream left.
func (w *connWait) strike() {
	w.mu.Lock()
	w.struck = w.struck || w.given
	w.mu.Unlock()
}

// turnAway ends the attempt if it was struck before. The caller calls it
// before anything of the attempt is sent.
func (w *connWait) turnAway() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.struck || w.turn == nil {
		return false
	}
	w.turn(errTurnedAway)
	return true
}

// want starts an attempt: the request asks for a connection.
func (w *connWait) want() {
	w.mu.Lock()
	if w.got {
		w.got, w.served = false, nil
	}
	w.mu.Unlock()
}

// serve notes that the attempt has a connection.
func (w *connWait) serve() {
	w.mu.Lock()
	w.given = true
	if !w.got {
		w.got = true
		if w.served != nil {
			close(w.served)
		}
	}
	w.mu.Unlock()
}

// end notes that the op is over.
func (w *connWait) end() {
	w.mu.Lock()
	if !w.over {
		w.over = true
		if w.ended != nil {
			close(w.ended)
		}
	}
	w.mu.Unlock()
}

// reported notes a handshake dialTLS reported that net/http will report
// again.
func (w *connWait) reported() {
	if w != nil {
		w.mu.Lock()
		w.skip++
		w.mu.Unlock()
	}
}

// repeated reports (once per reported) whether a TLSHandshakeDone repeats
// one already counted.
func (w *connWait) repeated() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.skip == 0 {
		return false
	}
	w.skip--
	return true
}

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// errTLSTimeout is a handshake that ran past tlsHandshakeTimeout.
type errTLSTimeout struct{}

func (errTLSTimeout) Error() string   { return "TLS handshake timeout" }
func (errTLSTimeout) Timeout() bool   { return true }
func (errTLSTimeout) Temporary() bool { return true }

// dialTLS connects and shakes hands with addr behind the gate, through a
// proxy if there is one, for Transport.DialTLSContext. The handshake is done
// here, not left to net/http, so that it is part of the bounded dial.
func (a *Adapter) dialTLS(ctx context.Context, g *dialGate, cfg *tls.Config, via proxyFunc, network, addr string) (net.Conn, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	hop, err := via.forTLS(ctx, addr)
	if err != nil {
		return nil, err
	}
	var slot *dialSlot
	if g.mode.covers(true) {
		if slot, err = g.enter(ctx, addr); err != nil {
			return nil, err
		}
	}
	ok := false
	defer func() { slot.leave(ok) }()
	var raw net.Conn
	if hop != nil {
		raw, err = a.dialTunnel(ctx, hop, cfg, network, addr)
	} else {
		raw, err = a.dialContext(ctx, network, addr)
	}
	if err != nil {
		return nil, err
	}
	slot.connected()
	cfg = cfg.Clone()
	switch {
	case ctx.Value(plainTargetKey{}) != nil: // an HTTPS proxy, for an http target
		cfg.ServerName, cfg.NextProtos = host, nil
	case cfg.ServerName == "":
		cfg.ServerName = host
	}
	w := waitOf(ctx)
	if w != nil && w.h1 {
		cfg.NextProtos = nil
	}
	c, compute, err := a.shake(ctx, raw, cfg)
	slot.computed(compute)
	if err != nil {
		return nil, err
	}
	if trace := httptrace.ContextClientTrace(ctx); trace != nil && trace.TLSHandshakeDone != nil {
		// net/http reports the finished handshake to the trace again.
		w.reported()
	}
	ok = true
	if c.ConnectionState().NegotiatedProtocol == "h2" {
		return newH2Conn(c), nil
	}
	return c, nil
}

// shake makes the TLS handshake over raw, which it closes on failure, and
// reports it to the request's trace. compute is the time it took other than
// waiting for the peer. cfg is the caller's to give away.
func (a *Adapter) shake(ctx context.Context, raw net.Conn, cfg *tls.Config) (_ *tls.Conn, compute time.Duration, _ error) {
	a.certs.Apply(cfg)
	trace := httptrace.ContextClientTrace(ctx)
	a.conns.Handshaking()
	if trace != nil && trace.TLSHandshakeStart != nil {
		trace.TLSHandshakeStart()
	}
	timed := &timedConn{Conn: raw}
	timed.run()
	c := tls.Client(timed, cfg)
	hctx, cancel := context.WithTimeout(ctx, tlsHandshakeTimeout)
	defer cancel()
	start := time.Now()
	err := c.HandshakeContext(hctx)
	compute = time.Since(start) - timed.stop()
	a.nanos.Add(connobs.HandshakeCPU, timed.cpu)
	if err != nil && hctx.Err() == context.DeadlineExceeded && ctx.Err() == nil {
		err = errTLSTimeout{}
	}
	var cs tls.ConnectionState
	if err == nil {
		cs = c.ConnectionState()
	} else {
		_ = raw.Close()
	}
	if trace != nil && trace.TLSHandshakeDone != nil {
		trace.TLSHandshakeDone(cs, err)
	}
	if err != nil {
		return nil, compute, err
	}
	return c, compute, nil
}

// timedConn measures how long a handshake waits to read, and the CPU time it
// takes between its reads. The time between reads is not that: with every CPU
// busy a handshake waits for one there too, and those waits would add up to
// more than the process used. The goroutine that makes the handshake makes
// its reads, and keeps its thread between them, whose clock it is.
type timedConn struct {
	net.Conn
	over   atomic.Bool
	waited atomic.Int64

	cpu, from time.Duration
	clocked   bool
}

// run starts a stretch of the handshake's own work, pause ends it.
func (c *timedConn) run() {
	runtime.LockOSThread()
	c.from, c.clocked = threadCPU()
}

func (c *timedConn) pause() {
	if now, ok := threadCPU(); ok && c.clocked {
		c.cpu += now - c.from
	}
	runtime.UnlockOSThread()
}

func (c *timedConn) Read(b []byte) (int, error) {
	if c.over.Load() {
		return c.Conn.Read(b)
	}
	c.pause()
	start := time.Now()
	n, err := c.Conn.Read(b)
	c.run()
	c.waited.Add(int64(time.Since(start)))
	return n, err
}

// stop ends the measurement and returns the time waited.
func (c *timedConn) stop() time.Duration {
	c.over.Store(true)
	c.pause()
	return time.Duration(c.waited.Load())
}

// NetConn returns the wrapped connection.
func (c *timedConn) NetConn() net.Conn { return c.Conn }

// dialPlain is dialContext behind the gate when an explicit bound covers
// cleartext dials.
func (a *Adapter) dialPlain(ctx context.Context, g *dialGate, network, addr string) (net.Conn, error) {
	if !g.mode.covers(false) {
		return a.dialContext(ctx, network, addr)
	}
	slot, err := g.enter(ctx, addr)
	if err != nil {
		return nil, err
	}
	c, err := a.dialContext(ctx, network, addr)
	slot.leave(err == nil)
	return c, err
}
