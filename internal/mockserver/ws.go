package mockserver

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// wsTracker counts the chat's sessions and draws their lifetimes and push
// spacing, each from its own seeded stream.
type wsTracker struct {
	active, peak, refused atomic.Int64
	mu                    sync.Mutex
	closes                map[string]int64
	session, push         *stream
	pushFrame             []byte
}

func newWSTracker(c *WSConn, seed uint64) *wsTracker {
	t := &wsTracker{
		session: &stream{rng: rand.New(rand.NewPCG(streamSeed(seed, "ws#session")))},
		push:    &stream{rng: rand.New(rand.NewPCG(streamSeed(seed, "ws#push")))},
	}
	if c != nil && c.Push != nil {
		t.pushFrame = pushFrame(c.Push.Size)
	}
	return t
}

// pushFrame is another user's message, padded to size bytes.
func pushFrame(size int) []byte {
	b := []byte(`{"type":"msg","from":"user_peer","text":"`)
	for len(b) < size-2 {
		b = append(b, 'x')
	}
	return append(b, '"', '}')
}

func (t *wsTracker) draw(st *stream, l Latency) time.Duration {
	st.mu.Lock()
	defer st.mu.Unlock()
	return l.draw(st.rng)
}

func (t *wsTracker) closed(key string) {
	t.active.Add(-1)
	t.mu.Lock()
	if t.closes == nil {
		t.closes = map[string]int64{}
	}
	t.closes[key]++
	t.mu.Unlock()
}

func (t *wsTracker) reset() {
	t.refused.Store(0)
	t.peak.Store(t.active.Load())
	t.mu.Lock()
	t.closes = nil
	t.mu.Unlock()
}

func (t *wsTracker) snapshot() *WSStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := &WSStats{Active: t.active.Load(), Peak: t.peak.Load(), Refused: t.refused.Load()}
	if t.closes != nil {
		out.ClosesByCode = maps.Clone(t.closes)
	}
	return out
}

// admit counts a new session, or refuses it past max (0: no limit).
func (t *wsTracker) admit(maxConns int) bool {
	n := t.active.Add(1)
	if maxConns > 0 && n > int64(maxConns) {
		t.active.Add(-1)
		t.refused.Add(1)
		return false
	}
	for {
		p := t.peak.Load()
		if n <= p || t.peak.CompareAndSwap(p, n) {
			return true
		}
	}
}

// handleChat is a WebSocket chat room of one: a message containing "join"
// is answered {"type":"joined"}, any other with {"type":"ack","echo":...},
// each after ws.message's service time. The ws section adds server pings,
// idle and maximum-session closes, unsolicited pushes and a session cap.
func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	maxConns := 0
	if s.cfg.WS != nil {
		maxConns = s.cfg.WS.MaxConns
	}
	if !s.ws.admit(maxConns) {
		http.Error(w, "too many sessions", http.StatusServiceUnavailable)
		s.stats.Observe(EPWSConnect, Observation{Service: time.Since(entry), Total: time.Since(entry), Failed: true, Kind: "refused"})
		return
	}
	admitted := true
	defer func() {
		if admitted {
			s.ws.active.Add(-1)
		}
	}()
	o, err := s.work(r.Context(), EPWSConnect)
	if rejected(err) {
		s.rejectHTTP(w, entry, entry, EPWSConnect, 0, o.queued)
		return
	}
	if err != nil {
		s.cancelled(EPWSConnect, entry, entry, o.queued, 0)
		return
	}
	if o.fail != nil {
		if o.fail.kind != "status" {
			s.failHTTP(w, entry, entry, EPWSConnect, 0, o, 0, nil)
			return
		}
		if o.fail.retryAfter != "" {
			w.Header().Set("Retry-After", o.fail.retryAfter)
		}
		http.Error(w, "scripted failure", o.fail.status)
		s.stats.Observe(EPWSConnect, Observation{Service: time.Since(entry) - o.queued, Queue: o.queued, Total: time.Since(entry), Failed: true, Kind: o.fail.key, Stall: o.stall})
		return
	}
	hw := &closeWatcher{ResponseWriter: w}
	c, err := websocket.Accept(hw, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	service := time.Since(entry) - o.queued
	kind := ""
	if err != nil {
		kind = "upgrade"
	}
	s.stats.Observe(EPWSConnect, Observation{Service: service, Queue: o.queued, Total: time.Since(entry), Failed: err != nil, Kind: kind, Stall: o.stall})
	if err != nil {
		return
	}
	defer c.CloseNow()
	admitted = false // the session's end is counted by closed
	ss := &wsSession{s: s, c: c, wire: hw.wire, cfg: s.cfg.WS}
	s.ws.closed(ss.run(r.Context()))
}

// wsFrame is one message for the session's writer, recorded once written.
type wsFrame struct {
	data  []byte
	ep    string
	start time.Time
	obs   Observation
}

// wsSession is one chat session. Without the ws section the reader
// writes its answers itself, as before; with it a writer goroutine owns
// the socket's writes, fed through a queue of 16 frames (a full queue is
// a slow consumer: the session is closed with 1008), and a supervisor
// closes idle and expired sessions and pushes messages.
type wsSession struct {
	s *Server
	c *websocket.Conn
	// wire says whether the server's close went out before the client's
	// came in.
	wire     *closeWire
	cfg      *WSConn
	out      chan wsFrame
	lastRead atomic.Int64
	closing  atomic.Bool
	closedBy atomic.Pointer[wsClose]
}

// wsClose is a close the server asked for: its closesByCode key, the code
// of the close frame the closing handshake read (-1: none, or the
// session's reader read it, or it echoed the server's), and whether the
// server's own close frame went out before the client's came in.
type wsClose struct {
	key       string
	received  websocket.StatusCode
	sentFirst bool
}

// closeWire is a session's connection. The library sends one close frame,
// the server's or the answer to the client's, and does not say which; the
// close code cannot tell, since a client may answer with its own or close
// with the server's.
type closeWire struct {
	net.Conn
	// frame is the server's close frame, set before it may be written.
	frame atomic.Pointer[[]byte]
	// sent is set as frame is written, readAfter once anything came in
	// after that. A client's close is the last thing it sends, so without
	// readAfter it had already arrived.
	sent, readAfter atomic.Bool
}

// expect names the close frame the server is about to ask for. It is as the
// library writes it: unfragmented, unmasked, in one write.
func (w *closeWire) expect(code websocket.StatusCode, reason string) {
	b := binary.BigEndian.AppendUint16([]byte{0x88, byte(2 + len(reason))}, uint16(code))
	b = append(b, reason...)
	w.frame.Store(&b)
}

func (w *closeWire) Write(b []byte) (int, error) {
	if f := w.frame.Load(); f != nil && bytes.Equal(b, *f) {
		w.sent.Store(true)
	}
	return w.Conn.Write(b)
}

func (w *closeWire) Read(b []byte) (int, error) {
	n, err := w.Conn.Read(b)
	if n > 0 && w.sent.Load() {
		w.readAfter.Store(true)
	}
	return n, err
}

// closeWatcher hands the upgrade a connection wrapped in a closeWire.
type closeWatcher struct {
	http.ResponseWriter
	wire *closeWire
}

func (w *closeWatcher) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	w.wire = &closeWire{Conn: c}
	if err := rw.Writer.Flush(); err != nil {
		c.Close()
		return nil, nil, err
	}
	rw.Writer.Reset(w.wire)
	return w.wire, rw, nil
}

// closeWith closes the session once, with code, and remembers why. It
// returns when the connection is closed.
func (ss *wsSession) closeWith(code websocket.StatusCode, reason, key string) {
	if !ss.closing.CompareAndSwap(false, true) {
		return
	}
	by := wsClose{key: key, received: -1}
	if key == "reset" {
		_ = ss.c.CloseNow()
	} else {
		if ss.wire != nil {
			ss.wire.expect(code, reason)
		}
		by.received = websocket.CloseStatus(ss.c.Close(code, reason))
		by.sentFirst = ss.wire != nil && ss.wire.readAfter.Load()
	}
	ss.closedBy.Store(&by)
}

// ending is why a session ended whose reader stopped on err: a close code
// the server sent, "ping_timeout", "reset", "client" when the client
// closed first, or "dropped". A server close (a ping timeout, an expiry)
// can come up while the client's close is being answered or waits behind a
// message: whose it is depends on which came first, not on the code, which
// some clients do not echo. When the two cross on the network the server's
// went out first and counts. by is nil when the server asked for no close;
// it must be read once closeWith returned.
func ending(by *wsClose, err error) string {
	received := websocket.CloseStatus(err)
	if by == nil {
		if received != -1 {
			return "client"
		}
		return "dropped"
	}
	if received == -1 {
		received = by.received
	}
	if received != -1 && !by.sentFirst {
		return "client"
	}
	return by.key
}

// send answers through the writer (ws section) or directly. It reports
// whether the session goes on.
func (ss *wsSession) send(ctx context.Context, f wsFrame) bool {
	if ss.out == nil {
		if err := ss.c.Write(ctx, websocket.MessageText, f.data); err != nil {
			return false
		}
		f.record(ss.s)
		return true
	}
	select {
	case ss.out <- f:
		return true
	default:
		ss.closeWith(websocket.StatusPolicyViolation, "slow consumer", "1008")
		if f.ep == EPWSMessage {
			f.obs.Cancelled, f.obs.Kind = true, "slow_consumer"
			f.record(ss.s)
		}
		return false
	}
}

func (f wsFrame) record(s *Server) {
	f.obs.Total = time.Since(f.start)
	if f.ep == EPWSPush {
		f.obs.Service = f.obs.Total
	}
	s.stats.Observe(f.ep, f.obs)
}

// run serves the session until it ends, and returns why: a close code the
// server sent, "reset", "client" when the client closed, or "dropped".
func (ss *wsSession) run(parent context.Context) string {
	ctx, cancel := context.WithCancel(parent)
	var wg sync.WaitGroup
	err := ss.serve(ctx, &wg)
	cancel()
	// A close that another goroutine began is over once it returned.
	wg.Wait()
	return ending(ss.closedBy.Load(), err)
}

// serve answers the session's messages until it ends, and returns the
// error that ended it (nil when the server closed it). Its goroutines run
// in wg until ctx ends.
func (ss *wsSession) serve(ctx context.Context, wg *sync.WaitGroup) error {
	ss.c.SetReadLimit(1 << 20)
	if ss.cfg != nil {
		ss.out = make(chan wsFrame, 16)
		ss.lastRead.Store(time.Now().UnixNano())
		wg.Go(func() { ss.writer(ctx) })
		wg.Go(func() { ss.supervise(ctx) })
		if ss.cfg.PingInterval > 0 {
			wg.Go(func() { ss.pinger(ctx) })
		}
	}
	for {
		typ, msg, err := ss.c.Read(ctx)
		if err != nil {
			return err
		}
		ss.lastRead.Store(time.Now().UnixNano())
		start := time.Now()
		o, err := ss.s.work(ctx, EPWSMessage)
		var out []byte
		kind := o.kind()
		switch {
		case rejected(err):
			out = []byte(`{"type":"error","error":"over capacity"}`)
			kind = "rejected"
		case err != nil:
			ss.s.cancelled(EPWSMessage, start, start, o.queued, len(msg))
			return err
		case o.fail != nil && (o.fail.kind == "close" || o.fail.kind == "reset"):
			ss.s.stats.Observe(EPWSMessage, Observation{Service: time.Since(start) - o.queued, Queue: o.queued, Total: time.Since(start), Failed: true, Unanswered: true, Kind: kind, Stall: o.stall, In: len(msg)})
			ss.closeWith(o.fail.closeCode, "scripted failure", strings.TrimPrefix(o.fail.key, "close_"))
			return nil
		case o.fail != nil:
			out = []byte(`{"type":"error","error":"scripted failure"}`)
		case strings.Contains(string(msg), "join"):
			out, _ = json.Marshal(map[string]string{"type": "joined", "room": "lobby", "session": nextID("ws")})
		default:
			echo := string(msg)
			if typ == websocket.MessageBinary {
				echo = strconv.Itoa(len(msg)) + " binary bytes"
			}
			out, _ = json.Marshal(map[string]string{"type": "ack", "echo": echo})
		}
		f := wsFrame{data: out, ep: EPWSMessage, start: start, obs: Observation{
			Service: time.Since(start) - o.queued, Queue: o.queued,
			Failed: o.fail != nil, Rejected: rejected(err), Kind: kind, Stall: o.stall, In: len(msg), Out: len(out),
		}}
		if !ss.send(ctx, f) {
			return nil
		}
	}
}

// writer owns the socket's writes. When the session ends, answers still
// queued are recorded as cancelled: their messages were never answered.
func (ss *wsSession) writer(ctx context.Context) {
	defer func() {
		for {
			select {
			case f := <-ss.out:
				if f.ep == EPWSMessage {
					f.obs.Cancelled, f.obs.Kind = true, "cancelled"
					f.record(ss.s)
				}
			default:
				return
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case f := <-ss.out:
			if err := ss.c.Write(ctx, websocket.MessageText, f.data); err != nil {
				if f.ep == EPWSMessage {
					f.obs.Cancelled, f.obs.Kind = true, "cancelled"
					f.record(ss.s)
				}
				return
			}
			f.record(ss.s)
		}
	}
}

// supervise closes an idle session (1001) and one past its drawn lifetime
// (1012), and pushes messages.
func (ss *wsSession) supervise(ctx context.Context) {
	cfg, t := ss.cfg, ss.s.ws
	var idleC, lifeC, pushC <-chan time.Time
	var idle *time.Timer
	if cfg.IdleTimeout > 0 {
		idle = time.NewTimer(cfg.IdleTimeout.d())
		defer idle.Stop()
		idleC = idle.C
	}
	if cfg.MaxSession != nil {
		life := time.NewTimer(t.draw(t.session, *cfg.MaxSession))
		defer life.Stop()
		lifeC = life.C
	}
	var push *time.Timer
	if cfg.Push != nil {
		push = time.NewTimer(t.draw(t.push, cfg.Push.Every))
		defer push.Stop()
		pushC = push.C
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-idleC:
			quiet := time.Since(time.Unix(0, ss.lastRead.Load()))
			if quiet >= cfg.IdleTimeout.d() {
				ss.closeWith(websocket.StatusGoingAway, "idle timeout", "1001")
				return
			}
			idle.Reset(cfg.IdleTimeout.d() - quiet)
		case <-lifeC:
			ss.closeWith(websocket.StatusServiceRestart, "service restart", "1012")
			return
		case <-pushC:
			f := wsFrame{data: t.pushFrame, ep: EPWSPush, start: time.Now(), obs: Observation{Out: len(t.pushFrame)}}
			if !ss.send(ctx, f) {
				return
			}
			push.Reset(t.draw(t.push, cfg.Push.Every))
		}
	}
}

// pinger pings the client every interval; no pong within the interval
// closes the session (1001).
func (ss *wsSession) pinger(ctx context.Context) {
	every := ss.cfg.PingInterval.d()
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			pctx, cancel := context.WithTimeout(ctx, every)
			err := ss.c.Ping(pctx)
			cancel()
			if err != nil {
				// Only an overdue pong is a timeout. Any other failure
				// means the connection is closing or gone, and the
				// session's reader knows why.
				if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
					ss.closeWith(websocket.StatusGoingAway, "ping timeout", "ping_timeout")
				}
				return
			}
		}
	}
}
