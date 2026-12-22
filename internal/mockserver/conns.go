package mockserver

import (
	"context"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// connTracker counts the shop HTTP listener's connections and enforces
// its maxConns.
type connTracker struct {
	accepted, active, peak       atomic.Int64
	closedIdle, closedMaxRequest atomic.Int64
	refused                      atomic.Int64
	maxConns                     int64
	idleTimeout                  time.Duration
}

func newConnTracker(c *HTTPConn, idle time.Duration) *connTracker {
	t := &connTracker{idleTimeout: idle}
	if c != nil {
		t.maxConns = int64(c.MaxConns)
	}
	return t
}

func (t *connTracker) opened() {
	t.accepted.Add(1)
	n := t.active.Add(1)
	for {
		p := t.peak.Load()
		if n <= p || t.peak.CompareAndSwap(p, n) {
			return
		}
	}
}

// reset zeroes the counts; the peak restarts from the connections open.
func (t *connTracker) reset() {
	t.accepted.Store(0)
	t.closedIdle.Store(0)
	t.closedMaxRequest.Store(0)
	t.refused.Store(0)
	t.peak.Store(t.active.Load())
}

func (t *connTracker) snapshot() *HTTPConnStats {
	return &HTTPConnStats{
		Accepted: t.accepted.Load(), Active: t.active.Load(), Peak: t.peak.Load(),
		ClosedIdle: t.closedIdle.Load(), ClosedMaxRequests: t.closedMaxRequest.Load(), Refused: t.refused.Load(),
	}
}

// trackedListener hands out trackedConns, and accepts and at once closes
// a connection past maxConns.
type trackedListener struct {
	net.Listener
	t *connTracker
}

func (l *trackedListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if l.t.maxConns > 0 && l.t.active.Load() >= l.t.maxConns {
			l.t.refused.Add(1)
			_ = c.Close()
			continue
		}
		l.t.opened()
		return &trackedConn{Conn: c, t: l.t}, nil
	}
}

// trackedConn is one accepted connection: its requests, when it went
// idle, and whether the server closed it for maxRequestsPerConn.
type trackedConn struct {
	net.Conn
	t         *connTracker
	once      sync.Once
	reqs      atomic.Int64
	idleSince atomic.Int64 // unix ns it went idle, 0 while a request is in flight
	lastReq   atomic.Bool
	// handshook marks a TLS connection whose handshake was counted.
	handshook atomic.Bool
}

// Unwrap is the accepted connection.
func (c *trackedConn) Unwrap() net.Conn { return c.Conn }

// CloseWrite half-closes, as the HTTP server does before closing a
// connection it answered with Connection: close.
func (c *trackedConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

// Close counts the connection closed once, and why: past
// maxRequestsPerConn, or idle for the idle timeout (the server closed
// it). A connection the client closed counts in neither.
func (c *trackedConn) Close() error {
	c.once.Do(func() {
		c.t.active.Add(-1)
		switch {
		case c.lastReq.Load():
			c.t.closedMaxRequest.Add(1)
		case c.idleSince.Load() != 0 && time.Since(time.Unix(0, c.idleSince.Load())) >= c.t.idleTimeout-10*time.Millisecond:
			c.t.closedIdle.Add(1)
		}
	})
	return c.Conn.Close()
}

// connState records when a connection goes idle.
func connState(c net.Conn, st http.ConnState) {
	t, ok := netConn(c).(*trackedConn)
	if !ok {
		return
	}
	switch st {
	case http.StateIdle:
		t.idleSince.Store(time.Now().UnixNano())
	case http.StateActive:
		t.idleSince.Store(0)
	}
}

type connKey struct{}

// connContext lets a handler find its connection.
func connContext(ctx context.Context, c net.Conn) context.Context {
	return context.WithValue(ctx, connKey{}, netConn(c))
}

// limitRequests answers a connection's maxth request with Connection:
// close, so the server closes it after the answer.
func limitRequests(next http.Handler, maxReqs int64) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if c, ok := r.Context().Value(connKey{}).(*trackedConn); ok && c.reqs.Add(1) >= maxReqs {
			w.Header().Set("Connection", "close")
			c.lastReq.Store(true)
		}
		next.ServeHTTP(w, r)
	})
}
