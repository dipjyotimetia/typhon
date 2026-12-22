package httpadapter

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
)

// Resends. net/http's Transport sends a request again on a new connection
// when a reused HTTP/1.1 connection fails before the response starts (a
// reset, or the server closing it), if it judges the request replayable:
// a GET, HEAD, OPTIONS or TRACE, or any method with an Idempotency-Key or
// X-Idempotency-Key header (net/http request.go, isReplayable). Every
// request Typhon sends carries the run's Idempotency-Key, so even POSTs
// were resent: the target counted a request twice and Typhon reported one
// success, with no sign of the reset or of a hang that ended in a close.
// A load tool reports what happened on the wire.
//
// A resend is not always a second request, though: when the server closed
// a keep-alive connection just as the client reused it, the server never
// read the request, and every HTTP client sends it again. Failing those
// reports errors the target never saw (a server whose idle timeout matched
// the request interval failed a quarter of the requests). So Typhon lets
// net/http resend a request only when the request provably never reached
// the server, and reports every other failure:
//
//   - No byte of the request was written to the connection (net/http's
//     own nothingWrittenError case, which it resends for any method whose
//     body it can rewind).
//   - The server closed the connection cleanly (FIN) without
//     acknowledging any byte of the request (Linux, from the kernel's
//     count of acknowledged bytes when the read side saw the close). A
//     server that read the request acknowledged it before its FIN; a
//     server that closes with the request unread sends a reset instead,
//     so the FIN cannot carry an acknowledgement the reset would hide.
//     (A server that half-closes and then reads would defeat this; HTTP
//     servers do not.)
//   - The attempt ran over HTTP/2, which resends only streams the server
//     refused unprocessed (REFUSED_STREAM, or above a GOAWAY's last
//     stream).
//
// A reset after the request was written, or a close that acknowledged it,
// is not resent: the request's context is cancelled with errNotResent at
// the resend's GetConn, and the op's error is errNotResent (class
// transport). Each permitted resend is counted (WithRetriedUnsent;
// the run's http.retried_unsent), so nothing is hidden.
//
// The idempotency headers are stored under lower-case keys: net/http looks
// them up by their canonical spelling only, so a POST is not replayable
// because of them. HTTP/1.1 sends the name as stored (names are
// case-insensitive) and HTTP/2 lower-cases every name anyway.

// errNotResent is the op's error when a reused connection failed before the
// response and net/http wanted to send the request again.
var errNotResent = errors.New("connection reset or closed by the server before the response (connection reused); the request was not resent")

// idempotencyHeaders are the header names net/http treats as making any
// request replayable.
var idempotencyHeaders = [...]string{"Idempotency-Key", "X-Idempotency-Key"}

// hideIdempotency stores the idempotency headers under lower-case keys, so
// net/http does not treat the request as replayable because of them.
func hideIdempotency(req *http.Request) {
	for _, k := range idempotencyHeaders {
		if v, ok := req.Header[k]; ok {
			delete(req.Header, k)
			req.Header[lowerIdempotency(k)] = v
		}
	}
}

func lowerIdempotency(k string) string {
	if k == "Idempotency-Key" {
		return "idempotency-key"
	}
	return "x-idempotency-key"
}

// resendGuard follows one op's request (and its redirect hops) through
// net/http's Transport and refuses a resend of a request that may have
// reached the server.
type resendGuard struct {
	cancel context.CancelCauseFunc
	ended  <-chan struct{} // the request's context
	onSent func()          // a permitted resend; may be nil
	// wait tells the dials the request started whether it still needs one.
	wait connWait

	mu       sync.Mutex
	started  bool         // a GetConn was seen
	got      bool         // the current attempt has a connection
	answered bool         // the current attempt has a response byte
	h2       bool         // the current attempt runs over HTTP/2
	wrote    bool         // the current attempt's headers went out
	conn     *trackedConn // the current attempt's connection, if tracked
	snap     int64        // conn's bytes written before this attempt
	blocked  bool         // a resend was refused
}

// guardRequest prepares req for sending: the idempotency headers are
// hidden from net/http and a resendGuard watches the request. The returned
// request must be sent; release must be called once its response is done
// with. Every resend the guard permits is counted, as is every TLS
// handshake of the dials the request starts, also those that finish after it
// got another connection.
func (a *Adapter) guardRequest(req *http.Request) (*http.Request, *resendGuard, func()) {
	hideIdempotency(req)
	ctx, cancel := context.WithCancelCause(req.Context())
	g := &resendGuard{cancel: cancel, ended: ctx.Done(), onSent: a.noteRetriedUnsent}
	g.wait.h1 = wantsUpgrade(req.Header)
	ctx = context.WithValue(ctx, connWaitKey{}, &g.wait)
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn:              g.getConn,
		GotConn:              g.gotConn,
		WroteHeaders:         g.wroteHeaders,
		GotFirstResponseByte: g.firstByte,
		TLSHandshakeStart: func() {
			if !g.wait.isOurs() { // through a proxy
				a.conns.Handshaking()
			}
		},
		TLSHandshakeDone: func(cs tls.ConnectionState, err error) {
			if !g.wait.repeated() {
				a.conns.Handshake(cs, err)
			}
		},
	})
	return req.WithContext(ctx), g, func() {
		g.wait.end()
		cancel(nil)
	}
}

// wantsUpgrade reports a WebSocket upgrade, which net/http sends over
// HTTP/1.1 only.
func wantsUpgrade(h http.Header) bool {
	return strings.EqualFold(h.Get("Upgrade"), "websocket") && strings.Contains(strings.ToLower(h.Get("Connection")), "upgrade")
}

// getConn starts an attempt. An attempt that follows one without a
// response is net/http resending the request.
func (g *resendGuard) getConn(string) {
	g.mu.Lock()
	resend := g.started && !g.answered
	if resend && (g.blocked || !g.unsentLocked()) {
		g.blocked = true
		g.mu.Unlock()
		g.cancel(errNotResent)
		return
	}
	// Over HTTP/2 a request can be given a connection that has no stream
	// left for it, and look for another before any of it was sent. That is
	// waiting for a connection, not a resend.
	if resend && g.h2 && g.got && !g.wrote {
		g.wait.strike()
	}
	resend = resend && g.got && (!g.h2 || g.wrote)
	g.wait.want()
	g.started, g.got, g.answered, g.h2, g.wrote, g.conn, g.snap = true, false, false, false, false, nil, 0
	g.mu.Unlock()
	if resend && g.onSent != nil {
		g.onSent()
	}
}

func (g *resendGuard) gotConn(info httptrace.GotConnInfo) {
	g.mu.Lock()
	// net/http does not report GetConn for the first use of a connection it
	// just dialled, even for a request that moved on from a full one.
	moved := g.got && g.h2 && !g.wrote
	g.mu.Unlock()
	if moved {
		g.wait.strike()
	}
	g.wait.serve()
	tc := tracked(info.Conn)
	h2 := false
	switch c := info.Conn.(type) {
	case *h2Conn:
		h2 = true
		if !g.wait.turnAway() {
			c.hold(g.ended)
		}
	case *tls.Conn:
		h2 = c.ConnectionState().NegotiatedProtocol == "h2"
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.blocked {
		// The cancelled resend got a connection anyway (net/http picks
		// between an idle connection and the cancellation at random): fail
		// its write before any byte goes out. An HTTP/2 connection is
		// shared, and checks the context before it sends.
		if tc != nil && !h2 {
			tc.poison()
		}
		return
	}
	g.got, g.h2, g.conn = true, h2, tc
	if tc != nil {
		g.snap = tc.written.Load()
	}
}

func (g *resendGuard) wroteHeaders() {
	g.mu.Lock()
	g.wrote = true
	g.mu.Unlock()
}

func (g *resendGuard) firstByte() {
	g.mu.Lock()
	g.answered = true
	g.mu.Unlock()
}

// unsentLocked reports whether the current attempt provably never reached
// the server (see the top of this file).
func (g *resendGuard) unsentLocked() bool {
	switch {
	case !g.got, g.h2:
		return true
	case g.conn == nil:
		return false
	case g.conn.written.Load() == g.snap:
		return true
	}
	acked := g.conn.finAcked.Load()
	return acked >= 0 && acked <= g.snap
}

// refused reports whether the guard refused a resend.
func (g *resendGuard) refused() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.blocked
}

// trackedConn counts the bytes written to a connection and, when the
// server closes it, how many of them the server acknowledged.
type trackedConn struct {
	net.Conn
	written  atomic.Int64
	finAcked atomic.Int64 // data bytes acknowledged at the server's FIN; -1 until then
	poisoned atomic.Bool
}

func track(c net.Conn) *trackedConn {
	t := &trackedConn{Conn: c}
	t.finAcked.Store(-1)
	return t
}

func (c *trackedConn) poison() { c.poisoned.Store(true) }

func (c *trackedConn) Write(b []byte) (int, error) {
	if c.poisoned.Load() {
		return 0, errNotResent
	}
	n, err := c.Conn.Write(b)
	c.written.Add(int64(n))
	return n, err
}

func (c *trackedConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if err == io.EOF && c.finAcked.Load() < 0 {
		if acked, ok := peerAcked(c.Conn); ok {
			c.finAcked.Store(acked)
		}
	}
	return n, err
}

// NetConn returns the wrapped connection.
func (c *trackedConn) NetConn() net.Conn { return c.Conn }

// tracked finds the trackedConn under c (a TLS connection wraps it).
func tracked(c net.Conn) *trackedConn {
	for range 4 {
		switch v := c.(type) {
		case *trackedConn:
			return v
		case interface{ NetConn() net.Conn }:
			c = v.NetConn()
		default:
			return nil
		}
	}
	return nil
}
