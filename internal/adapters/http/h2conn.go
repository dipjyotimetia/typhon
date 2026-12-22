package httpadapter

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
)

// New HTTP/2 connections. net/http starts using one before the server has
// said how many streams it takes (its first SETTINGS frame), assuming 100,
// and hands a new connection to every request that waits for one. On a
// server that takes fewer, the excess goes wrong in two ways:
//
//   - Streams that reach the server before the client's acknowledgement of
//     its SETTINGS are refused unprocessed, and net/http sends them again,
//     from the second time on after a wait of 1 s, 2 s and so on that is
//     charged to the target's latency.
//   - net/http takes a stream slot and writes the request in two steps, and
//     may acknowledge the SETTINGS between them. The server then knows the
//     client has seen the limit and fails the stream with PROTOCOL_ERROR,
//     which is not sent again: an error the target never caused.
//
// With no bound on dials each request usually got a connection of its own
// and few met this; pacing (dials.go) keeps many waiting, so they did.
//
// So only the first request on a new connection goes out at once, and the
// others wait until net/http has taken in the SETTINGS, one round trip at
// most. Then it knows the limit, and those beyond it look for another
// connection before anything of them was sent. The wait is in the request's
// blocked phase and its latency.
//
// net/http would make a request that finds no stream left on two new
// connections in a row wait a second, as if the server had refused it. Such
// a request is turned away instead and starts afresh (roundTripH2).
//
// Through a proxy it is the same: dialTLS makes those connections too
// (proxy.go).

// h2Conn is a client TLS connection that negotiated HTTP/2. It tells when
// net/http has processed the server's first frame, which must be SETTINGS.
type h2Conn struct {
	*tls.Conn
	used atomic.Bool // the first request took it

	settled atomic.Bool
	done    chan struct{} // closed when settled
	once    sync.Once

	// Of the reader only: the bytes of the first frame still to come,
	// once its header is complete, and the header bytes seen.
	header int
	length int
}

func newH2Conn(c *tls.Conn) *h2Conn { return &h2Conn{Conn: c, done: make(chan struct{})} }

func (c *h2Conn) settle() {
	c.once.Do(func() {
		c.settled.Store(true)
		close(c.done)
	})
}

// frameHeader is the length of an HTTP/2 frame header; its first three
// bytes are the payload's length.
const frameHeader = 9

func (c *h2Conn) Read(b []byte) (int, error) {
	if c.settled.Load() {
		return c.Conn.Read(b)
	}
	// net/http reads and handles frames one after another, on one
	// goroutine, and reads on only when it has handled all it got.
	if c.header == frameHeader && c.length <= 0 {
		c.settle()
		return c.Conn.Read(b)
	}
	n, err := c.Conn.Read(b)
	for _, x := range b[:n] {
		switch {
		case c.header < 3:
			c.length = c.length<<8 | int(x)
			c.header++
		case c.header < frameHeader:
			c.header++
		default:
			c.length--
		}
	}
	if err != nil {
		c.settle()
	}
	return n, err
}

func (c *h2Conn) Close() error {
	c.settle()
	return c.Conn.Close()
}

// hold keeps a request that was given the connection until its limits are
// known, unless it is the first. It returns early when the request ends.
func (c *h2Conn) hold(ended <-chan struct{}) {
	if c.settled.Load() || c.used.CompareAndSwap(false, true) {
		return
	}
	select {
	case <-c.done:
	case <-ended:
	}
}

// errTurnedAway ends an attempt that has sent nothing, so that the request
// starts afresh.
var errTurnedAway = errors.New("no stream left on the connection: request starts afresh")

// roundTripH2 sends req on tr, which may use HTTP/2, again for as long as
// its attempts are turned away before anything of them was sent.
func roundTripH2(tr *http.Transport, req *http.Request) (*http.Response, error) {
	w := waitOf(req.Context())
	if w == nil || (req.Body != nil && req.Body != http.NoBody && req.GetBody == nil) {
		return tr.RoundTrip(req)
	}
	for first := true; ; first = false {
		// The context ends with the request's own: the response body is
		// read under it.
		ctx, cancel := context.WithCancelCause(req.Context())
		try := req.WithContext(ctx)
		if !first && req.GetBody != nil {
			body, err := req.GetBody()
			if err != nil {
				cancel(nil)
				return nil, err
			}
			try.Body = body
		}
		w.attempt(cancel)
		resp, err := tr.RoundTrip(try)
		if err == nil {
			resp.Request = req
			return resp, nil
		}
		again := context.Cause(ctx) == errTurnedAway && req.Context().Err() == nil
		cancel(nil)
		if !again {
			return nil, err
		}
	}
}
