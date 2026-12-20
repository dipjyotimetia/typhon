package httpadapter

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"

	"github.com/dipjyotimetia/typhon/internal/adapters/httpobs"
)

// Silent resends. net/http's Transport resends a request on a new
// connection when a reused HTTP/1.1 connection fails before the response
// starts (a reset, or the server closing it), if it judges the request
// replayable: a GET, HEAD, OPTIONS or TRACE, or any method with an
// Idempotency-Key or X-Idempotency-Key header (net/http request.go,
// isReplayable). Every request Typhon sends carries the run's
// Idempotency-Key, so even POSTs were resent: the target counted a request
// twice and Typhon reported one success, with no sign of the reset or of a
// hang that ended in a close. A load tool reports what happened on the
// wire, so the adapter stops those resends and the failure is the op's
// error (class transport).
//
// How, without changing what goes on the wire:
//
//   - The idempotency headers are stored under lower-case keys. net/http
//     looks them up by their canonical spelling only, so the request is no
//     longer replayable because of them; HTTP/1.1 sends the name as stored
//     (names are case-insensitive) and HTTP/2 lower-cases every name
//     anyway. The header still reaches the target, for its duplicate
//     suppression.
//   - A GET-family request is replayable by its method. Over HTTP/1.1 it
//     gets an empty body (net/http probes it and sends none) and a GetBody
//     that refuses to rewind until the hop has a response: a resend needs
//     the rewind and fails with errNotResent, while a 307/308 redirect,
//     built after the response, still gets its body.
//
// Still resent, because the server never saw the request: a request no
// byte of which was written (with a body net/http can rewind), and HTTP/2
// requests the server refused (REFUSED_STREAM, or above a GOAWAY's last
// stream). Hosts that answered over HTTP/2 keep Body nil for GET-family
// requests for that reason: HTTP/2 does not replay on a connection error.

// errNotResent is the op's error when a reused connection failed before the
// response and net/http wanted to send the request again.
var errNotResent = errors.New("connection reset or closed by the server before the response (connection reused); the request was not resent")

// idempotencyHeaders are the header names net/http treats as making any
// request replayable.
var idempotencyHeaders = [...]string{"Idempotency-Key", "X-Idempotency-Key"}

// replayableMethod reports the methods net/http resends without a header.
func replayableMethod(m string) bool {
	switch m {
	case "", http.MethodGet, http.MethodHead, http.MethodOptions, "TRACE":
		return true
	}
	return false
}

// emptyBody is a non-nil request body with nothing in it.
type emptyBody struct{}

func (emptyBody) Read([]byte) (int, error) { return 0, io.EOF }
func (emptyBody) Close() error             { return nil }

// noResend makes req non-replayable for net/http's Transport (see the top
// of this file). h2 reports that the host answered over HTTP/2 before. pt
// is the request's trace.
func noResend(req *http.Request, h2 bool, pt *httpobs.Trace) {
	for _, k := range idempotencyHeaders {
		if v, ok := req.Header[k]; ok {
			delete(req.Header, k)
			req.Header[lowerIdempotency(k)] = v
		}
	}
	if h2 || !replayableMethod(req.Method) {
		return
	}
	get := req.GetBody
	if get == nil {
		get = func() (io.ReadCloser, error) { return nil, errNotResent }
	}
	if req.Body == nil || req.Body == http.NoBody {
		req.Body = emptyBody{}
		req.ContentLength = 0
		get = func() (io.ReadCloser, error) { return emptyBody{}, nil }
	}
	req.GetBody = func() (io.ReadCloser, error) {
		if !pt.Answered() {
			return nil, errNotResent
		}
		return get()
	}
}

func lowerIdempotency(k string) string {
	if k == "Idempotency-Key" {
		return "idempotency-key"
	}
	return "x-idempotency-key"
}

// protoCache remembers which hosts answered over HTTP/2.
type protoCache struct{ m sync.Map } // host -> bool (HTTP/2)

func (c *protoCache) h2(host string) bool {
	v, ok := c.m.Load(host)
	return ok && v.(bool)
}

func (c *protoCache) note(host string, resp *http.Response) {
	if resp == nil {
		return
	}
	h2 := resp.ProtoMajor == 2
	if v, ok := c.m.Load(host); !ok || v.(bool) != h2 {
		c.m.Store(host, h2)
	}
}

// traceKey carries a request's *httpobs.Trace, so that checkRedirect can
// apply noResend to the redirect hops it is given.
type traceKey struct{}

func withTrace(ctx context.Context, pt *httpobs.Trace) context.Context {
	return context.WithValue(ctx, traceKey{}, pt)
}

func traceFrom(ctx context.Context) *httpobs.Trace {
	pt, _ := ctx.Value(traceKey{}).(*httpobs.Trace)
	return pt
}
