package httpadapter

import (
	"bufio"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"time"

	"golang.org/x/net/proxy"
)

// TLS through a proxy. net/http would make the tunnel and the handshake
// with the target itself, out of reach of the bound on dials (dials.go), of
// the wait for an HTTP/2 connection's limits (h2conn.go) and of the counts.
// It would also offer HTTP/2 to an HTTPS proxy it then speaks HTTP/1.1 to,
// because a Transport with a DialTLSContext leaves that handshake to it. So
// for an https target net/http is told there is no proxy, and dialTLS
// connects to the proxy, asks it for a tunnel and shakes hands with the
// target through it. An http target through a proxy stays with net/http,
// which sends the proxy whole requests, or a SOCKS5 dial.

// proxyFunc is the proxy for a request; nil is none.
type proxyFunc func(*http.Request) (*url.URL, error)

// parseProxy reads the plan's proxy. Its errors do not repeat any of it: it
// may hold a password, in the wrong place too.
func parseProxy(raw string) (proxyFunc, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, errors.New("proxy: invalid url")
	}
	if proxyPort[u.Scheme] == "" {
		return nil, errors.New("proxy: the url's scheme is not http, https, socks5 or socks5h")
	}
	return http.ProxyURL(u), nil
}

// proxyPort is a proxy's port when its URL has none, by scheme.
var proxyPort = map[string]string{"http": "80", "https": "443", "socks5": "1080", "socks5h": "1080"}

func proxyAddr(u *url.URL) string {
	return net.JoinHostPort(u.Hostname(), cmp.Or(u.Port(), proxyPort[u.Scheme]))
}

// plainOnly is what net/http is told: the proxy of an http target only.
func (p proxyFunc) plainOnly(req *http.Request) (*url.URL, error) {
	if req.URL.Scheme == "https" {
		return nil, nil
	}
	return p(req)
}

// forTLS is the proxy for a TLS connection to addr. An http target's own
// first hop to an HTTPS proxy needs none.
func (p proxyFunc) forTLS(ctx context.Context, addr string) (*url.URL, error) {
	if p == nil || ctx.Value(plainTargetKey{}) != nil {
		return nil, nil
	}
	return p(&http.Request{URL: &url.URL{Scheme: "https", Host: addr}})
}

// plainTargetKey marks the context of a request for an http target, whose
// TLS dial can only be one to an HTTPS proxy.
type plainTargetKey struct{}

// tunnelTimeout bounds a proxy's answer to CONNECT, as net/http does: the
// proxy connects to the target meanwhile.
const tunnelTimeout = time.Minute

// dialTunnel connects to addr through the proxy at u. The connection it
// returns is the one to the proxy, wrapped in TLS for an HTTPS proxy; compute
// is this process's own time in that handshake.
func (a *Adapter) dialTunnel(ctx context.Context, u *url.URL, cfg *tls.Config, network, addr string) (_ net.Conn, compute time.Duration, _ error) {
	at := proxyAddr(u)
	raw, err := a.dialContext(ctx, network, at)
	if err != nil {
		return nil, 0, proxyError(err)
	}
	conn := raw
	if u.Scheme == "https" {
		if conn, compute, err = a.shake(ctx, raw, forProxy(cfg, u)); err != nil {
			return nil, compute, proxyError(err)
		}
	}
	// The tunnel is part of connecting: the proxy connects to the target.
	trace := httptrace.ContextClientTrace(ctx)
	if trace != nil && trace.ConnectStart != nil {
		trace.ConnectStart(network, addr)
	}
	tctx, cancel := context.WithTimeout(ctx, tunnelTimeout)
	defer cancel()
	if strings.HasPrefix(u.Scheme, "socks5") {
		err = socksTunnel(tctx, conn, u, at, addr)
	} else {
		err = connectTunnel(tctx, conn, u, addr)
	}
	if trace != nil && trace.ConnectDone != nil {
		trace.ConnectDone(network, addr, err)
	}
	if err != nil {
		_ = raw.Close()
		return nil, compute, err
	}
	return conn, compute, nil
}

// forProxy is the TLS config for an HTTPS proxy: the target's trust
// settings, but the proxy's own name, and HTTP/1.1, which CONNECT is sent
// in.
func forProxy(cfg *tls.Config, u *url.URL) *tls.Config {
	cfg = cfg.Clone()
	cfg.ServerName = u.Hostname()
	cfg.NextProtos = nil
	return cfg
}

// proxyError marks a failure to reach the proxy, as net/http does.
func proxyError(err error) error {
	return &net.OpError{Op: "proxyconnect", Net: "tcp", Err: err}
}

func proxyAuth(u *url.URL) string {
	if u.User == nil {
		return ""
	}
	pass, _ := u.User.Password()
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(u.User.Username()+":"+pass))
}

// connectTunnel asks an HTTP proxy for a tunnel to addr.
func connectTunnel(ctx context.Context, conn net.Conn, u *url.URL, addr string) error {
	req := &http.Request{Method: http.MethodConnect, URL: &url.URL{Opaque: addr}, Host: addr, Header: http.Header{}}
	if auth := proxyAuth(u); auth != "" {
		req.Header.Set("Proxy-Authorization", auth)
	}
	stop := closeOnEnd(ctx, conn)
	var resp *http.Response
	err := req.Write(conn)
	if err == nil {
		// What the reader takes past the answer is lost, but there is
		// nothing: a TLS server does not speak first.
		resp, err = http.ReadResponse(bufio.NewReader(io.LimitReader(conn, 1<<20)), req) //nolint:bodyclose // a CONNECT answer's body is the tunnel
	}
	if stop(); ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return fmt.Errorf("proxy CONNECT %s: %w", addr, err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("proxy CONNECT %s: %s", addr, resp.Status)
	}
	return nil
}

// closeOnEnd closes conn when ctx ends before stop is called.
func closeOnEnd(ctx context.Context, conn net.Conn) (stop func() bool) {
	return context.AfterFunc(ctx, func() { _ = conn.Close() })
}

// socksTunnel asks the SOCKS5 proxy at proxyAt for a tunnel to addr, whose
// name the proxy resolves.
func socksTunnel(ctx context.Context, conn net.Conn, u *url.URL, proxyAt, addr string) error {
	var auth *proxy.Auth
	if u.User != nil {
		pass, _ := u.User.Password()
		auth = &proxy.Auth{User: u.User.Username(), Password: pass}
	}
	d, err := proxy.SOCKS5("tcp", proxyAt, auth, nil)
	if err != nil {
		return err
	}
	over, ok := d.(interface {
		DialWithConn(ctx context.Context, c net.Conn, network, address string) (net.Addr, error)
	})
	if !ok {
		return errors.New("socks5: the proxy client cannot use an open connection")
	}
	_, err = over.DialWithConn(ctx, conn, "tcp", addr)
	return err
}
