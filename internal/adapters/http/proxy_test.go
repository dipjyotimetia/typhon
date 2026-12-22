package httpadapter

import (
	"bufio"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/adapters/connobs"
	"github.com/dipjyotimetia/typhon/internal/adapters/httpobs"
)

// testProxy is a forward proxy that counts the connections it takes, the
// tunnels it opens and the plain requests it forwards.
type testProxy struct {
	conns, tunnels, forwards atomic.Int64
	auth                     atomic.Value // the last credentials it was given
	delay                    time.Duration
	opening, most            atomic.Int64 // tunnels being opened, now and at most
	refuse                   bool
}

func (p *testProxy) pipe(client io.ReadWriter, addr string, ok func()) error {
	n := p.opening.Add(1)
	for cur := p.most.Load(); n > cur && !p.most.CompareAndSwap(cur, n); cur = p.most.Load() {
	}
	time.Sleep(p.delay)
	p.opening.Add(-1)
	up, err := net.Dial("tcp", addr)
	if err != nil {
		return err
	}
	p.tunnels.Add(1)
	ok()
	go func() { _, _ = io.Copy(up, client); _ = up.Close() }()
	_, _ = io.Copy(client, up)
	return nil
}

// http serves CONNECT and plain requests.
func (p *testProxy) http(w nethttp.ResponseWriter, r *nethttp.Request) {
	p.auth.Store(r.Header.Get("Proxy-Authorization"))
	if r.Method != nethttp.MethodConnect {
		p.forwards.Add(1)
		out, _ := nethttp.NewRequest(r.Method, r.URL.String(), r.Body)
		resp, err := nethttp.DefaultTransport.RoundTrip(out)
		if err != nil {
			nethttp.Error(w, err.Error(), nethttp.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
		return
	}
	if p.refuse {
		nethttp.Error(w, "no", nethttp.StatusForbidden)
		return
	}
	c, rw, err := nethttp.NewResponseController(w).Hijack()
	if err != nil {
		// HTTP/2 to the proxy: CONNECT must not come that way.
		nethttp.Error(w, err.Error(), nethttp.StatusHTTPVersionNotSupported)
		return
	}
	defer c.Close()
	_ = p.pipe(c, r.Host, func() { _, _ = rw.WriteString("HTTP/1.1 200 OK\r\n\r\n"); _ = rw.Flush() })
}

// socks serves one SOCKS5 connection.
func (p *testProxy) socks(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	head := make([]byte, 2)
	_, _ = io.ReadFull(r, head)
	methods := make([]byte, head[1])
	_, _ = io.ReadFull(r, methods)
	if strings.Contains(string(methods), "\x02") { // user name and password
		_, _ = c.Write([]byte{5, 2})
		b := make([]byte, 2)
		_, _ = io.ReadFull(r, b)
		user := make([]byte, b[1])
		_, _ = io.ReadFull(r, user)
		n, _ := r.ReadByte()
		pass := make([]byte, n)
		_, _ = io.ReadFull(r, pass)
		p.auth.Store(string(user) + ":" + string(pass))
		_, _ = c.Write([]byte{1, 0})
	} else {
		_, _ = c.Write([]byte{5, 0})
	}
	req := make([]byte, 4)
	if _, err := io.ReadFull(r, req); err != nil {
		return
	}
	var host string
	switch req[3] {
	case 1:
		ip := make([]byte, 4)
		_, _ = io.ReadFull(r, ip)
		host = net.IP(ip).String()
	case 3:
		n, _ := r.ReadByte()
		name := make([]byte, n)
		_, _ = io.ReadFull(r, name)
		host = string(name)
	default:
		return
	}
	port := make([]byte, 2)
	_, _ = io.ReadFull(r, port)
	addr := (&net.TCPAddr{IP: net.ParseIP(host), Port: int(binary.BigEndian.Uint16(port))}).String()
	_ = p.pipe(c, addr, func() { _, _ = c.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0}) })
}

// start serves p for a proxy URL scheme and returns its URL.
func (p *testProxy) start(t *testing.T, scheme string) string {
	t.Helper()
	if strings.HasPrefix(scheme, "socks5") {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				p.conns.Add(1)
				go p.socks(c)
			}
		}()
		return scheme + "://" + ln.Addr().String()
	}
	srv := httptest.NewUnstartedServer(nethttp.HandlerFunc(p.http))
	srv.Config.ConnState = func(_ net.Conn, s nethttp.ConnState) {
		if s == nethttp.StateNew {
			p.conns.Add(1)
		}
	}
	if scheme == "https" {
		// A proxy that also speaks HTTP/2, as many do: the client must not
		// negotiate it for a CONNECT it sends in HTTP/1.1.
		srv.EnableHTTP2 = true
		srv.StartTLS() // the certificate httptest gives every server
	} else {
		srv.Start()
	}
	t.Cleanup(srv.Close)
	return srv.URL
}

// TLS through each kind of proxy keeps what holds without one: a burst on a
// target with a low stream limit fails nothing and has nothing refused, and
// every connection and handshake is counted (an HTTPS proxy's own too).
func TestTLSThroughAProxy(t *testing.T) {
	for _, scheme := range []string{"http", "https", "socks5", "socks5h"} {
		for _, http2 := range []string{"true", "false"} {
			t.Run(scheme+"/h2="+http2, func(t *testing.T) {
				srv, ca, starved := h2Target(t, func(w nethttp.ResponseWriter, r *nethttp.Request) {
					if (r.ProtoMajor == 2) != (http2 == "true") {
						t.Errorf("the target got %s", r.Proto)
					}
					time.Sleep(10 * time.Millisecond)
				})
				var p testProxy
				at, _ := url.Parse(p.start(t, scheme))
				at.User = url.UserPassword("load", "s3cret")
				limitBurst(t, starved, srv.URL, func(resends Option) *Adapter {
					a := New(resends)
					if err := a.Prepare(t.Context(), nil, map[string]string{"allow_hosts": "127.0.0.1", "max_idle_per_host": "4096",
						"tls.ca_file": ca, "http2": http2, "proxy": at.String()}); err != nil {
						t.Fatal(err)
					}
					return a
				})
				exactCounts(t, scheme, srv.URL, map[string]string{"tls.ca_file": ca, "http2": http2})
				want := "Basic " + base64.StdEncoding.EncodeToString([]byte("load:s3cret"))
				if strings.HasPrefix(scheme, "socks5") {
					want = "load:s3cret"
				}
				if p.auth.Load() != want {
					t.Errorf("the proxy got the credentials %v", p.auth.Load())
				}
			})
		}
	}
}

// exactCounts makes three requests through a proxy that each need a connection of
// their own, and compares what the adapter counted with what the proxy saw. (A burst
// also gives handshakes up, which are neither completed nor failed.)
func exactCounts(t *testing.T, scheme, url string, cfg map[string]string) {
	t.Helper()
	const n = 3
	var p testProxy
	counts := &connCounts{}
	cfg["proxy"], cfg["connection_mode"] = p.start(t, scheme), "per_user"
	a := prepared(t, counts, cfg)
	for i := range n {
		if out := mustExec(t, a, fmt.Sprintf("u-%d", i), "get", map[string]any{"url": url}); out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
			t.Errorf("status %s (%s)", out.GetStatus(), out.GetErrorMessage())
		}
	}
	conns, tunnels := p.conns.Load(), p.tunnels.Load()
	per := 1
	if scheme == "https" {
		per = 2 // the proxy's own handshake too
	}
	if conns != n || tunnels != n || counts.get(connobs.Opened) != n || counts.get(connobs.Handshakes) != per*n ||
		counts.get(connobs.Started) != per*n || counts.get(connobs.Failed) != 0 {
		t.Errorf("the proxy took %d connections and opened %d tunnels; counted %v, want %d opened and %d handshakes", conns, tunnels, counts.n, n, per*n)
	}
}

// The bound on dials in progress covers the tunnel and what follows, and by
// default it is there: the target's handshakes cost the same behind a proxy.
func TestDialsThroughAProxyArePaced(t *testing.T) {
	srv, ca, _ := h2Target(t, func(nethttp.ResponseWriter, *nethttp.Request) { time.Sleep(5 * time.Millisecond) })
	for _, scheme := range []string{"http", "https", "socks5"} {
		p := testProxy{delay: 20 * time.Millisecond}
		cfg := map[string]string{"tls.ca_file": ca, "http2": "false", "proxy": p.start(t, scheme), "max_pending_dials": "2"}
		burst(t, prepared(t, &connCounts{}, cfg), srv.URL, 50)
		if n := p.most.Load(); n > 2 {
			t.Errorf("%s: %d tunnels being opened at once, the bound is 2", scheme, n)
		}
		delete(cfg, "max_pending_dials")
		if a := prepared(t, &connCounts{}, cfg); !a.transport().gate.mode.covers(true) {
			t.Errorf("%s: not paced by default", scheme)
		}
	}
}

// An http target behind an HTTPS proxy: the proxy gets whole requests over
// HTTP/1.1, and its handshake is counted.
func TestPlainTargetThroughHTTPSProxy(t *testing.T) {
	target := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, _ *nethttp.Request) { _, _ = io.WriteString(w, "hello") }))
	defer target.Close()
	_, ca, _ := h2Target(t, nil) // for its certificate, which the proxy has too
	var p testProxy
	counts := &connCounts{}
	a := prepared(t, counts, map[string]string{"tls.ca_file": ca, "proxy": p.start(t, "https")})
	for range 3 {
		out := mustExec(t, a, "s", "get", map[string]any{"url": target.URL})
		if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK || !strings.Contains(string(out.GetCapturesJson()), "hello") {
			t.Fatalf("status %s (%s)", out.GetStatus(), out.GetErrorMessage())
		}
	}
	if p.forwards.Load() != 3 || p.tunnels.Load() != 0 || counts.get(connobs.Opened) != 1 || counts.get(connobs.Handshakes) != 1 {
		t.Errorf("proxy forwarded %d, tunnelled %d; counts %v", p.forwards.Load(), p.tunnels.Load(), counts.n)
	}
}

// The time a proxy takes to open the tunnel is in the connect phase, not
// lost, and the phases add up to no more than the latency. The delay is far
// longer than the handshakes take on a busy machine under the race detector.
func TestTunnelIsPartOfConnect(t *testing.T) {
	for _, scheme := range []string{"http", "https", "socks5"} {
		srv, ca, _ := h2Target(t, func(nethttp.ResponseWriter, *nethttp.Request) {})
		p := testProxy{delay: time.Second}
		a := prepared(t, &connCounts{}, map[string]string{"tls.ca_file": ca, "proxy": p.start(t, scheme)})
		out := mustExec(t, a, "s", "get", map[string]any{"url": srv.URL})
		ph := out.GetPhasesNano()
		if got := time.Duration(ph[httpobs.PhaseConnect]); got < p.delay || got > p.delay+time.Second {
			t.Errorf("%s: connect %s for a 1 s tunnel (%s)", scheme, got, out.GetErrorMessage())
		}
		if got := time.Duration(ph[httpobs.PhaseTLS]); got >= p.delay {
			t.Errorf("%s: tls %s includes the tunnel", scheme, got)
		}
		var sum int64
		for _, d := range ph {
			sum += d
		}
		if took := out.GetCompleteTimeUnixNano() - out.GetDispatchTimeUnixNano(); sum > took {
			t.Errorf("%s: the phases add up to %s of %s", scheme, time.Duration(sum), time.Duration(took))
		}
	}
}

// A proxy that refuses, and one that is not there, say so.
func TestProxyFailures(t *testing.T) {
	srv, ca, _ := h2Target(t, nil)
	p := testProxy{refuse: true}
	for want, at := range map[string]string{
		"403 Forbidden": p.start(t, "http"),
		"proxyconnect":  "http://127.0.0.1:1",
	} {
		a := prepared(t, &connCounts{}, map[string]string{"tls.ca_file": ca, "proxy": at})
		out := mustExec(t, a, "s", "get", map[string]any{"url": srv.URL})
		if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR || !strings.Contains(out.GetErrorMessage(), want) {
			t.Errorf("got %s %q, want %q", out.GetStatus(), out.GetErrorMessage(), want)
		}
	}
	if err := New().Prepare(t.Context(), nil, map[string]string{"proxy": "ftp://127.0.0.1:21"}); err == nil {
		t.Error("an ftp proxy was accepted")
	}
}
