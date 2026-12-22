package mockserver

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	refserverv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/refserver/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// startTLS starts a server with the HTTPS listener and gRPC over TLS, and
// returns the generated CA's pool.
func startTLS(t *testing.T, cfg Config) (*Server, *x509.CertPool) {
	t.Helper()
	if cfg.TLS == nil {
		cfg.TLS = &TLSConf{}
	}
	cfg.TLS.Dir = t.TempDir()
	cfg.TLS.GRPC = true
	cfg.Listen = Listen{HTTP: "127.0.0.1:0", HTTPS: "127.0.0.1:0", GRPC: "127.0.0.1:0"}
	s := start(t, cfg)
	pem, err := os.ReadFile(filepath.Join(s.TLSDir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		t.Fatal("ca.pem holds no certificate")
	}
	return s, pool
}

func tlsClient(pool *x509.CertPool, h2 bool) *http.Client {
	tr := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, ClientSessionCache: tls.NewLRUClientSessionCache(8)}, ForceAttemptHTTP2: h2}
	if !h2 {
		tr.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
	}
	return &http.Client{Transport: tr, Timeout: 5 * time.Second}
}

func get(t *testing.T, c *http.Client, url string) *http.Response {
	t.Helper()
	resp, err := c.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp
}

// The HTTPS listener negotiates h2 with a client that trusts the
// generated CA, and counts handshakes and requests by protocol.
func TestHTTPSNegotiatesH2(t *testing.T) {
	s, pool := startTLS(t, Config{Endpoints: map[string]Endpoint{EPProduct: {Latency: fixedMS(1)}}})
	c := tlsClient(pool, true)
	for range 3 {
		resp := get(t, c, "https://"+s.HTTPSAddr+"/api/products/7")
		if resp.StatusCode != 200 || resp.ProtoMajor != 2 || resp.TLS.NegotiatedProtocol != "h2" {
			t.Fatalf("status %d proto %s alpn %q", resp.StatusCode, resp.Proto, resp.TLS.NegotiatedProtocol)
		}
	}
	hs := s.Snapshot().Connections.HTTPS
	if hs == nil || hs.Handshakes != 1 || hs.Accepted != 1 || hs.RequestsByProto["h2"] != 3 || hs.RequestsByProto["http/1.1"] != 0 {
		t.Fatalf("https stats %+v", hs)
	}
	if n := s.Snapshot().Endpoints[EPProduct].Count; n != 3 {
		t.Fatalf("http.product count %d", n)
	}
	// A client without the CA fails its handshake, and it is counted.
	if _, err := (&http.Client{Timeout: 5 * time.Second}).Get("https://" + s.HTTPSAddr + "/health"); err == nil {
		t.Fatal("a client without the CA connected")
	}
	deadline := time.Now().Add(2 * time.Second)
	for s.Snapshot().Connections.HTTPS.HandshakeFailures != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("handshakeFailures %d", s.Snapshot().Connections.HTTPS.HandshakeFailures)
		}
		time.Sleep(5 * time.Millisecond)
	}
	// A second connection resumes the session.
	c.CloseIdleConnections()
	get(t, c, "https://"+s.HTTPSAddr+"/health")
	if hs := s.Snapshot().Connections.HTTPS; hs.Handshakes != 2 || hs.Resumed != 1 {
		t.Fatalf("after a reconnect %+v", hs)
	}
}

// http2: false offers only http/1.1.
func TestHTTPSWithoutH2(t *testing.T) {
	off := false
	s, pool := startTLS(t, Config{TLS: &TLSConf{HTTP2: &off}})
	resp := get(t, tlsClient(pool, true), "https://"+s.HTTPSAddr+"/health")
	if resp.ProtoMajor != 1 || resp.TLS.NegotiatedProtocol == "h2" {
		t.Fatalf("proto %s alpn %q", resp.Proto, resp.TLS.NegotiatedProtocol)
	}
	if n := s.Snapshot().Connections.HTTPS.RequestsByProto["http/1.1"]; n != 1 {
		t.Fatalf("http/1.1 requests %d", n)
	}
}

// maxRequestsPerConn closes an h2 connection gracefully (GOAWAY) after
// its nth request: 20 requests take at least 4 connections.
func TestHTTPSMaxRequestsPerConnH2(t *testing.T) {
	s, pool := startTLS(t, Config{HTTP: &HTTPConn{MaxRequestsPerConn: 5}, Endpoints: map[string]Endpoint{EPProduct: {Latency: fixedMS(0)}}})
	c := tlsClient(pool, true)
	for range 20 {
		if resp := get(t, c, "https://"+s.HTTPSAddr+"/api/products/1"); resp.StatusCode != 200 || resp.ProtoMajor != 2 {
			t.Fatalf("status %d %s", resp.StatusCode, resp.Proto)
		}
	}
	hs := s.Snapshot().Connections.HTTPS
	if hs.Accepted < 4 || hs.RequestsByProto["h2"] != 20 {
		t.Fatalf("https stats %+v", hs)
	}
}

// A scripted truncate on h2 resets the stream after half the body; the
// connection stays usable.
func TestHTTPSTruncateResetsStream(t *testing.T) {
	s, pool := startTLS(t, Config{Endpoints: map[string]Endpoint{EPProduct: {Latency: fixedMS(0), Errors: []ErrorSpec{{Rate: 1, Kind: "truncate"}}}}})
	c := tlsClient(pool, true)
	resp, err := c.Get("https://" + s.HTTPSAddr + "/api/products/1")
	if err == nil {
		_, err = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
	}
	if err == nil {
		t.Fatal("a truncated h2 answer read cleanly")
	}
	get(t, c, "https://"+s.HTTPSAddr+"/health")
	ep := s.Snapshot().Endpoints[EPProduct]
	if ep.Count != 1 || ep.ErrorsByKind["truncate"] != 1 || ep.BytesOut == 0 {
		t.Fatalf("endpoint %+v", ep)
	}
	if hs := s.Snapshot().Connections.HTTPS; hs.Accepted != 1 {
		t.Fatalf("the stream reset closed the connection: %+v", hs)
	}
}

// wss and gRPC over TLS work with the same CA.
func TestWSSAndGRPCOverTLS(t *testing.T) {
	s, pool := startTLS(t, Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ws, _, err := websocket.Dial(ctx, "wss://"+s.HTTPSAddr+"/ws/chat", &websocket.DialOptions{HTTPClient: tlsClient(pool, false)})
	if err != nil {
		t.Fatal(err)
	}
	if err := ws.Write(ctx, websocket.MessageText, []byte("join")); err != nil {
		t.Fatal(err)
	}
	if _, msg, err := ws.Read(ctx); err != nil || !strings.Contains(string(msg), "joined") {
		t.Fatalf("%s %v", msg, err)
	}
	_ = ws.Close(websocket.StatusNormalClosure, "")

	conn, err := grpc.NewClient(s.GRPCAddr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: pool, ServerName: "127.0.0.1"})))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	resp, err := refserverv1.NewEchoServiceClient(conn).Echo(ctx, &refserverv1.EchoRequest{Body: []byte("hi")})
	if err != nil || string(resp.GetBody()) != "hi" {
		t.Fatalf("%v %v", resp, err)
	}
}

// Every TLS setting that nothing would use is refused; gRPC over TLS uses
// the section without an HTTPS listener.
func TestTLSValidateUnusedSettings(t *testing.T) {
	off, on := false, true
	https, grpcOnly := Listen{HTTPS: "127.0.0.1:0"}, Listen{GRPC: "127.0.0.1:0"}
	for _, tc := range []struct {
		name   string
		listen Listen
		tls    TLSConf
		want   string // "" is valid
	}{
		{"section without a TLS listener", Listen{HTTP: "127.0.0.1:0"}, TLSConf{}, "listen.https"},
		{"cleartext gRPC", grpcOnly, TLSConf{Dir: "x"}, "listen.https"},
		{"tls.grpc without a gRPC listener", Listen{HTTP: "127.0.0.1:0"}, TLSConf{GRPC: true}, "listen.https"},
		{"dir with certFile", https, TLSConf{CertFile: "c", KeyFile: "k", Dir: "x"}, "certFile"},
		{"hosts with certFile", https, TLSConf{CertFile: "c", KeyFile: "k", Hosts: []string{"a"}}, "certFile"},
		{"streams without h2", https, TLSConf{HTTP2: &off, MaxConcurrentStreams: 5}, "maxConcurrentStreams"},
		{"streams on gRPC alone", grpcOnly, TLSConf{GRPC: true, MaxConcurrentStreams: 5}, "listen.https"},
		{"http2 on gRPC alone", grpcOnly, TLSConf{GRPC: true, HTTP2: &off}, "listen.https"},
		{"gRPC over TLS alone", grpcOnly, TLSConf{GRPC: true, Dir: "x", Hosts: []string{"localhost"}}, ""},
		{"https", https, TLSConf{HTTP2: &on, MaxConcurrentStreams: 5}, ""},
		{"https without h2", https, TLSConf{HTTP2: &off}, ""},
		{"own certificate", https, TLSConf{CertFile: "c", KeyFile: "k"}, ""},
	} {
		err := Config{Listen: tc.listen, TLS: &tc.tls}.Validate()
		if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}

// gRPC over TLS starts and serves with no HTTPS listener.
func TestGRPCOverTLSWithoutHTTPS(t *testing.T) {
	dir := t.TempDir()
	s := start(t, Config{Listen: Listen{GRPC: "127.0.0.1:0"}, TLS: &TLSConf{GRPC: true, Dir: dir}})
	pem, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(pem)
	conn, err := grpc.NewClient(s.GRPCAddr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: pool, ServerName: "127.0.0.1"})))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if resp, err := refserverv1.NewEchoServiceClient(conn).Echo(ctx, &refserverv1.EchoRequest{Body: []byte("hi")}); err != nil || string(resp.GetBody()) != "hi" {
		t.Fatalf("%v %v", resp, err)
	}
}

// The chat is served over HTTPS too, so its sessions are in the stats
// when only HTTPS listens.
func TestWSStatsWithOnlyHTTPS(t *testing.T) {
	s := start(t, Config{Listen: Listen{HTTPS: "127.0.0.1:0"}, TLS: &TLSConf{Dir: t.TempDir()}})
	if s.Snapshot().WS == nil {
		t.Fatal("no ws block")
	}
}

func fileMode(t *testing.T, path string) os.FileMode {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return st.Mode().Perm()
}

// The key is private whatever was there before, the directory is created
// private, and it is still there after Close: the user named it.
func TestTLSFilesArePrivate(t *testing.T) {
	https := Listen{HTTPS: "127.0.0.1:0"}
	dir := filepath.Join(t.TempDir(), "certs")
	s := start(t, Config{Listen: https, TLS: &TLSConf{Dir: dir}})
	if m := fileMode(t, dir); m != 0o700 {
		t.Errorf("directory %o", m)
	}
	key := filepath.Join(dir, "server-key.pem")
	if m := fileMode(t, key); m != 0o600 {
		t.Errorf("new key %o", m)
	}
	_ = s.Close()
	if err := os.WriteFile(key, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(key, 0o644); err != nil {
		t.Fatal(err)
	}
	// Whoever opened the old file must not see the new key through it.
	old, err := os.Open(key)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	start(t, Config{Listen: https, TLS: &TLSConf{Dir: dir}})
	if m := fileMode(t, key); m != 0o600 {
		t.Errorf("replaced key %o", m)
	}
	if b, _ := io.ReadAll(old); string(b) != "old" {
		t.Error("the new key was written into the old, readable file")
	}
	if m := fileMode(t, filepath.Join(dir, "ca.pem")); m != 0o644 {
		t.Errorf("ca.pem %o", m)
	}
	files, _ := os.ReadDir(dir)
	if len(files) != 3 {
		t.Errorf("left behind: %v", files)
	}
}

// A temporary directory the server made goes with it, on Close and when
// Start fails.
func TestTLSTempDirRemoved(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	left := func() int {
		files, err := os.ReadDir(tmp)
		if err != nil {
			t.Fatal(err)
		}
		return len(files)
	}
	s := start(t, Config{Listen: Listen{HTTPS: "127.0.0.1:0"}})
	if left() != 1 {
		t.Fatalf("%d temporary directories while serving", left())
	}
	_ = s.Close()
	if left() != 0 {
		t.Error("the temporary directory outlived Close")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	bad, err := New(Config{Listen: Listen{HTTPS: "127.0.0.1:0", GRPC: ln.Addr().String()}})
	if err != nil {
		t.Fatal(err)
	}
	if err := bad.Start(context.Background()); err == nil {
		t.Fatal("started on a port in use")
	}
	if left() != 0 {
		t.Error("the temporary directory outlived a failed Start")
	}
}
