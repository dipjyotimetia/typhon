package mockserver

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"
)

// TLSConf is the HTTPS listener's (listen.https) and, with GRPC, the gRPC
// listener's transport security. Without CertFile and KeyFile a CA and a
// server certificate it signs are generated at start and written to Dir
// as ca.pem, server.pem and server-key.pem, so a client can trust ca.pem.
type TLSConf struct {
	CertFile string `json:"certFile,omitempty" yaml:"certFile,omitempty"`
	KeyFile  string `json:"keyFile,omitempty" yaml:"keyFile,omitempty"`
	// Dir is where the generated files go (default: a new temporary
	// directory, printed at start and removed on exit). --tls-dir
	// overrides it.
	Dir string `json:"dir,omitempty" yaml:"dir,omitempty"`
	// Hosts are the generated certificate's names and addresses (default
	// localhost, 127.0.0.1 and ::1).
	Hosts []string `json:"hosts,omitempty" yaml:"hosts,omitempty"`
	// HTTP2 offers h2 in ALPN beside http/1.1 (default true).
	HTTP2 *bool `json:"http2,omitempty" yaml:"http2,omitempty"`
	// MaxConcurrentStreams is the h2 SETTINGS limit on the HTTPS listener
	// (0 keeps Go's 250).
	MaxConcurrentStreams uint32 `json:"maxConcurrentStreams,omitempty" yaml:"maxConcurrentStreams,omitempty"`
	// GRPC serves the gRPC listener over TLS with the same certificate.
	GRPC bool `json:"grpc,omitempty" yaml:"grpc,omitempty"`
}

// validate also refuses a setting nothing would use, given the listeners:
// a test that believes it runs over TLS, or with a stream limit, and does
// not, measures something else.
func (t *TLSConf) validate(l Listen) error {
	if t == nil {
		return nil
	}
	if (t.CertFile == "") != (t.KeyFile == "") {
		return errors.New("certFile and keyFile go together")
	}
	if slices.Contains(t.Hosts, "") {
		return errors.New("hosts must not be empty strings")
	}
	if l.HTTPS == "" {
		if !t.GRPC || l.GRPC == "" {
			return errors.New("nothing listens over TLS: set listen.https (--https), or tls.grpc with listen.grpc")
		}
		if t.HTTP2 != nil || t.MaxConcurrentStreams > 0 {
			return errors.New("http2 and maxConcurrentStreams are the HTTPS listener's: set listen.https (--https), or for gRPC grpc.maxConcurrentStreams")
		}
	}
	if t.CertFile != "" && (t.Dir != "" || len(t.Hosts) > 0) {
		return errors.New("dir (--tls-dir) and hosts are for a generated certificate: leave them out with certFile and keyFile")
	}
	if !t.http2() && t.MaxConcurrentStreams > 0 {
		return errors.New("maxConcurrentStreams is an HTTP/2 limit: leave it out with http2: false")
	}
	return nil
}

func (t *TLSConf) http2() bool { return t == nil || t.HTTP2 == nil || *t.HTTP2 }

// tlsStats counts the HTTPS listener's handshakes and requests by
// protocol.
type tlsStats struct {
	handshakes, failures, resumed atomic.Int64
	h2, h1                        atomic.Int64
}

func (t *tlsStats) reset() {
	t.handshakes.Store(0)
	t.failures.Store(0)
	t.resumed.Store(0)
	t.h2.Store(0)
	t.h1.Store(0)
}

// HTTPSConnStats are the HTTPS listener's connections, as HTTPConnStats,
// with its TLS handshakes (connections whose handshake completed and that
// then carried a request; failed handshakes, such as a client that does
// not trust the certificate; and how many of the completed resumed a
// session) and its requests by protocol.
type HTTPSConnStats struct {
	HTTPConnStats
	Handshakes        int64            `json:"handshakes"`
	HandshakeFailures int64            `json:"handshakeFailures"`
	Resumed           int64            `json:"resumed"`
	RequestsByProto   map[string]int64 `json:"requestsByProto"`
}

func (t *tlsStats) snapshot(c *connTracker) *HTTPSConnStats {
	return &HTTPSConnStats{
		HTTPConnStats:     *c.snapshot(),
		Handshakes:        t.handshakes.Load(),
		HandshakeFailures: t.failures.Load(),
		Resumed:           t.resumed.Load(),
		RequestsByProto:   map[string]int64{"h2": t.h2.Load(), "http/1.1": t.h1.Load()},
	}
}

// connState counts a connection's handshake when it first becomes
// active: a TLS 1.3 server finishes its side before the client has
// checked the certificate, so a handshake counts once the client sent
// something over it.
func (t *tlsStats) connState(c net.Conn, st http.ConnState) {
	connState(c, st)
	if st != http.StateActive {
		return
	}
	tc, ok := c.(*tls.Conn)
	if !ok {
		return
	}
	if tr, ok := tc.NetConn().(*trackedConn); ok && tr.handshook.CompareAndSwap(false, true) {
		t.handshakes.Add(1)
		if tc.ConnectionState().DidResume {
			t.resumed.Add(1)
		}
	}
}

// countProto counts each request by its protocol.
func (t *tlsStats) countProto(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 {
			t.h2.Add(1)
		} else {
			t.h1.Add(1)
		}
		next.ServeHTTP(w, r)
	})
}

// handshakeLog is the HTTPS server's error log: it counts failed
// handshakes and passes every other line to the standard logger.
type handshakeLog struct{ t *tlsStats }

func (h handshakeLog) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("TLS handshake error")) {
		h.t.failures.Add(1)
		return len(p), nil
	}
	return log.Writer().Write(p)
}

// serverTLS loads or generates the certificate. dir is where generated
// files were written ("" when the config names its own).
func serverTLS(c *TLSConf) (cfg *tls.Config, dir string, err error) {
	if c == nil {
		c = &TLSConf{}
	}
	if c.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
		if err != nil {
			return nil, "", fmt.Errorf("tls: %w", err)
		}
		return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}, "", nil
	}
	dir = c.Dir
	if dir == "" {
		if dir, err = os.MkdirTemp("", "typhon-mock-tls-"); err != nil {
			return nil, "", err
		}
	} else if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, "", err
	}
	hosts := c.Hosts
	if len(hosts) == 0 {
		hosts = []string{"localhost", "127.0.0.1", "::1"}
	}
	cert, err := generateCert(dir, hosts)
	if err != nil {
		if c.Dir == "" {
			_ = os.RemoveAll(dir)
		}
		return nil, "", fmt.Errorf("tls: %w", err)
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}, dir, nil
}

// generateCert makes an ECDSA P-256 CA and a server certificate for hosts
// it signs, valid 10 days, and writes ca.pem, server.pem and
// server-key.pem to dir.
func generateCert(dir string, hosts []string) (tls.Certificate, error) {
	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(now.UnixNano()),
		Subject:               pkix.Name{CommonName: "Typhon mock-server CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(10 * 24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		return tls.Certificate{}, err
	}
	ca, _ := x509.ParseCertificate(caDER)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(now.UnixNano() + 1),
		Subject:      pkix.Name{CommonName: hosts[0]},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(10 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	for _, h := range hosts {
		if ip := net.ParseIP(h); ip != nil {
			tmpl.IPAddresses = append(tmpl.IPAddresses, ip)
		} else {
			tmpl.DNSNames = append(tmpl.DNSNames, h)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		return tls.Certificate{}, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return tls.Certificate{}, err
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	for _, f := range []struct {
		name string
		data []byte
		mode os.FileMode
	}{{"ca.pem", caPEM, 0o644}, {"server.pem", certPEM, 0o644}, {"server-key.pem", keyPEM, 0o600}} {
		if err := replaceFile(filepath.Join(dir, f.name), f.data, f.mode); err != nil {
			return tls.Certificate{}, err
		}
	}
	return tls.X509KeyPair(certPEM, keyPEM)
}

// replaceFile writes data to a new file (0600 until complete) and renames
// it to path, so neither the mode of a file already there nor a reader
// that has it open reaches the new content.
func replaceFile(path string, data []byte, mode os.FileMode) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Chmod(mode)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
	return err
}

// newHTTPSServer is the HTTPS listener's server: the shop routes over TLS,
// shaped by the http section as the cleartext listener is, counting
// handshakes and requests by protocol.
func (s *Server) newHTTPSServer(base *tls.Config) *http.Server {
	s.tlsStats = &tlsStats{}
	ts := s.tlsStats
	hs := &http.Server{
		Handler:           ts.countProto(s.httpRoutes()),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		TLSConfig:         base.Clone(),
		ErrorLog:          log.New(handshakeLog{ts}, "", 0),
		ConnState:         ts.connState,
	}
	if c := s.cfg.HTTP; c != nil && c.IdleTimeout > 0 {
		hs.IdleTimeout = c.IdleTimeout.d()
	}
	if c := s.cfg.HTTP; c != nil && c.MaxRequestsPerConn > 0 {
		hs.ConnContext = connContext
		hs.Handler = ts.countProto(limitRequests(s.httpRoutes(), int64(c.MaxRequestsPerConn)))
	}
	if !s.cfg.TLS.http2() {
		var p http.Protocols
		p.SetHTTP1(true)
		hs.Protocols = &p
	} else if n := s.cfg.TLS.maxStreams(); n > 0 {
		hs.HTTP2 = &http.HTTP2Config{MaxConcurrentStreams: int(n)}
	}
	s.httpsConns = newConnTracker(s.cfg.HTTP, hs.IdleTimeout)
	return hs
}

func (t *TLSConf) maxStreams() uint32 {
	if t == nil {
		return 0
	}
	return t.MaxConcurrentStreams
}

// netConn is the connection under a TLS one, else c.
func netConn(c net.Conn) net.Conn {
	if tc, ok := c.(*tls.Conn); ok {
		return tc.NetConn()
	}
	return c
}
