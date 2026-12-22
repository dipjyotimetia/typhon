package tlsconf

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"testing"
	"time"
)

// issuer is a CA for the tests of Verifier.
type issuer struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func issue(t *testing.T, by *issuer, name string, ca bool, from, to time.Time) *issuer {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, _ := rand.Int(rand.Reader, big.NewInt(1<<62))
	c := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: name}, NotBefore: from, NotAfter: to,
		IsCA: ca, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature}
	if ca {
		c.KeyUsage |= x509.KeyUsageCertSign
	} else {
		c.DNSNames = []string{name}
	}
	parent, signer := c, key
	if by != nil {
		parent, signer = by.cert, by.key
	}
	der, err := x509.CreateCertificate(rand.Reader, c, parent, &key.PublicKey, signer)
	if err != nil {
		t.Fatal(err)
	}
	out, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &issuer{cert: out, key: key}
}

func (i *issuer) serve(chain ...*issuer) tls.Certificate {
	out := tls.Certificate{PrivateKey: i.key, Certificate: [][]byte{i.cert.Raw}}
	for _, c := range chain {
		out.Certificate = append(out.Certificate, c.cert.Raw)
	}
	return out
}

func pool(cas ...*issuer) *x509.CertPool {
	p := x509.NewCertPool()
	for _, c := range cas {
		p.AddCert(c.cert)
	}
	return p
}

// shake makes one handshake over loopback with v checking the server (none:
// crypto/tls itself).
func shake(v *Verifier, cfg *tls.Config, cert tls.Certificate) error {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		panic(err)
	}
	defer client.Close()
	go func() {
		server, err := ln.Accept()
		if err != nil {
			return
		}
		defer server.Close()
		s := tls.Server(server, &tls.Config{Certificates: []tls.Certificate{cert}})
		if s.Handshake() == nil {
			_, _ = s.Read(make([]byte, 1))
		}
	}()
	cfg = cfg.Clone()
	v.Apply(cfg)
	_ = client.SetDeadline(time.Now().Add(10 * time.Second))
	return tls.Client(client, cfg).Handshake()
}

// A remembered chain is accepted again without checking its signatures;
// anything else that differs (the certificates, the name, the roots, the
// time) is checked in full and refused with the error crypto/tls gives.
func TestVerifierIsAsStrictAsCryptoTLS(t *testing.T) {
	now := time.Now()
	from, to := now.Add(-time.Hour), now.Add(48*time.Hour)
	root := issue(t, nil, "root", true, from, to)
	mid := issue(t, root, "mid", true, from, now.Add(24*time.Hour))
	leaf := issue(t, mid, "a.test", false, from, to)
	rogueRoot := issue(t, nil, "root", true, from, to)
	rogue := issue(t, rogueRoot, "a.test", false, from, to)
	expired := issue(t, mid, "a.test", false, from, now.Add(-time.Minute))
	notYet := issue(t, mid, "a.test", false, now.Add(time.Hour), to)

	v := NewVerifier()
	if !v.on {
		t.Skip("crypto/tls does all the checking here")
	}
	checks := 0
	verify := v.verify
	v.verify = func(c *x509.Certificate, o x509.VerifyOptions) ([][]*x509.Certificate, error) {
		checks++
		return verify(c, o)
	}
	good := &tls.Config{RootCAs: pool(root), ServerName: "a.test"}
	for range 5 {
		if err := shake(v, good, leaf.serve(mid)); err != nil {
			t.Fatal(err)
		}
	}
	if checks != 1 {
		t.Errorf("the chain was checked %d times, want once", checks)
	}
	for _, c := range []struct {
		name string
		cfg  *tls.Config
		cert tls.Certificate
	}{
		{"another CA of the same name", good, rogue.serve(rogueRoot)},
		{"the known leaf without its intermediate", good, leaf.serve()},
		{"an expired leaf", good, expired.serve(mid)},
		{"a leaf not valid yet", good, notYet.serve(mid)},
		{"another name", &tls.Config{RootCAs: good.RootCAs, ServerName: "b.test"}, leaf.serve(mid)},
		{"other roots", &tls.Config{RootCAs: pool(rogueRoot), ServerName: "a.test"}, leaf.serve(mid)},
	} {
		for range 2 { // a refusal is not remembered as an acceptance
			want, got := shake(nil, c.cfg, c.cert), shake(v, c.cfg, c.cert)
			if want == nil || got == nil {
				t.Fatalf("%s: accepted (crypto/tls: %v, Verifier: %v)", c.name, want, got)
			}
			if _, ok := got.(*tls.CertificateVerificationError); !ok { //nolint:errorlint // the type crypto/tls returns, unwrapped
				t.Errorf("%s: error type %T", c.name, got)
			}
			// The expiry messages carry the time of the check.
			if c.name != "an expired leaf" && c.name != "a leaf not valid yet" && got.Error() != want.Error() {
				t.Errorf("%s:\n got %v\nwant %v", c.name, got, want)
			}
		}
	}
	// A server that shows the known certificate without its key.
	stolen := leaf.serve(mid)
	stolen.PrivateKey = rogue.key
	if err := shake(v, good, stolen); err == nil {
		t.Error("accepted a server that does not hold the certificate's key")
	}

	// The intermediate expires: refused, though the leaf is still valid,
	// and crypto/tls is left to do the checking.
	was := v.now
	v.now = func() time.Time { return now.Add(25 * time.Hour) }
	if err := v.check(good.RootCAs, "a.test", []*x509.Certificate{leaf.cert, mid.cert}); err == nil {
		t.Error("accepted a chain whose intermediate has expired")
	}
	cfg := good.Clone()
	v.Apply(cfg)
	if cfg.InsecureSkipVerify || cfg.VerifyConnection != nil {
		t.Error("still in charge after a chain expired")
	}
	v.now = was
}

// Configs that check nothing, or more than the chain, keep their behaviour.
func TestVerifierLeavesOtherConfigsAlone(t *testing.T) {
	v := NewVerifier()
	for name, cfg := range map[string]*tls.Config{
		"insecure": {ServerName: "a", InsecureSkipVerify: true}, //nolint:gosec // what is tested
		"no name":  {},
		"callback": {ServerName: "a", VerifyPeerCertificate: func([][]byte, [][]*x509.Certificate) error { return nil }},
	} {
		skip := cfg.InsecureSkipVerify
		v.Apply(cfg)
		if cfg.VerifyConnection != nil || cfg.InsecureSkipVerify != skip {
			t.Errorf("%s: changed", name)
		}
	}
}

// key_exchange sets what the client offers, for one host too; without it
// the choice stays Go's.
func TestKeyExchange(t *testing.T) {
	s, err := Parse(map[string]string{"tls.key_exchange": "X25519MLKEM768, X25519", "tls.hosts.old.test.key_exchange": "P-256"})
	if err != nil {
		t.Fatal(err)
	}
	if c := s.For("x").CurvePreferences; len(c) != 2 || c[0] != tls.X25519MLKEM768 || c[1] != tls.X25519 {
		t.Errorf("offers %v", c)
	}
	if c := s.For("old.test").CurvePreferences; len(c) != 1 || c[0] != tls.CurveP256 {
		t.Errorf("old.test offers %v", c)
	}
	if s, err = Parse(nil); err != nil || s.Default().CurvePreferences != nil {
		t.Errorf("default: %v %v", s.Default().CurvePreferences, err)
	}
	if _, err := Parse(map[string]string{"tls.key_exchange": "X448"}); err == nil {
		t.Error("X448: no error")
	}
}
