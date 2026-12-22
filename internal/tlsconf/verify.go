package tlsconf

import (
	"crypto/fips140"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"
)

// Verifier checks server certificates exactly as crypto/tls does, but
// remembers the chains it accepted, so a run that opens thousands of
// connections to one target checks the signatures of its chain once. A
// check is one signature verification per certificate, about a tenth of a
// handshake for a short chain and more for a long one.
//
// What is remembered is that a chain is good for a server name under a set
// of roots; it is looked up by all of these and by every byte of every
// certificate the server sent, and used only inside the validity period of
// the certificates it was accepted with. Nothing else in the answer of
// x509.Certificate.Verify can change between two calls, and crypto/tls
// checks no revocation. A rejected chain is not remembered. The proof that
// the server holds the certificate's key is made anew in every handshake,
// by crypto/tls.
//
// The zero value is not ready; use NewVerifier.
type Verifier struct {
	on     bool
	now    func() time.Time
	verify func(*x509.Certificate, x509.VerifyOptions) ([][]*x509.Certificate, error)

	mu    sync.Mutex
	known map[chainKey]period
	// lapse is when the first of the accepted chains stops being valid.
	// From then on crypto/tls does all the checking: it also knows not to
	// offer a session whose chain has expired, which Apply hides from it.
	lapse time.Time
}

type chainKey struct {
	roots *x509.CertPool
	name  string
	sum   [sha256.Size]byte
}

// period is when every certificate of an accepted chain is valid.
type period struct{ from, to time.Time }

func (p period) holds(t time.Time) bool { return !t.Before(p.from) && !t.After(p.to) }

// maxKnownChains bounds what a Verifier remembers.
const maxKnownChains = 1024

// NewVerifier returns a Verifier that remembers nothing yet.
func NewVerifier() *Verifier {
	// crypto/tls checks more than Verify does in FIPS mode and under the
	// tlsauth setting, and the platform does the checking on Windows and
	// macOS, by rules that can change: leave those to it.
	on := !fips140.Enabled() && !strings.Contains(os.Getenv("GODEBUG"), "tlsauth")
	switch runtime.GOOS {
	case "windows", "darwin", "ios":
		on = false
	}
	return &Verifier{
		on: on, now: time.Now, known: map[chainKey]period{},
		verify: (*x509.Certificate).Verify,
	}
}

// Apply makes cfg, a client config the caller owns, check the server with
// v. It leaves alone a config that checks nothing (InsecureSkipVerify),
// checks more (its own callbacks) or lacks a ServerName.
func (v *Verifier) Apply(cfg *tls.Config) {
	if v == nil || !v.on || cfg.InsecureSkipVerify || cfg.ServerName == "" || cfg.Time != nil ||
		cfg.VerifyConnection != nil || cfg.VerifyPeerCertificate != nil || cfg.EncryptedClientHelloConfigList != nil {
		return
	}
	v.mu.Lock()
	lapsed := !v.lapse.IsZero() && v.now().After(v.lapse)
	v.mu.Unlock()
	if lapsed {
		return
	}
	roots, name := cfg.RootCAs, cfg.ServerName
	// Not a way around the check: it moves to VerifyConnection, which
	// crypto/tls calls in every handshake, resumed ones too, and whose
	// error ends it.
	cfg.InsecureSkipVerify = true //nolint:gosec // VerifyConnection checks the chain and the name
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		return v.check(roots, name, cs.PeerCertificates)
	}
}

func (v *Verifier) check(roots *x509.CertPool, name string, certs []*x509.Certificate) error {
	now := v.now()
	key := chainKey{roots: roots, name: name, sum: chainSum(certs)}
	v.mu.Lock()
	p, ok := v.known[key]
	v.mu.Unlock()
	if ok && p.holds(now) {
		return nil
	}
	if len(certs) == 0 {
		return &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}
	}
	// As crypto/tls verifies.
	opts := x509.VerifyOptions{Roots: roots, CurrentTime: now, DNSName: name, Intermediates: x509.NewCertPool()}
	for _, c := range certs[1:] {
		opts.Intermediates.AddCert(c)
	}
	chains, err := v.verify(certs[0], opts)
	if err != nil {
		return &tls.CertificateVerificationError{UnverifiedCertificates: certs, Err: err}
	}
	p = longest(chains)
	v.mu.Lock()
	defer v.mu.Unlock()
	if len(v.known) >= maxKnownChains {
		clear(v.known)
	}
	v.known[key] = p
	if v.lapse.IsZero() || p.to.Before(v.lapse) {
		v.lapse = p.to
	}
	return nil
}

// longest is the validity period of the chain that is valid longest.
func longest(chains [][]*x509.Certificate) period {
	var best period
	for _, chain := range chains {
		var p period
		for i, c := range chain {
			if i == 0 || c.NotBefore.After(p.from) {
				p.from = c.NotBefore
			}
			if i == 0 || c.NotAfter.Before(p.to) {
				p.to = c.NotAfter
			}
		}
		if p.to.After(best.to) {
			best = p
		}
	}
	return best
}

func chainSum(certs []*x509.Certificate) (sum [sha256.Size]byte) {
	h := sha256.New()
	var n [8]byte
	for _, c := range certs {
		binary.BigEndian.PutUint64(n[:], uint64(len(c.Raw)))
		h.Write(n[:])
		h.Write(c.Raw)
	}
	h.Sum(sum[:0])
	return sum
}
