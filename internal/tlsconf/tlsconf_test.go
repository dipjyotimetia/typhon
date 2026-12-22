package tlsconf_test

import (
	"crypto/tls"
	"testing"

	"github.com/dipjyotimetia/typhon/internal/tlsconf"
	"github.com/dipjyotimetia/typhon/internal/tlsconf/tlstest"
)

func TestParseDefaultsAndHosts(t *testing.T) {
	pki := tlstest.New(t)
	s, err := tlsconf.Parse(map[string]string{
		"tls.ca_file":                           pki.CAFile,
		"tls.min_version":                       "1.3",
		"tls.hosts.api.example.com.server_name": "internal.example",
		"tls.hosts.api.example.com.cert_file":   pki.ClientCert,
		"tls.hosts.api.example.com.key_file":    pki.ClientKey,
		"allow_hosts":                           "x",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !s.Configured {
		t.Fatal("not configured")
	}
	d := s.For("other")
	if d.MinVersion != tls.VersionTLS13 || d.RootCAs == nil || len(d.Certificates) != 0 || d.ServerName != "" {
		t.Fatalf("default %+v", d)
	}
	h := s.For("API.example.com.")
	if h.ServerName != "internal.example" || h.RootCAs == nil || len(h.Certificates) != 1 || h.MinVersion != tls.VersionTLS13 {
		t.Fatalf("host %+v", h)
	}
}

func TestParseErrors(t *testing.T) {
	for _, cfg := range []map[string]string{
		{"tls.min_version": "2.0"},
		{"tls.ca_file": "/no/such/file"},
		{"tls.cert_file": "x"},
		{"tls.bogus": "1"},
		{"tls.insecure_skip_verify": "maybe"},
		{"tls.session_resumption": "sometimes"},
	} {
		if _, err := tlsconf.Parse(cfg); err == nil {
			t.Errorf("%v: no error", cfg)
		}
	}
	s, err := tlsconf.Parse(nil)
	if err != nil || s.Configured || s.Default().MinVersion != tls.VersionTLS12 {
		t.Fatalf("empty: %v %+v", err, s)
	}
}

// A client's configs share one session cache, two clients do not, For
// alone has none, and session_resumption shared and off override that, also
// for one host.
func TestSessionResumptionScope(t *testing.T) {
	parse := func(cfg map[string]string) *tlsconf.Set {
		t.Helper()
		s, err := tlsconf.Parse(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := parse(map[string]string{"tls.hosts.other.test.min_version": "1.3", "tls.hosts.off.test.session_resumption": "off"})
	a, b := s.Client(), s.Client()
	if c := a.For("x").ClientSessionCache; c == nil || c != a.For("y").ClientSessionCache {
		t.Error("one client's connections do not share sessions")
	}
	if a.For("x").ClientSessionCache == b.For("x").ClientSessionCache {
		t.Error("two clients share sessions")
	}
	if c := a.For("other.test").ClientSessionCache; c == nil || c == a.For("x").ClientSessionCache {
		t.Error("a host with its own settings must have its own sessions")
	}
	if a.For("off.test").ClientSessionCache != nil {
		t.Error("off for one host still resumes")
	}
	if s.For("x").ClientSessionCache != nil {
		t.Error("a connection of no client resumes sessions")
	}
	s = parse(map[string]string{"tls.session_resumption": "shared"})
	if c := s.For("x").ClientSessionCache; c == nil || c != s.Client().For("x").ClientSessionCache || c != s.Client().For("x").ClientSessionCache {
		t.Error("shared: not one cache for all")
	}
	if parse(map[string]string{"tls.session_resumption": "off"}).Client().For("x").ClientSessionCache != nil {
		t.Error("off: a cache")
	}
	if (*tlsconf.Client)(nil).For("x") == nil {
		t.Error("no config from an unprepared client")
	}
}
