package cli

import (
	"testing"

	"github.com/dipjyotimetia/typhon/internal/controller"
)

// Any one TLS flag must turn TLS on: a flag that is ignored would send the
// bearer token over plaintext.
func TestClientTLSAnyFlagTurnsTLSOn(t *testing.T) {
	cfg, err := clientTLS(false, controller.ClientTLSFiles{})
	if err != nil || cfg != nil {
		t.Fatalf("no flags: got %v, %v; want plaintext", cfg, err)
	}
	cfg, err = clientTLS(true, controller.ClientTLSFiles{})
	if err != nil || cfg == nil {
		t.Fatalf("--tls: got %v, %v; want a TLS config", cfg, err)
	}
	cfg, err = clientTLS(false, controller.ClientTLSFiles{ServerName: "controller.test"})
	if err != nil || cfg == nil || cfg.ServerName != "controller.test" {
		t.Fatalf("--tls-server-name alone: got %v, %v; want TLS with that name", cfg, err)
	}
	// --tls-key (or --tls-cert) alone must fail, not fall back to plaintext.
	for _, f := range []controller.ClientTLSFiles{{Key: "key.pem"}, {Cert: "cert.pem"}} {
		if cfg, err := clientTLS(false, f); err == nil {
			t.Fatalf("%+v: got %v, nil; want the needs-both error", f, cfg)
		}
	}
	// The admin client goes through the same helper.
	af := adminClientFlags{token: "t", tlsKey: "key.pem"}
	if _, _, _, err := af.client(t.Context()); err == nil {
		t.Fatal("admin client with --tls-key alone: want an error, not plaintext")
	}
}

func TestServerTLSNoFlagsIsPlaintext(t *testing.T) {
	if cfg, err := serverTLS(controller.ServerTLSFiles{}); err != nil || cfg != nil {
		t.Fatalf("no flags: got %v, %v; want plaintext", cfg, err)
	}
	if _, err := serverTLS(controller.ServerTLSFiles{ClientCA: "ca.pem"}); err == nil {
		t.Fatal("--tls-client-ca alone: want the needs-both error")
	}
}
