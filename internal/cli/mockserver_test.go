package cli

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TLS settings with nothing to apply to are refused, not dropped, and the
// listen flags count: they are applied before the config is checked.
func TestMockServerTLSFlags(t *testing.T) {
	dir := t.TempDir()
	conf := filepath.Join(dir, "tls.yaml")
	dxWrite(t, conf, "listen: {http: \"127.0.0.1:0\"}\ntls: {hosts: [localhost]}\n")
	off := []string{"mock-server", "--http", "127.0.0.1:0", "--grpc", "", "--pubsub", "", "--temporal", ""}
	for name, args := range map[string][]string{
		"tls-dir alone":          append(off[:len(off):len(off)], "--tls-dir", dir),
		"tls without a listener": {"mock-server", "--config", conf},
		"print-config":           {"mock-server", "--config", conf, "--print-config"},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		_, errb, code := dxRun(t, ctx, args...)
		cancel()
		if code != 3 || !strings.Contains(errb, "--https") {
			t.Errorf("%s: exit %d %q", name, code, errb)
		}
	}
	if _, errb, code := dxRun(t, nil, "mock-server", "--config", conf, "--https", "127.0.0.1:0", "--print-config"); code != 0 {
		t.Errorf("tls section with --https: exit %d %q", code, errb)
	}
}

// The banner names the protocols the HTTPS listener offers.
func TestMockServerBannerProtocols(t *testing.T) {
	for conf, want := range map[string]string{
		"tls: {http2: false}": "TLS, http/1.1 only)",
		"tls: {http2: true}":  "TLS, h2 and http/1.1)",
	} {
		path := filepath.Join(t.TempDir(), "m.yaml")
		dxWrite(t, path, "listen: {https: \"127.0.0.1:0\"}\n"+conf+"\n")
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		out, errb, code := dxRun(t, ctx, "mock-server", "--config", path)
		cancel()
		if code != 0 || !strings.Contains(out, want) {
			t.Errorf("%s: exit %d %s\n%s", conf, code, errb, out)
		}
	}
}
