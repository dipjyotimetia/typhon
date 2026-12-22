package report

import (
	"bytes"
	"maps"
	"regexp"
	"strings"
	"testing"
	"time"
)

// Connections opened, handshakes and abandoned dials show per adapter in
// the text summary and the HTML report, and not at all without the
// counters (older evidence).
func TestConnectionsShown(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	ev := &Evidence{Start: start, End: start.Add(time.Second), SendWindow: time.Second, Counters: map[string]uint64{"ops.total": 10}}
	render := func() (string, string) {
		t.Helper()
		var text, html bytes.Buffer
		if err := WriteText(ev, &text, TextOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := Render(ev, &html, Options{}); err != nil {
			t.Fatal(err)
		}
		return text.String(), html.String()
	}
	text, html := render()
	if strings.Contains(text, "connections") || strings.Contains(html, `id="connections"`) {
		t.Error("connections shown without counters")
	}
	maps.Copy(ev.Counters, map[string]uint64{
		"http.connections_opened": 41, "http.tls_started": 44, "http.tls_handshakes": 40, "http.tls_resumed": 12, "http.tls_failed": 1, "http.dials_abandoned": 3075, "http.tls_cpu_nanos": 39_400_000,
		"grpc.connections_opened": 4,
	})
	text, html = render()
	for _, want := range []string{"http 41 opened", "40 TLS handshakes (12 resumed), 1 failed, 3 unfinished, 0.04 s of CPU", "3,075 dials abandoned", "grpc 4 opened"} {
		if !strings.Contains(text, want) {
			t.Errorf("text lacks %q:\n%s", want, text)
		}
	}
	ids := map[string]bool{}
	for _, m := range regexp.MustCompile(` id="([^"]+)"`).FindAllStringSubmatch(html, -1) {
		if ids[m[1]] {
			t.Errorf("duplicate id %q in the HTML report", m[1])
		}
		ids[m[1]] = true
	}
	for _, want := range []string{`id="connections"`, "Dials abandoned", "TLS unfinished", "3,075", "TLS CPU", "39.4 ms", ">grpcstream<"} {
		if got := strings.Contains(html, want); got != (want != ">grpcstream<") {
			t.Errorf("html contains %q: %v", want, got)
		}
	}
}
