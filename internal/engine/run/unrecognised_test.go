package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/record"
	"github.com/dipjyotimetia/typhon/internal/engine/summary"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// The latency of the receives that waited past an answer is recorded on
// its own too: a histogram and an exact sum, of the same samples as in the
// step's latency series, and in no list of the run's metrics.
func TestUnrecognisedOpsLatencyIsRecordedApart(t *testing.T) {
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		for {
			_, msg, err := c.Read(r.Context())
			if err != nil {
				return
			}
			_ = c.Write(r.Context(), websocket.MessageText, msg)
		}
	}))
	defer hs.Close()
	plan := compileYAML(t, "name: unrecognised\nseed: 1\nhardEnd: 10s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: 'vus:1,iterations=3'\n    steps:\n"+
		"      - {name: open, op: websocket, kind: ws_connect, url: 'ws"+strings.TrimPrefix(hs.URL, "http")+"'}\n"+
		"      - {name: ok, op: websocket, kind: ws_send, body: ack}\n"+
		"      - {name: ack, op: websocket, kind: ws_receive, payload: {match: ack}, timeout: 5s}\n"+
		"      - {name: bad, op: websocket, kind: ws_send, body: error}\n"+
		"      - {name: wait, op: websocket, kind: ws_receive, payload: {match: ack}, timeout: 200ms, onError: continue}\n")
	out := filepath.Join(t.TempDir(), "o")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: out, AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	if n := sum.Counters["messages.s.wait.unrecognised"]; n != 3 {
		t.Fatalf("%d unrecognised, want 3", n)
	}
	if _, ok := sum.Counters["messages.s.ack.unrecognised"]; ok {
		t.Error("a receive that matched counts as unrecognised")
	}
	apart, all := bundledHistogram(t, sum.BundleDir, record.UnrecognisedPrefix+"s.wait"), bundledHistogram(t, sum.BundleDir, "s.wait.latency_nano")
	if apart.TotalCount() != 3 || !apart.Equals(all) {
		t.Fatalf("histogram apart %v, the step's %v", apart, all)
	}
	exact := float64(sum.Counters["messages.s.wait.unrecognised_nano"]) / 3
	if d := exact - apart.Mean(); d > 1e5 || d < -1e5 || exact < 2e8 {
		t.Errorf("exact mean %.0f ns, the histogram's %.0f", exact, apart.Mean())
	}
	s, err := summary.FromEvidenceDir(sum.BundleDir)
	if err != nil {
		t.Fatal(err)
	}
	for k := range s.Metrics {
		if strings.HasPrefix(k, record.UnrecognisedPrefix) {
			t.Errorf("summary.json lists %s as a metric", k)
		}
	}
	for k := range sum.Histograms {
		if strings.HasPrefix(k, record.UnrecognisedPrefix) {
			t.Errorf("the run's summary lists %s", k)
		}
	}
}

func bundledHistogram(t *testing.T, dir, series string) *hdr.Histogram {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "histograms", series+".pb"))
	if err != nil {
		t.Fatal(err)
	}
	var msg evidencev1.Histogram
	if err := proto.Unmarshal(raw, &msg); err != nil {
		t.Fatal(err)
	}
	h, err := iev.Decompress(msg.GetHdrCompressed())
	if err != nil {
		t.Fatal(err)
	}
	return h
}
