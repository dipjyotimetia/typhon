package run

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/engine/record"
)

// net/http finishes a dial after the request that wanted it is over, so a
// connection can open after the last journey. One that opened between the
// last interval's cut and the read of the run totals was in the totals only,
// and the bundle was refused: "bundle: counter http.connections_opened
// interval sum 1 != total 2". The run then ended with exit 3 and no
// evidence.
func TestConnectionOpenedWhileTheEvidenceIsWritten(t *testing.T) {
	plan := compileYAML(t, "name: late\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: vus:1\n    steps:\n      - pause: 1s\n")
	out := filepath.Join(t.TempDir(), "o")
	r := newRunner(context.Background(), withDefaults(Config{Plan: plan, OutDir: out}), arrivalBudget{}, nil)
	r.rec, r.clock, r.wallStart = record.New(), port.NewSystem(), time.Now()
	r.live, r.gen = newLiveWindow(), newGenSampler()
	r.started.Add(1)
	r.done.Add(1)
	conns, nanos := connCounter(r.rec, "http"), connNanos(r.rec, "http")
	conns.Dialed(nil)
	// finish releases the files it held back for the bundle after the last
	// interval is cut and before the totals are read.
	r.releaseFiles = func() {
		conns.Dialed(nil)
		conns.Handshaking()
		nanos.Add("tls_cpu_nanos", time.Millisecond)
	}
	sum, err := r.finish(nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := LoadBundle(out)
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]map[string]uint64{"bundle": b.Counters, "summary": sum.Counters} {
		if c["http.connections_opened"] != 1 || c["http.tls_started"] != 0 || c["http.tls_cpu_nanos"] != 0 {
			t.Errorf("%s counts connections opened %d, handshakes %d (%d ns), want only the one before the cut",
				name, c["http.connections_opened"], c["http.tls_started"], c["http.tls_cpu_nanos"])
		}
	}
}
