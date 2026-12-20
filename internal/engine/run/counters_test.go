package run_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	evidencev1 "github.com/dipjyotimetia/typhon/gen/go/typhon/evidence/v1"
	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	"google.golang.org/protobuf/proto"
)

const twoStepScenario = `name: two
seed: 1
hardEnd: 5s
allowHosts: ["127.0.0.1"]
scenarios:
  - name: two
    workload: constant:1000/s
    slots: 1
    inFlight: 4
    steps:
      - name: a
        op: http
        kind: get
        url: SERVER/a
        timeout: 2s
      - name: b
        op: http
        kind: get
        url: SERVER/b
        timeout: 2s
      - end: true
`

// ops.* counters count requests and journey counters count journeys: three
// journeys of two requests, one of whose second requests fails, are six
// requests (five ok, one failed) and three journeys (two completed, one
// failed). ops.completed and ops.errors keep their summary/v1 meaning, the
// journey counts.
func TestOpAndJourneyCounters(t *testing.T) {
	var failed atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/b" && failed.CompareAndSwap(false, true) {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	scenario := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte(strings.ReplaceAll(twoStepScenario, "SERVER", srv.URL)), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{scenario}, compiler.Options{})
	if err != nil {
		t.Fatalf("compile: %v %v", err, diags)
	}
	out := filepath.Join(dir, "evidence")
	if _, err := run.Execute(context.Background(), run.Config{
		Plan: plan, MaxArrivals: 3, Executors: 1, OutDir: out, BaseDir: dir,
		Gates: map[string]verdict.Gate{}, NoProgress: true,
	}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(out, "counters.pb"))
	if err != nil {
		t.Fatal(err)
	}
	var counters evidencev1.Counters
	if err := proto.Unmarshal(raw, &counters); err != nil {
		t.Fatal(err)
	}
	c := counters.GetValues()
	want := map[string]uint64{
		"ops.total": 6, "ops.ok": 5, "ops.failed": 1,
		"started": 3, "completed": 2, "journey.failed": 1,
		"ops.completed": 2, "ops.errors": 1,
	}
	for k, v := range want {
		if c[k] != v {
			t.Errorf("%s = %d, want %d", k, c[k], v)
		}
	}
}
