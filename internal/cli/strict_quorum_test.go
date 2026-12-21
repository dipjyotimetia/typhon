package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A strict quorum through the CLI (ADR-031): three slots, --min-workers 2,
// two workers come. The controller seals the fleet when the register
// timeout passes, the two prepare for half of the plan each, the run
// starts, and collect verifies the committed result with the sealed slot
// count.
func TestStrictQuorumCollect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	dir := t.TempDir()
	scenario := filepath.Join(dir, "fleet.yaml")
	src := "name: fleet\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:10/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 2s\n      - end: true\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	evidence := filepath.Join(dir, "evidence")
	const id = "xquorumcli"
	t.Setenv("TYPHON_SECRET", "fleet-secret-0123456789abcdef0123456789")
	t.Setenv("TYPHON_EXECUTION_ID", id)
	var ctrlErr bytes.Buffer
	ctrl := make(chan int, 1)
	go func() {
		ctrl <- execute(context.Background(), []string{"controller", "--auto", "--listen", addr, "--workers", "3", "--min-workers", "2",
			"--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off", "--gate", "p99_wake_delay=off", "--gate", "missed_arrival_rate=off",
			"--evidence-dir", evidence, "--register-timeout", "3s", "--prepare-timeout", "30s", "--finish-grace", "30s", scenario}, &bytes.Buffer{}, &ctrlErr)
	}()
	workers := make(chan int, 2)
	for _, sub := range []string{"w1", "w2"} {
		go func(sub string) {
			workers <- Execute([]string{"worker", "--controller", addr, "--subject", sub, scenario})
		}(sub)
	}
	for range 2 {
		select {
		case code := <-workers:
			if code != 0 {
				t.Fatalf("worker exit %d", code)
			}
		case <-time.After(60 * time.Second):
			t.Fatal("worker timed out")
		}
	}
	var code int
	select {
	case code = <-ctrl:
	case <-time.After(60 * time.Second):
		t.Fatal("controller timed out")
	}
	if code != 0 && code != 2 {
		t.Fatalf("controller exit %d: %s", code, ctrlErr.String())
	}
	if !strings.Contains(ctrlErr.String(), "sealed the fleet with 2 of 3 workers") {
		t.Fatalf("controller did not report the seal: %s", ctrlErr.String())
	}
	execDir := filepath.Join(evidence, id)
	var out bytes.Buffer
	got := execute(context.Background(), []string{"collect", execDir, "--json"}, &out, &bytes.Buffer{})
	var res struct {
		ExitCode  int  `json:"exit_code"`
		Committed bool `json:"committed"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out.String())), &res); err != nil || got != code || !res.Committed {
		t.Fatalf("collect exit %d %+v %v; controller exit %d", got, res, err, code)
	}
	var man struct {
		Slots        int `json:"slots"`
		PlannedSlots int `json:"planned_slots"`
	}
	raw, err := os.ReadFile(filepath.Join(execDir, "final.json"))
	if err != nil || json.Unmarshal(raw, &man) != nil || man.Slots != 2 || man.PlannedSlots != 3 {
		t.Fatalf("final.json %s %v", raw, err)
	}
	if _, err := os.Stat(filepath.Join(execDir, "fleet-seal.json")); err != nil {
		t.Fatal(err)
	}
}

// Under the quorum nothing is sealed and nothing starts: exit 3, and
// collect calls it a setup failure.
func TestStrictQuorumUnderMinimum(t *testing.T) {
	dir := t.TempDir()
	scenario := filepath.Join(dir, "fleet.yaml")
	src := "name: fleet\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:1/s\n    overload: Drop\n    slots: 1\n    inFlight: 1\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: http://127.0.0.1:1/\n        timeout: 1s\n      - end: true\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	evidence := filepath.Join(dir, "evidence")
	t.Setenv("TYPHON_SECRET", "fleet-secret-0123456789abcdef0123456789")
	var errOut bytes.Buffer
	code := execute(context.Background(), []string{"controller", "--auto", "--listen", "127.0.0.1:0", "--workers", "3", "--min-workers", "2",
		"--execution-id", "xquorumnone", "--evidence-dir", evidence, "--register-timeout", "500ms", scenario}, &bytes.Buffer{}, &errOut)
	if code != 3 || !strings.Contains(errOut.String(), "under --min-workers 2") {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	if _, err := os.Stat(filepath.Join(evidence, "xquorumnone", "fleet-seal.json")); !os.IsNotExist(err) {
		t.Fatalf("a fleet under the quorum was sealed: %v", err)
	}
	if got := execute(context.Background(), []string{"collect", filepath.Join(evidence, "xquorumnone")}, &bytes.Buffer{}, &bytes.Buffer{}); got != 3 {
		t.Fatalf("collect exit %d, want 3", got)
	}
}

// provision --strict with a quorum, spares and a lost-share tolerance:
// the controller gets the flags, every worker pod runs with --spare, and
// the worker Job outlives a failed pod.
func TestProvisionStrictQuorum(t *testing.T) {
	dir := t.TempDir()
	scenario := filepath.Join(dir, "s.yaml")
	src := "name: demo\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:1/s\n    overload: Drop\n    slots: 1\n    inFlight: 1\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: http://127.0.0.1:1/\n        timeout: 1s\n      - end: true\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	pinned := "ghcr.io/example/typhon@sha256:" + strings.Repeat("ab", 32)
	var out, errOut bytes.Buffer
	code := execute(context.Background(), []string{"provision", "--strict", "--image", pinned, "--evidence-size", "1Gi",
		"--insecure-plaintext", "--workers", "4", "--min-workers", "3", "--spare-workers", "1",
		"--max-lost-share", "0.05", "--prepare-timeout", "2m", scenario}, &out, &errOut)
	if code != 0 {
		t.Fatalf("provision exit %d: %s", code, errOut.String())
	}
	yaml := out.String()
	for _, want := range []string{"--min-workers", "--max-lost-share", "0.05", "--prepare-timeout", "2m0s", "--spare", "DisruptionTarget", "backoffLimit: 4"} {
		if !strings.Contains(yaml, want) {
			t.Errorf("manifest has no %q", want)
		}
	}
	// Without any tolerance a strict worker Job keeps backoff 0.
	out.Reset()
	if code := execute(context.Background(), []string{"provision", "--strict", "--image", pinned, "--evidence-size", "1Gi",
		"--insecure-plaintext", "--workers", "2", scenario}, &out, &errOut); code != 0 {
		t.Fatalf("provision exit %d", code)
	}
	if strings.Contains(out.String(), "- --spare") || strings.Contains(out.String(), "\"--spare\"") {
		t.Fatal("a strict render without tolerance runs spares")
	}
}
