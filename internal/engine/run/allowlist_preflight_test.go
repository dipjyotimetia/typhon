package run

import (
	"context"
	"slices"
	"strings"
	"testing"
)

// allowStep is a scenario with one op step whose fields are extra (YAML
// indented under the step).
func allowStep(extra string) string {
	return "name: al\nseed: 1\nhardEnd: 1s\nscenarios:\n" +
		"  - name: s\n    workload: constant:1/s\n    slots: 2\n    steps:\n" +
		"      - name: call\n" + extra +
		"        timeout: 1s\n      - end: true\n"
}

// The allowlist preflight read only templates that were a bare URL, so a
// step that also set headers, a body or json (a request template) went
// unchecked: the run started and every request failed as rejected, exit 1,
// instead of the run being refused with exit 3.
func TestUnlistedReadsEveryOpURL(t *testing.T) {
	for _, c := range []struct {
		name  string
		extra string
		want  []string
	}{
		{"bare url", "        op: http\n        kind: get\n        url: http://api.example.test/x\n", []string{"api.example.test"}},
		{"headers", "        op: http\n        kind: get\n        url: http://api.example.test/x\n        headers: {Accept: application/json}\n", []string{"api.example.test"}},
		{"json body", "        op: http\n        kind: post\n        url: https://API.Example.test:8443/orders\n        json: {id: 1}\n", []string{"api.example.test"}},
		{"slot in path", "        op: http\n        kind: get\n        url: http://api.example.test/u/{{slot0}}\n        headers: {Accept: '*/*'}\n", []string{"api.example.test"}},
		{"slot in port", "        op: http\n        kind: get\n        url: http://api.example.test:{{slot0}}/\n", []string{"api.example.test"}},
		{"slot in host", "        op: http\n        kind: get\n        url: http://{{slot0}}.example.test/\n        headers: {Accept: '*/*'}\n", nil},
		{"listed", "        op: http\n        kind: get\n        url: http://ok.test/\n        headers: {Accept: '*/*'}\n", nil},
		{"websocket body", "        op: websocket\n        kind: ws_send\n        url: ws://ws.example.test/socket\n        body: hello\n", []string{"ws.example.test"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			plan := compileYAML(t, allowStep(c.extra))
			got := unlisted(plan, map[string]struct{}{"ok.test": {}})
			if !slices.Equal(got, c.want) {
				t.Fatalf("unlisted = %v, want %v", got, c.want)
			}
		})
	}
}

// The reported case end to end: no prompt (stdin not a terminal), a step
// with headers to a host that is not allowlisted, and the run is refused
// before it starts, with exit 3.
func TestExecuteRefusesUnlistedRequestTemplate(t *testing.T) {
	plan := compileYAML(t, allowStep("        op: http\n        kind: get\n        url: http://api.example.test/x\n        headers: {Accept: application/json}\n"))
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), "targets not allowlisted: api.example.test") {
		t.Fatalf("err = %v, want targets not allowlisted", err)
	}
	if sum.ExitCode != 3 {
		t.Fatalf("exit code %d, want 3", sum.ExitCode)
	}
}
