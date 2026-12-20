package cli

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// controllerExit runs `typhon controller` with args and the scenario of a
// fresh `typhon init` and returns its error.
func controllerExit(t *testing.T, args ...string) error {
	t.Helper()
	dir := t.TempDir()
	if code := Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	root := newRoot()
	root.SetOut(&bytes.Buffer{})
	root.SetErr(&bytes.Buffer{})
	full := append([]string{"controller", "--auto", "--listen", "127.0.0.1:0", "--secret", strings.Repeat("s", 32)}, args...)
	root.SetArgs(append(full, filepath.Join(dir, "scenario.yaml")))
	return root.Execute()
}

// A legacy (non-strict) --resume needs --evidence-id, so a restarted
// controller finds the run's journal (ADR-032).
func TestControllerLegacyResumeNeedsEvidenceID(t *testing.T) {
	err := controllerExit(t, "--resume", "--evidence-dir", t.TempDir())
	exit, ok := errors.AsType[*ExitError](err)
	if !ok || exit.ExitCode() != 3 || !strings.Contains(err.Error(), "--evidence-id") {
		t.Fatalf("legacy --resume without --evidence-id: %v", err)
	}
}

// --evidence-id names a legacy run's directory; a strict execution's is
// its execution id.
func TestControllerEvidenceIDRefusedWithExecutionID(t *testing.T) {
	err := controllerExit(t, "--execution-id", "x1", "--evidence-id", "run-1", "--evidence-dir", t.TempDir())
	exit, ok := errors.AsType[*ExitError](err)
	if !ok || exit.ExitCode() != 3 || !strings.Contains(err.Error(), "--evidence-id") {
		t.Fatalf("--evidence-id with --execution-id: %v", err)
	}
}

// With --resume, an evidence directory that has no run journal is never
// taken for the run (exit 3), so evidence is never overwritten.
func TestControllerLegacyResumeRefusesDirectoryWithoutJournal(t *testing.T) {
	ev := t.TempDir()
	if err := os.Mkdir(filepath.Join(ev, "run-1"), 0o755); err != nil {
		t.Fatal(err)
	}
	err := controllerExit(t, "--resume", "--evidence-dir", ev, "--evidence-id", "run-1")
	exit, ok := errors.AsType[*ExitError](err)
	if !ok || exit.ExitCode() != 3 || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("legacy --resume over a directory without a journal: %v", err)
	}
}

// provision --resume without --strict prints a fresh evidence id and
// passes it to the controller with --resume; without an evidence claim it
// is refused, since a new controller pod would find no journal.
func TestProvisionLegacyResume(t *testing.T) {
	dir := t.TempDir()
	if code := Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	run := func(args ...string) (string, string, error) {
		root := newRoot()
		var out, errOut bytes.Buffer
		root.SetOut(&out)
		root.SetErr(&errOut)
		root.SetArgs(append(append([]string{"provision", "--image", "typhon:dev", "--insecure-plaintext"}, args...), scenario))
		err := root.Execute()
		return out.String(), errOut.String(), err
	}
	out, errOut, err := run("--resume", "--evidence-size", "1Gi")
	if err != nil {
		t.Fatalf("provision --resume: %v\n%s", err, errOut)
	}
	_, id, ok := strings.Cut(errOut, "evidence id: ")
	id, _, _ = strings.Cut(id, "\n")
	if !ok || id == "" || !strings.Contains(out, "- --evidence-id\n") || !strings.Contains(out, id) || !strings.Contains(out, "- --spare\n") {
		t.Fatalf("evidence id %q not rendered:\n%s", id, out)
	}
	if _, _, err := run("--resume"); err == nil {
		t.Fatal("provision --resume without an evidence claim rendered")
	}
}
