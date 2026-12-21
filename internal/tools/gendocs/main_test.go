package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunWritesManPagesAndCompletions(t *testing.T) {
	out := filepath.Join(t.TempDir(), "docs")
	if err := run(out); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{
		"man/typhon.1", "man/typhon-run.1", "man/typhon-version.1",
		"completions/typhon.bash", "completions/typhon.zsh", "completions/typhon.fish", "completions/typhon.ps1",
	} {
		b, err := os.ReadFile(filepath.Join(out, f))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), "typhon") {
			t.Errorf("%s does not mention typhon", f)
		}
	}
	// Hidden roles stay out of the manual, as they do out of --help.
	if _, err := os.Stat(filepath.Join(out, "man", "typhon-correlator.1")); !os.IsNotExist(err) {
		t.Errorf("hidden command correlator has a man page (stat err %v)", err)
	}
}
