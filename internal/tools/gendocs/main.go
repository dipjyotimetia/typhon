// Command gendocs writes the typhon man pages and shell completion scripts
// that the release archives and Linux packages ship. It is run by the
// release build (see .goreleaser.yaml) and is not itself released:
//
//	go run ./internal/tools/gendocs -out dist-docs
//
// writes dist-docs/man/*.1 and dist-docs/completions/typhon.{bash,zsh,fish,ps1}.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/dipjyotimetia/typhon/internal/cli"
	"github.com/spf13/cobra/doc"
)

func main() {
	out := flag.String("out", "dist-docs", "directory to write man/ and completions/ into")
	flag.Parse()
	if err := run(*out); err != nil {
		fmt.Fprintln(os.Stderr, "gendocs:", err)
		os.Exit(1)
	}
}

func run(out string) error {
	manDir := filepath.Join(out, "man")
	compDir := filepath.Join(out, "completions")
	// Start clean, so a command that was removed leaves no stale page.
	if err := os.RemoveAll(out); err != nil {
		return err
	}
	for _, d := range []string{manDir, compDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return err
		}
	}

	root := cli.NewRootCommand()
	root.DisableAutoGenTag = true // keep the pages byte-identical between builds of one commit
	header := &doc.GenManHeader{Title: "TYPHON", Section: "1", Source: "Typhon", Manual: "Typhon Manual"}
	if err := doc.GenManTree(root, header, manDir); err != nil {
		return fmt.Errorf("man pages: %w", err)
	}

	return errors.Join(
		writeCompletion(filepath.Join(compDir, "typhon.bash"), func(f *os.File) error { return root.GenBashCompletionV2(f, true) }),
		writeCompletion(filepath.Join(compDir, "typhon.zsh"), func(f *os.File) error { return root.GenZshCompletion(f) }),
		writeCompletion(filepath.Join(compDir, "typhon.fish"), func(f *os.File) error { return root.GenFishCompletion(f, true) }),
		writeCompletion(filepath.Join(compDir, "typhon.ps1"), func(f *os.File) error { return root.GenPowerShellCompletionWithDesc(f) }),
	)
}

func writeCompletion(path string, gen func(*os.File) error) (err error) {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if err := gen(f); err != nil {
		return fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	return nil
}
