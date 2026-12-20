package data

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
)

// Column names are read from regular files only, with the CSV header read
// bounded: a device or a file with no newline cannot make the compiler
// read without end.
func TestColumnNamesBounded(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "ok.csv"), []byte("id,name\n1,a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "long.csv"), []byte(strings.Repeat("x", maxHeaderBytes+10)), 0o600); err != nil {
		t.Fatal(err)
	}
	csv := func(loc string) *planv1.DataSource {
		return &planv1.DataSource{Location: loc, Format: planv1.DataFormat_DATA_FORMAT_CSV}
	}
	if got := ColumnNames(csv("ok.csv"), dir); strings.Join(got, ",") != "id,name" {
		t.Fatalf("ok.csv: %v", got)
	}
	if got := ColumnNames(csv("long.csv"), dir); got != nil {
		t.Fatalf("a header past the bound was read: %d names", len(got))
	}
	if _, err := os.Stat("/dev/zero"); err == nil {
		if got := ColumnNames(csv("/dev/zero"), dir); got != nil {
			t.Fatalf("/dev/zero gave names")
		}
		if _, err := Digest(&planv1.Plan{DataSources: []*planv1.DataSource{csv("/dev/zero")}}, dir); err == nil {
			t.Fatal("Digest read a device")
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if got := ColumnNamesIn(csv("ok.csv"), root, "."); len(got) != 2 {
		t.Fatalf("inside root: %v", got)
	}
	outside := filepath.Join(t.TempDir(), "x.csv")
	if err := os.WriteFile(outside, []byte("secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, loc := range []string{outside, "../" + filepath.Base(filepath.Dir(outside)) + "/x.csv", "../../etc/passwd"} {
		if got := ColumnNamesIn(csv(loc), root, "."); got != nil {
			t.Fatalf("%s outside the root gave %v", loc, got)
		}
		if _, err := DigestIn(&planv1.Plan{DataSources: []*planv1.DataSource{csv(loc)}}, root, "."); err == nil {
			t.Fatalf("DigestIn read %s outside the root", loc)
		}
	}
	if sum, err := DigestIn(&planv1.Plan{DataSources: []*planv1.DataSource{csv("ok.csv")}}, root, "."); err != nil || len(sum) == 0 {
		t.Fatalf("DigestIn inside: %v", err)
	}
}
