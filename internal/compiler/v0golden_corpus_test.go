package compiler

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/dipjyotimetia/typhon/internal/importer"
)

// The v0 golden corpus (temporary, deleted with contracts/plan/v0): every
// scenario below was compiled by the v0 compiler before the plan contract
// moved to typhon.plan.v1, and its protojson is in testdata/v0golden.
// v0golden_test.go checks that the v1 compiler emits exactly the v1 image
// of each recorded plan.

// goldenCase is one corpus entry: the plan compiled from paths (relative
// to this package), or from the YAML an importer makes of source.
type goldenCase struct {
	name  string
	paths []string
	// importer, when set, converts source to YAML; the YAML is recorded as
	// testdata/v0golden/<name>.yaml and compiled from there.
	importer func(text string) (string, error)
	source   string
}

func goldenCorpus() []goldenCase {
	ex := func(name string) goldenCase {
		return goldenCase{name: "examples-" + name, paths: []string{filepath.Join("..", "..", "examples", "scenarios", name+".yaml")}}
	}
	return []goldenCase{
		ex("csv-data"), ex("grpc"), ex("kafka"), ex("ramp-stages"), ex("rest-journey"),
		ex("soak-users"), ex("spike"), ex("upload"), ex("websocket"),
		{name: "demo-shop", paths: []string{filepath.Join("..", "..", "deploy", "demo", "plans", "shop.yaml")}},
		{name: "valid-browse", paths: []string{filepath.Join("testdata", "valid", "browse.yaml")}},
		{name: "valid-control", paths: []string{filepath.Join("testdata", "valid", "control.yaml")}},
		{name: "valid-include", paths: []string{filepath.Join("testdata", "valid", "include", "main.yaml")}},
		{name: "valid-overlay", paths: []string{
			filepath.Join("testdata", "valid", "overlay", "base.yaml"),
			filepath.Join("testdata", "valid", "overlay", "over.yaml"),
		}},
		{name: "extra-features", paths: []string{filepath.Join("testdata", "v0golden", "extra", "features.yaml")}},
		{name: "import-har", source: filepath.Join("..", "importer", "testdata", "capture.har"),
			importer: func(text string) (string, error) {
				return importer.HAR(text, importer.HAROptions{KeepPauses: true})
			}},
		{name: "import-jmx", source: filepath.Join("..", "importer", "testdata", "plan.jmx"), importer: importer.JMeter},
	}
}

// goldenPaths returns the files to compile for c. For an importer case it
// runs the importer and checks its YAML against the recorded one (record
// writes it instead), so a change in the importer shows here too.
func goldenPaths(t *testing.T, c goldenCase, record bool) []string {
	t.Helper()
	if c.importer == nil {
		return c.paths
	}
	src, err := os.ReadFile(c.source)
	if err != nil {
		t.Fatal(err)
	}
	yaml, err := c.importer(string(src))
	if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join("testdata", "v0golden", c.name+".yaml")
	if record {
		if err := os.WriteFile(out, []byte(yaml), 0o644); err != nil {
			t.Fatal(err)
		}
	} else {
		want, err := os.ReadFile(out)
		if err != nil {
			t.Fatal(err)
		}
		if string(want) != yaml {
			t.Fatalf("%s: importer output differs from the recorded %s", c.name, out)
		}
	}
	return []string{out}
}
