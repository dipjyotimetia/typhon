package compiler

import (
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
)

// TestRecordV0Golden records the corpus with the v0 compiler. It runs only
// with TYPHON_RECORD_V0GOLDEN=1 and was removed once the compiler moved to
// typhon.plan.v1.
func TestRecordV0Golden(t *testing.T) {
	if os.Getenv("TYPHON_RECORD_V0GOLDEN") != "1" {
		t.Skip("set TYPHON_RECORD_V0GOLDEN=1 to record")
	}
	for _, c := range goldenCorpus() {
		paths := goldenPaths(t, c, true)
		plan, diags, err := Compile(paths, Options{})
		if err != nil {
			t.Fatalf("%s: %v %v", c.name, err, diags)
		}
		b, err := protojson.MarshalOptions{Multiline: true, Indent: "  "}.Marshal(plan)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join("testdata", "v0golden", c.name+".json"), append(b, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}
