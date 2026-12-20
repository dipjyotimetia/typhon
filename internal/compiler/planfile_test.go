package compiler

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dipjyotimetia/typhon/contracts"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func writePlanFixture(t *testing.T) (dir string, yamlPath string) {
	t.Helper()
	dir = t.TempDir()
	yamlPath = filepath.Join(dir, "s.yaml")
	doc := "name: c\nhardEnd: 1s\nscenarios:\n  - name: s\n    workload: constant:1/s\n    steps:\n      - name: get\n        op: http\n        kind: get\n        url: http://h/\n      - end: true\n"
	if err := os.WriteFile(yamlPath, []byte(doc), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir, yamlPath
}

// A compiled plan.pb loads as the same plan, whatever its extension.
func TestLoadCompiledPlan(t *testing.T) {
	dir, src := writePlanFixture(t)
	want, _, err := Compile([]string{src}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := proto.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"plan.pb", "plan.bin"} {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		got, diags, err := Load([]string{p}, Options{})
		if err != nil || len(diags) > 0 {
			t.Fatalf("%s: %v %v", name, err, diags)
		}
		a, _ := canonical.DigestHex(want)
		b, _ := canonical.DigestHex(got)
		if a != b || !proto.Equal(got, want) {
			t.Fatalf("%s: loaded plan differs", name)
		}
	}
	// YAML still compiles through Load.
	if _, _, err := Load([]string{src}, Options{}); err != nil {
		t.Fatal(err)
	}
}

func TestLoadCompiledPlanRejectsTampering(t *testing.T) {
	dir, src := writePlanFixture(t)
	plan, _, err := Compile([]string{src}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	plan.Header.Seed = 99 // content changed after the digest was stamped
	raw, _ := proto.Marshal(plan)
	p := filepath.Join(dir, "plan.pb")
	_ = os.WriteFile(p, raw, 0o644)
	if _, _, err := Load([]string{p}, Options{}); err == nil || !strings.Contains(err.Error(), "digest") {
		t.Fatalf("tampered plan: %v", err)
	}
	plan.Header.Seed = 0
	raw, _ = proto.Marshal(plan)
	raw = protowire.AppendTag(raw, 99, protowire.VarintType)
	raw = protowire.AppendVarint(raw, 1)
	_ = os.WriteFile(p, raw, 0o644)
	if _, _, err := Load([]string{p}, Options{}); err == nil || !strings.Contains(err.Error(), "does not know") {
		t.Fatalf("unknown field: %v", err)
	}
	if _, _, err := Load([]string{p, src}, Options{}); err == nil {
		t.Fatal("a compiled plan merged with YAML must be refused")
	}
}

// A plan file of another contract, or of none, is refused before it is
// parsed as this one, with a message that says to recompile.
func TestLoadPlanProtoRefusesOtherContracts(t *testing.T) {
	for _, v := range []string{"0.1.0", "", "2.0.0"} {
		raw, err := proto.Marshal(&planv1.Plan{
			Header:    &planv1.Header{ContractVersion: v, Name: "c"},
			Scenarios: []*planv1.Scenario{{}},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = LoadPlanProto(raw)
		if err == nil || !strings.Contains(err.Error(), "(want 1.x); recompile the scenario") {
			t.Fatalf("contract %q: %v", v, err)
		}
	}
	// A v0 plan's body need not parse as v1: field 11 (v0 source_map) is a
	// message where v1 has a string. The header alone decides.
	raw, _ := proto.Marshal(&planv1.Plan{Header: &planv1.Header{ContractVersion: "0.1.0", Name: "c"}})
	raw = protowire.AppendTag(raw, 11, protowire.BytesType)
	raw = protowire.AppendBytes(raw, []byte{0x18, 0xff, 0x01})
	if _, err := LoadPlanProto(raw); err == nil || !strings.Contains(err.Error(), "plan contract 0.1.0 is not supported") {
		t.Fatalf("v0 body: %v", err)
	}
}

// A step without an opcode is refused at load.
func TestLoadPlanProtoRefusesUnspecifiedOpcode(t *testing.T) {
	raw, err := proto.Marshal(&planv1.Plan{
		Header:    &planv1.Header{ContractVersion: contracts.Version, Name: "c"},
		Scenarios: []*planv1.Scenario{{}},
		Steps:     []*planv1.Step{{Kind: "get"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LoadPlanProto(raw); err == nil || !strings.Contains(err.Error(), "no opcode") {
		t.Fatalf("unspecified opcode: %v", err)
	}
}
