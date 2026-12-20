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

// Enum fields the engine cannot read are refused at load: UNSPECIFIED
// where the engine has no default, and numbers this build does not know
// anywhere. UNSPECIFIED selection_mode and partition_rule take the
// engine's default, and an SLO threshold carries its statistic in slo.
func TestLoadPlanProtoRefusesUnreadableEnums(t *testing.T) {
	good := func() *planv1.Plan {
		return &planv1.Plan{
			Header:      &planv1.Header{ContractVersion: contracts.Version, Name: "c"},
			Scenarios:   []*planv1.Scenario{{OverloadPolicy: planv1.OverloadPolicy_OVERLOAD_POLICY_DROP}},
			Steps:       []*planv1.Step{{Opcode: planv1.Opcode_OPCODE_OP, Kind: "get"}},
			Captures:    []*planv1.Capture{{Source: planv1.CaptureSource_CAPTURE_SOURCE_BODY}},
			Metrics:     []*planv1.MetricDef{{Scenario: "s", Step: "get", Measure: planv1.Measure_MEASURE_ARRIVAL_LATENCY}},
			DataSources: []*planv1.DataSource{{Location: "rows.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV}},
			Hooks:       []*planv1.Hook{{Phase: planv1.HookPhase_HOOK_PHASE_SETUP, Command: "true"}},
			Thresholds: []*planv1.Threshold{
				{Statistic: planv1.Statistic_STATISTIC_P95, Comparison: planv1.Comparison_COMPARISON_LT, Limit: 1},
				{Slo: "slo:availability", Comparison: planv1.Comparison_COMPARISON_GTE, Limit: 0.99},
			},
		}
	}
	load := func(p *planv1.Plan) error {
		raw, err := proto.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		_, err = LoadPlanProto(raw)
		return err
	}
	if err := load(good()); err != nil {
		t.Fatalf("good plan: %v", err)
	}
	for name, c := range map[string]struct {
		mutate func(*planv1.Plan)
		want   string
	}{
		"unknown opcode":         {func(p *planv1.Plan) { p.Steps[0].Opcode = 99 }, "step 0: opcode 99 is unknown"},
		"no overload policy":     {func(p *planv1.Plan) { p.Scenarios[0].OverloadPolicy = 0 }, "scenario 0 has no overload_policy"},
		"unknown overload":       {func(p *planv1.Plan) { p.Scenarios[0].OverloadPolicy = 42 }, "overload_policy 42 is unknown"},
		"no capture source":      {func(p *planv1.Plan) { p.Captures[0].Source = 0 }, "capture 0 has no source"},
		"no measure":             {func(p *planv1.Plan) { p.Metrics[0].Measure = 0 }, "metric 0 has no measure"},
		"unknown measure":        {func(p *planv1.Plan) { p.Metrics[0].Measure = 77 }, "measure 77 is unknown"},
		"no format":              {func(p *planv1.Plan) { p.DataSources[0].Format = 0 }, "data source 0 has no format"},
		"unknown selection mode": {func(p *planv1.Plan) { p.DataSources[0].SelectionMode = 9 }, "selection_mode 9 is unknown"},
		"unknown partition rule": {func(p *planv1.Plan) { p.DataSources[0].PartitionRule = 9 }, "partition_rule 9 is unknown"},
		"no hook phase":          {func(p *planv1.Plan) { p.Hooks[0].Phase = 0 }, "hook 0 has no phase"},
		"no comparison":          {func(p *planv1.Plan) { p.Thresholds[0].Comparison = 0 }, "threshold 0 has no comparison"},
		"no statistic":           {func(p *planv1.Plan) { p.Thresholds[0].Statistic = 0 }, "threshold 0 has no statistic"},
		"unknown statistic":      {func(p *planv1.Plan) { p.Thresholds[0].Statistic = 99 }, "statistic 99 is unknown"},
		"unknown slo statistic":  {func(p *planv1.Plan) { p.Thresholds[1].Statistic = 99 }, "threshold 1: statistic 99 is unknown"},
	} {
		t.Run(name, func(t *testing.T) {
			p := good()
			c.mutate(p)
			if err := load(p); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("%v, want an error containing %q", err, c.want)
			}
		})
	}
}
