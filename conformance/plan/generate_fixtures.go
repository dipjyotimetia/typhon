//go:build ignore

// Fixture generator: go run ./conformance/plan/generate_fixtures.go
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/dipjyotimetia/typhon/contracts"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func main() {
	dir := filepath.Join("conformance", "plan", "fixtures")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		panic(err)
	}
	manifest := make([]manifestEntry, 0, len(fixtures))
	marshalOpts := protojson.MarshalOptions{EmitUnpopulated: false, UseProtoNames: false}
	for i, f := range fixtures {
		name := fmt.Sprintf("%03d_%s", i+1, f.slug)
		digest, err := canonical.DigestHex(f.plan)
		if err != nil {
			panic(err)
		}
		raw, err := marshalOpts.Marshal(f.plan)
		if err != nil {
			panic(err)
		}
		path := filepath.Join(dir, name+".json")
		if err := os.WriteFile(path, append(raw, '\n'), 0o644); err != nil {
			panic(err)
		}
		manifest = append(manifest, manifestEntry{File: name + ".json", Digest: digest})
	}
	mb, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), append(mb, '\n'), 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("wrote %d fixtures to %s\n", len(fixtures), dir)
}

type manifestEntry struct {
	File   string `json:"file"`
	Digest string `json:"digest"`
}

type fixture struct {
	slug string
	plan *planv1.Plan
}

func basePlan(name string, seed uint64) *planv1.Plan {
	return &planv1.Plan{
		Header: &planv1.Header{
			ContractVersion: contracts.Version,
			Name:            name,
			Seed:            seed,
		},
	}
}

var fixtures = func() []fixture {
	var out []fixture
	add := func(slug string, p *planv1.Plan) {
		out = append(out, fixture{slug: slug, plan: p})
	}

	add("minimal", basePlan("minimal", 1))

	for i := 0; i < 5; i++ {
		p := basePlan(fmt.Sprintf("http_smoke_%d", i), uint64(i+10))
		p.Capabilities = []*planv1.Capability{{
			Adapter:            "http",
			MinContractVersion: "0.1.0",
			OperationKinds:     []string{"GET", "POST"},
			ImageDigest:        "sha256:deadbeef",
		}}
		p.Scenarios = []*planv1.Scenario{{
			EntryStepIndex: 0,
			WorkloadModel:  "constant:10/s",
			OverloadPolicy: []planv1.OverloadPolicy{
				planv1.OverloadPolicy_OVERLOAD_POLICY_DROP,
				planv1.OverloadPolicy_OVERLOAD_POLICY_QUEUE,
				planv1.OverloadPolicy_OVERLOAD_POLICY_ABORT,
			}[i%3],
			VariableSlotCount: uint32(i + 1),
			InFlightCeiling:   uint32(64 << i),
			Phases:            []string{"warmup", "steady"},
		}}
		p.Steps = []*planv1.Step{
			{Opcode: planv1.Opcode_OPCODE_OP, CapabilityIndex: 0, Kind: "GET", TimeoutNano: int64(3e9)},
			{Opcode: planv1.Opcode_OPCODE_END},
		}
		add(fmt.Sprintf("http_%d", i), p)
	}

	for i := 0; i < 8; i++ {
		p := basePlan(fmt.Sprintf("grpc_stream_%d", i), uint64(100+i))
		p.Steps = []*planv1.Step{
			{Opcode: planv1.Opcode_OPCODE_STREAM_OPEN, CapabilityIndex: 1, Kind: "Subscribe"},
			{Opcode: planv1.Opcode_OPCODE_STREAM_RECV, HandleSlot: uint32(i)},
			{Opcode: planv1.Opcode_OPCODE_STREAM_CLOSE, HandleSlot: uint32(i)},
			{Opcode: planv1.Opcode_OPCODE_END},
		}
		p.Expressions = []*planv1.Expression{{
			Cel:        fmt.Sprintf(`"key-" + string(shard) + "-" + string(%d)`, i),
			ResultType: "string",
		}}
		add(fmt.Sprintf("stream_%d", i), p)
	}

	for i := 0; i < 6; i++ {
		p := basePlan(fmt.Sprintf("control_flow_%d", i), uint64(200+i))
		p.Steps = []*planv1.Step{
			{Opcode: planv1.Opcode_OPCODE_SET, HandleSlot: 1},
			{Opcode: planv1.Opcode_OPCODE_JUMP_IF, TargetStepIndex: 4},
			{Opcode: planv1.Opcode_OPCODE_OP, Kind: "POST"},
			{Opcode: planv1.Opcode_OPCODE_JUMP, TargetStepIndex: 5},
			{Opcode: planv1.Opcode_OPCODE_PAUSE, TimeoutNano: int64(i) * 1e6},
			{Opcode: planv1.Opcode_OPCODE_LOOP, BodyStartIndex: 1, BodyEndIndex: 4, LoopBound: uint32(i + 1)},
			{Opcode: planv1.Opcode_OPCODE_FORK, BodyStartIndex: 1, BodyEndIndex: 2},
			{Opcode: planv1.Opcode_OPCODE_JOIN, FailOnBranchFailure: true},
			{Opcode: planv1.Opcode_OPCODE_ASSERT},
			{Opcode: planv1.Opcode_OPCODE_TXN_BEGIN},
			{Opcode: planv1.Opcode_OPCODE_TXN_END},
			{Opcode: planv1.Opcode_OPCODE_END},
		}
		p.Expressions = []*planv1.Expression{{Cel: "arrival_index > 0", ResultType: "bool"}}
		add(fmt.Sprintf("control_%d", i), p)
	}

	for i := 0; i < 6; i++ {
		p := basePlan(fmt.Sprintf("rich_%d", i), uint64(300+i))
		setHardEnd(p, i)
		p.Templates = []*planv1.Template{{Segments: []*planv1.TemplateSegment{
			{Part: &planv1.TemplateSegment_Literal{Literal: []byte("hello")}},
			{Part: &planv1.TemplateSegment_Slot{Slot: uint32(i)}},
		}}}
		p.Captures = []*planv1.Capture{{Source: planv1.CaptureSource_CAPTURE_SOURCE_JSON_POINTER, Rule: "/id", TargetSlot: 1}}
		p.Metrics = []*planv1.MetricDef{{Scenario: "s1", Step: "op", Measure: planv1.Measure_MEASURE_ARRIVAL_LATENCY}}
		p.DataSources = []*planv1.DataSource{{Location: "file:///data.csv", Format: planv1.DataFormat_DATA_FORMAT_CSV, SelectionMode: planv1.SelectionMode_SELECTION_MODE_CYCLE}}
		p.Thresholds = []*planv1.Threshold{{
			MetricIndex: 1,
			Statistic:   planv1.Statistic_STATISTIC_P99,
			Comparison:  planv1.Comparison_COMPARISON_LTE,
			Limit:       float64(100 + i),
			Window:      "steady",
		}}
		p.SourceMap = []*planv1.SourceMapEntry{{StepIndex: 0, File: "journey.yaml", Line: uint32(10 + i), Column: 2}}
		add(fmt.Sprintf("rich_%d", i), p)
	}

	// Pad to at least 30 with opcode permutations.
	for len(out) < 30 {
		n := len(out)
		p := basePlan(fmt.Sprintf("pad_%d", n), uint64(900+n))
		p.Steps = []*planv1.Step{
			{Opcode: planv1.Opcode_OPCODE_AWAIT_REG, KeyExpressionIndex: proto.Uint32(uint32(n) - 1)},
			{Opcode: planv1.Opcode_OPCODE_BIND, HandleSlot: uint32(n % 5)},
			{Opcode: planv1.Opcode_OPCODE_AWAIT},
			{Opcode: planv1.Opcode_OPCODE_STREAM_SEND, HandleSlot: 1},
			{Opcode: planv1.Opcode_OPCODE_END},
		}
		add(fmt.Sprintf("pad_%d", n), p)
	}

	return out
}()

func setHardEnd(p *planv1.Plan, i int) {
	if p.Header == nil {
		p.Header = &planv1.Header{}
	}
	p.Header.HardEndUnixNano = int64(1_700_000_000_000_000_000 + int64(i)*int64(1e9))
}
