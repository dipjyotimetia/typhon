package compiler

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dipjyotimetia/typhon/contracts"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// TestV1MatchesV0Golden is the plan migration's differential test
// (temporary, deleted with contracts/plan/v0). For every corpus entry it
// translates the plan the v0 compiler recorded into typhon.plan.v1 with
// translateV0, which is written from the change table of the migration
// and shares no code with the compiler, and requires the v1 compiler's
// plan to equal it, content_digest aside.
func TestV1MatchesV0Golden(t *testing.T) {
	compared := 0
	for _, c := range goldenCorpus() {
		t.Run(c.name, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("testdata", "v0golden", c.name+".json"))
			if err != nil {
				t.Fatal(err)
			}
			old := &planv0.Plan{}
			if err := (protojson.UnmarshalOptions{}).Unmarshal(raw, old); err != nil {
				t.Fatal(err)
			}
			want, err := translateV0(old)
			if err != nil {
				t.Fatalf("translate: %v", err)
			}
			got, diags, err := Compile(goldenPaths(t, c), Options{})
			if err != nil {
				t.Fatalf("compile: %v %v", err, diags)
			}
			if len(got.GetHeader().GetContentDigest()) != 32 {
				t.Fatalf("content digest is %d bytes", len(got.GetHeader().GetContentDigest()))
			}
			got = proto.Clone(got).(*planv1.Plan)
			got.Header.ContentDigest = nil
			if !proto.Equal(got, want) {
				m := protojson.MarshalOptions{Multiline: true}
				t.Fatalf("v1 plan differs from translate(v0)\n--- got\n%s\n--- want\n%s", m.Format(got), m.Format(want))
			}
			compared++
		})
	}
	t.Logf("compared %d plans", compared)
	if compared != len(goldenCorpus()) {
		t.Fatalf("compared %d of %d plans", compared, len(goldenCorpus()))
	}
}

// TestTranslateV0RefusesUnknownTokens checks the translator fails on a
// token with no v1 value instead of guessing.
func TestTranslateV0RefusesUnknownTokens(t *testing.T) {
	bad := []*planv0.Plan{
		{Scenarios: []*planv0.Scenario{{OverloadPolicy: "Spill"}}},
		{Captures: []*planv0.Capture{{RuleType: "jsonpath"}}},
		{Metrics: []*planv0.MetricDef{{Measure: "arrival_latency"}}},
		{Thresholds: []*planv0.Threshold{{Statistic: "p42", Comparison: "lte"}}},
		{Thresholds: []*planv0.Threshold{{Statistic: "p99", Comparison: "=="}}},
		{DataSources: []*planv0.DataSource{{Format: "xml"}}},
		{DataSources: []*planv0.DataSource{{Format: "csv", SelectionMode: "shuffle"}}},
		{DataSources: []*planv0.DataSource{{Format: "csv", PartitionRule: "half"}}},
		{DataSources: []*planv0.DataSource{{Format: "hook", SelectionMode: "setup", Location: "teardown:x"}}},
		{Steps: []*planv0.Step{{JoinPolicy: 2}}},
		{Steps: []*planv0.Step{{SubscriptionId: 1}}},
	}
	for i, p := range bad {
		if _, err := translateV0(p); err == nil {
			t.Errorf("case %d: translated without error", i)
		}
	}
}

// translateV0 maps a v0 plan to its v1 image, field by field, following
// the plan section of the v1 migration: opcodes shift by one, 1-based ids
// become optional 0-based indexes, string tokens become enum values (with
// the <=, <, >=, > and jsonpointer aliases normalised), the hard end splits
// into an offset and an absolute deadline at 1e18, and hook and allow
// entries leave data_sources for hooks and allowed_hosts in order.
func translateV0(p *planv0.Plan) (*planv1.Plan, error) {
	out := &planv1.Plan{}
	if h := p.GetHeader(); h != nil {
		nh := &planv1.Header{Name: h.GetName(), Seed: h.GetSeed()}
		if h.GetContractVersion() != "" {
			nh.ContractVersion = contracts.Version
		}
		if he := h.GetHardEndUnixNano(); he >= 1e18 {
			nh.HardEndUnixNano = he
		} else {
			nh.HardEndOffsetNano = he
		}
		out.Header = nh
	}
	for _, c := range p.GetCapabilities() {
		out.Capabilities = append(out.Capabilities, &planv1.Capability{
			Adapter:            c.GetAdapter(),
			MinContractVersion: c.GetMinContractVersion(),
			OperationKinds:     c.GetOperationKinds(),
			ImageDigest:        c.GetImageDigest(),
			Options:            c.GetOptions(),
		})
	}
	for _, s := range p.GetScenarios() {
		pol, err := pick("overload_policy", s.GetOverloadPolicy(), map[string]planv1.OverloadPolicy{
			"Drop": planv1.OverloadPolicy_OVERLOAD_POLICY_DROP, "Queue": planv1.OverloadPolicy_OVERLOAD_POLICY_QUEUE,
			"Abort": planv1.OverloadPolicy_OVERLOAD_POLICY_ABORT,
		})
		if err != nil {
			return nil, err
		}
		out.Scenarios = append(out.Scenarios, &planv1.Scenario{
			EntryStepIndex:    s.GetEntryStep(),
			WorkloadModel:     s.GetWorkloadModel(),
			OverloadPolicy:    pol,
			VariableSlotCount: s.GetVariableSlotCount(),
			InFlightCeiling:   s.GetInFlightCeiling(),
			Phases:            s.GetPhases(),
		})
	}
	for i, s := range p.GetSteps() {
		if s.GetSubscriptionId() != 0 || s.GetTxnMetricId() != 0 {
			return nil, fmt.Errorf("step %d sets a dropped field", i)
		}
		if s.GetJoinPolicy() > 1 {
			return nil, fmt.Errorf("step %d: join_policy %d", i, s.GetJoinPolicy())
		}
		out.Steps = append(out.Steps, &planv1.Step{
			Opcode:              planv1.Opcode(int32(s.GetOpcode()) + 1),
			CapabilityIndex:     s.GetAdapterId(),
			Kind:                s.GetKind(),
			TemplateIndex:       s.GetTemplateId(),
			CaptureIndexes:      s.GetCaptureIds(),
			TimeoutNano:         s.GetTimeoutNano(),
			MetricIndex:         rebase(s.GetMetricId()),
			KeyExpressionIndex:  rebase(s.GetKeyExprId()),
			HandleSlot:          s.GetHandleSlot(),
			ExpressionIndex:     rebase(s.GetExprId()),
			TargetStepIndex:     s.GetTargetStep(),
			LoopBound:           s.GetLoopBound(),
			BodyStartIndex:      s.GetBodyStart(),
			BodyEndIndex:        s.GetBodyEnd(),
			FailOnBranchFailure: s.GetJoinPolicy() == 1,
			FailureClass:        s.GetFailureClass(),
		})
	}
	for _, tpl := range p.GetTemplates() {
		nt := &planv1.Template{}
		for _, seg := range tpl.GetSegments() {
			ns := &planv1.TemplateSegment{JsonEscape: seg.GetJsonEscape()}
			switch part := seg.GetPart().(type) {
			case *planv0.TemplateSegment_Literal:
				ns.Part = &planv1.TemplateSegment_Literal{Literal: part.Literal}
			case *planv0.TemplateSegment_Slot:
				ns.Part = &planv1.TemplateSegment_Slot{Slot: part.Slot}
			case *planv0.TemplateSegment_Secret:
				ns.Part = &planv1.TemplateSegment_Secret{Secret: part.Secret}
			case nil:
			default:
				return nil, fmt.Errorf("template segment %T", part)
			}
			nt.Segments = append(nt.Segments, ns)
		}
		out.Templates = append(out.Templates, nt)
	}
	for _, e := range p.GetExpressions() {
		out.Expressions = append(out.Expressions, &planv1.Expression{Cel: e.GetCel(), ResultType: e.GetResultType()})
	}
	for _, c := range p.GetCaptures() {
		src, err := pick("rule_type", c.GetRuleType(), map[string]planv1.CaptureSource{
			"json_pointer": planv1.CaptureSource_CAPTURE_SOURCE_JSON_POINTER,
			"jsonpointer":  planv1.CaptureSource_CAPTURE_SOURCE_JSON_POINTER,
			"header":       planv1.CaptureSource_CAPTURE_SOURCE_HEADER,
			"body":         planv1.CaptureSource_CAPTURE_SOURCE_BODY,
			"regex":        planv1.CaptureSource_CAPTURE_SOURCE_REGEX,
		})
		if err != nil {
			return nil, err
		}
		out.Captures = append(out.Captures, &planv1.Capture{Source: src, Rule: c.GetRule(), TargetSlot: c.GetTargetSlot()})
	}
	for _, m := range p.GetMetrics() {
		ms, err := pick("measure", m.GetMeasure(), map[string]planv1.Measure{
			"latency_nano": planv1.Measure_MEASURE_ARRIVAL_LATENCY,
			"service_nano": planv1.Measure_MEASURE_SERVICE_LATENCY,
			"ttfb_nano":    planv1.Measure_MEASURE_TIME_TO_FIRST_BYTE,
			"checks":       planv1.Measure_MEASURE_CHECKS,
			"journeys":     planv1.Measure_MEASURE_JOURNEYS,
		})
		if err != nil {
			return nil, err
		}
		out.Metrics = append(out.Metrics, &planv1.MetricDef{Scenario: m.GetScenario(), Step: m.GetStep(), Measure: ms})
	}
	for _, d := range p.GetDataSources() {
		switch d.GetFormat() {
		case "allow":
			out.AllowedHosts = append(out.AllowedHosts, d.GetLocation())
			continue
		case "hook":
			phase, err := pick("hook phase", d.GetSelectionMode(), map[string]planv1.HookPhase{
				"setup": planv1.HookPhase_HOOK_PHASE_SETUP, "teardown": planv1.HookPhase_HOOK_PHASE_TEARDOWN,
				"session_init": planv1.HookPhase_HOOK_PHASE_SESSION_INIT,
			})
			if err != nil {
				return nil, err
			}
			cmd, ok := strings.CutPrefix(d.GetLocation(), d.GetSelectionMode()+":")
			if !ok || phase == planv1.HookPhase_HOOK_PHASE_UNSPECIFIED {
				return nil, fmt.Errorf("hook %q", d.GetLocation())
			}
			out.Hooks = append(out.Hooks, &planv1.Hook{Phase: phase, Command: cmd})
			continue
		}
		format, err := pick("format", d.GetFormat(), map[string]planv1.DataFormat{
			"csv": planv1.DataFormat_DATA_FORMAT_CSV, "jsonl": planv1.DataFormat_DATA_FORMAT_JSONL,
			"generator": planv1.DataFormat_DATA_FORMAT_GENERATOR,
		})
		if err != nil {
			return nil, err
		}
		sel, err := pick("selection_mode", d.GetSelectionMode(), map[string]planv1.SelectionMode{
			"cycle": planv1.SelectionMode_SELECTION_MODE_CYCLE, "sequential": planv1.SelectionMode_SELECTION_MODE_SEQUENTIAL,
			"random": planv1.SelectionMode_SELECTION_MODE_RANDOM, "unique": planv1.SelectionMode_SELECTION_MODE_UNIQUE,
		})
		if err != nil {
			return nil, err
		}
		part, err := pick("partition_rule", d.GetPartitionRule(), map[string]planv1.PartitionRule{
			"shard": planv1.PartitionRule_PARTITION_RULE_SHARD, "unique": planv1.PartitionRule_PARTITION_RULE_UNIQUE,
			"none": planv1.PartitionRule_PARTITION_RULE_NONE, "shared": planv1.PartitionRule_PARTITION_RULE_SHARED,
		})
		if err != nil {
			return nil, err
		}
		out.DataSources = append(out.DataSources, &planv1.DataSource{
			Location: d.GetLocation(), Format: format, SelectionMode: sel, PartitionRule: part,
		})
	}
	for _, th := range p.GetThresholds() {
		nt := &planv1.Threshold{
			MetricIndex:    th.GetMetricId(),
			Limit:          th.GetLimit(),
			Window:         th.GetWindow(),
			AbortOnFail:    th.GetAbortOnFail(),
			AbortGraceNano: th.GetAbortGraceNano(),
		}
		if strings.HasPrefix(th.GetStatistic(), "slo:") || strings.HasPrefix(th.GetStatistic(), "slo-report:") {
			nt.Slo = th.GetStatistic()
		} else {
			stat, err := pick("statistic", th.GetStatistic(), map[string]planv1.Statistic{
				"count": planv1.Statistic_STATISTIC_COUNT, "errors": planv1.Statistic_STATISTIC_ERRORS,
				"error_rate": planv1.Statistic_STATISTIC_ERROR_RATE, "rate": planv1.Statistic_STATISTIC_RATE,
				"min": planv1.Statistic_STATISTIC_MIN, "max": planv1.Statistic_STATISTIC_MAX,
				"mean": planv1.Statistic_STATISTIC_MEAN, "p50": planv1.Statistic_STATISTIC_P50,
				"p75": planv1.Statistic_STATISTIC_P75, "p90": planv1.Statistic_STATISTIC_P90,
				"p95": planv1.Statistic_STATISTIC_P95, "p99": planv1.Statistic_STATISTIC_P99,
				"p999": planv1.Statistic_STATISTIC_P999,
			})
			if err != nil {
				return nil, err
			}
			nt.Statistic = stat
		}
		cmp, err := pick("comparison", th.GetComparison(), map[string]planv1.Comparison{
			"lte": planv1.Comparison_COMPARISON_LTE, "<=": planv1.Comparison_COMPARISON_LTE,
			"lt": planv1.Comparison_COMPARISON_LT, "<": planv1.Comparison_COMPARISON_LT,
			"gte": planv1.Comparison_COMPARISON_GTE, ">=": planv1.Comparison_COMPARISON_GTE,
			"gt": planv1.Comparison_COMPARISON_GT, ">": planv1.Comparison_COMPARISON_GT,
		})
		if err != nil {
			return nil, err
		}
		nt.Comparison = cmp
		out.Thresholds = append(out.Thresholds, nt)
	}
	for _, e := range p.GetSourceMap() {
		out.SourceMap = append(out.SourceMap, &planv1.SourceMapEntry{
			StepIndex: e.GetStepId(), File: e.GetFile(), Line: e.GetLine(), Column: e.GetColumn(),
		})
	}
	return out, nil
}

// pick maps a v0 token to its v1 value; "" is UNSPECIFIED and any token
// missing from values is an error.
func pick[E ~int32](field, tok string, values map[string]E) (E, error) {
	if tok == "" {
		return 0, nil
	}
	v, ok := values[tok]
	if !ok {
		return 0, fmt.Errorf("%s token %q has no v1 value", field, tok)
	}
	return v, nil
}

// rebase turns a v0 1-based id (0 = none) into a v1 optional 0-based
// index.
func rebase(id uint32) *uint32 {
	if id == 0 {
		return nil
	}
	i := id - 1
	return &i
}
