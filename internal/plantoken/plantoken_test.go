package plantoken

import (
	"strconv"
	"testing"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
)

// codec is one enum's Token and Parse functions over int32, with the
// generated name table that lists every value the schema declares.
type codec struct {
	name  string
	names map[int32]string
	token func(int32) string
	parse func(string) (int32, bool)
}

func wrap[E enum](name string, names map[int32]string, tok func(E) string, parse func(string) (E, bool)) codec {
	return codec{
		name:  name,
		names: names,
		token: func(v int32) string { return tok(E(v)) },
		parse: func(s string) (int32, bool) {
			v, ok := parse(s)
			return int32(v), ok
		},
	}
}

func codecs() []codec {
	return []codec{
		wrap("OverloadPolicy", planv1.OverloadPolicy_name, OverloadPolicyToken, ParseOverloadPolicy),
		wrap("plan.CaptureSource", planv1.CaptureSource_name, CaptureSourceToken, ParseCaptureSource),
		wrap("Measure", planv1.Measure_name, MeasureToken, ParseMeasure),
		wrap("Statistic", planv1.Statistic_name, StatisticToken, ParseStatistic),
		wrap("Comparison", planv1.Comparison_name, ComparisonToken, ParseComparison),
		wrap("DataFormat", planv1.DataFormat_name, DataFormatToken, ParseDataFormat),
		wrap("SelectionMode", planv1.SelectionMode_name, SelectionModeToken, ParseSelectionMode),
		wrap("PartitionRule", planv1.PartitionRule_name, PartitionRuleToken, ParsePartitionRule),
		wrap("HookPhase", planv1.HookPhase_name, HookPhaseToken, ParseHookPhase),
		wrap("OutcomeStatus", adapterv1.OutcomeStatus_name, OutcomeStatusToken, ParseOutcomeStatus),
		wrap("InteractionShape", adapterv1.InteractionShape_name, InteractionShapeToken, ParseInteractionShape),
		wrap("SessionModel", adapterv1.SessionModel_name, SessionModelToken, ParseSessionModel),
		wrap("adapter.CaptureSource", adapterv1.CaptureSource_name, AdapterCaptureSourceToken, ParseAdapterCaptureSource),
		wrap("RunPhase", workerv1.RunPhase_name, RunPhaseToken, ParseRunPhase),
		wrap("LeaseState", workerv1.LeaseState_name, LeaseStateToken, ParseLeaseState),
	}
}

// TestEveryValueHasAUniqueToken walks every value each enum declares, so
// a value added to a .proto without a token fails here.
func TestEveryValueHasAUniqueToken(t *testing.T) {
	for _, c := range codecs() {
		t.Run(c.name, func(t *testing.T) {
			seen := map[string]int32{}
			for v, name := range c.names {
				tok := c.token(v)
				if v == 0 {
					if tok != "" {
						t.Errorf("%s: zero value token = %q, want empty", name, tok)
					}
					continue
				}
				if tok == "" || tok == strconv.Itoa(int(v)) {
					t.Errorf("%s (%d) has no token", name, v)
					continue
				}
				if prev, dup := seen[tok]; dup {
					t.Errorf("%s and %s share token %q", c.names[prev], name, tok)
				}
				seen[tok] = v
				back, ok := c.parse(tok)
				if !ok || back != v {
					t.Errorf("Parse(%q) = %d, %v; want %d (%s)", tok, back, ok, v, name)
				}
			}
			if v, ok := c.parse(""); !ok || v != 0 {
				t.Errorf("Parse(\"\") = %d, %v; want 0, true", v, ok)
			}
			if v, ok := c.parse("no_such_token"); ok {
				t.Errorf("Parse(no_such_token) = %d, true; want false", v)
			}
			if got := c.token(999); got != "999" {
				t.Errorf("Token(999) = %q, want \"999\"", got)
			}
		})
	}
}

// TestTokensArePinned pins every token: they are series keys, counter
// names, run.json values and evidence JSON values, so any change here
// changes what users see.
func TestTokensArePinned(t *testing.T) {
	pinned := map[string]map[int32]string{
		"OverloadPolicy":     {1: "Drop", 2: "Queue", 3: "Abort"},
		"plan.CaptureSource": {1: "json_pointer", 2: "header", 3: "body", 4: "regex"},
		"Measure":            {1: "latency_nano", 2: "service_nano", 3: "ttfb_nano", 4: "checks", 5: "journeys"},
		"Statistic": {1: "count", 2: "errors", 3: "error_rate", 4: "rate", 5: "min", 6: "max", 7: "mean",
			8: "p50", 9: "p75", 10: "p90", 11: "p95", 12: "p99", 13: "p999"},
		"Comparison":    {1: "lte", 2: "lt", 3: "gte", 4: "gt"},
		"DataFormat":    {1: "csv", 2: "jsonl", 3: "generator"},
		"SelectionMode": {1: "cycle", 2: "sequential", 3: "random", 4: "unique"},
		"PartitionRule": {1: "shard", 2: "unique", 3: "none", 4: "shared"},
		"HookPhase":     {1: "setup", 2: "teardown", 3: "session_init"},
		"OutcomeStatus": {1: "ok", 2: "error", 3: "timeout", 4: "cancelled", 5: "rejected",
			6: "generator_fault", 7: "adapter_fault"},
		"InteractionShape":      {1: "Call", 2: "Send", 3: "Subscribe", 4: "Stream"},
		"SessionModel":          {1: "none", 2: "session"},
		"adapter.CaptureSource": {1: "json_pointer", 2: "header", 3: "body", 4: "regex"},
		"RunPhase": {1: "queued", 2: "created", 3: "validated", 4: "running", 5: "paused",
			6: "finalizing", 7: "completed", 8: "aborted", 9: "failed"},
		"LeaseState": {1: "active", 2: "expired", 3: "released"},
	}
	for _, c := range codecs() {
		want, ok := pinned[c.name]
		if !ok {
			t.Errorf("%s: no pinned tokens", c.name)
			continue
		}
		if len(want) != len(c.names)-1 {
			t.Errorf("%s: %d pinned tokens for %d non-zero values", c.name, len(want), len(c.names)-1)
		}
		for v, tok := range want {
			if got := c.token(v); got != tok {
				t.Errorf("%s(%d) token = %q, want %q", c.name, v, got, tok)
			}
		}
	}
}

// TestOutcomeStatusTokens pins the seven error classes by name, since
// they become failure counter names.
func TestOutcomeStatusTokens(t *testing.T) {
	for v, want := range map[adapterv1.OutcomeStatus]string{
		adapterv1.OutcomeStatus_OUTCOME_STATUS_UNSPECIFIED:     "",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_OK:              "ok",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR:           "error",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT:         "timeout",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED:       "cancelled",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED:        "rejected",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_GENERATOR_FAULT: "generator_fault",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_ADAPTER_FAULT:   "adapter_fault",
	} {
		if got := OutcomeStatusToken(v); got != want {
			t.Errorf("OutcomeStatusToken(%s) = %q, want %q", v, got, want)
		}
	}
}

// TestPlanAndAdapterCaptureSourcesAgree checks the two CaptureSource
// enums keep the same numbers and tokens, so the engine can copy a plan
// capture into an adapter capture rule by token.
func TestPlanAndAdapterCaptureSourcesAgree(t *testing.T) {
	if len(planv1.CaptureSource_name) != len(adapterv1.CaptureSource_name) {
		t.Fatalf("plan has %d capture sources, adapter %d", len(planv1.CaptureSource_name), len(adapterv1.CaptureSource_name))
	}
	for v := range planv1.CaptureSource_name {
		p := CaptureSourceToken(planv1.CaptureSource(v))
		a := AdapterCaptureSourceToken(adapterv1.CaptureSource(v))
		if p != a {
			t.Errorf("capture source %d: plan token %q, adapter token %q", v, p, a)
		}
	}
}

func TestNewTableRejectsBadTables(t *testing.T) {
	for name, tokens := range map[string]map[planv1.Comparison]string{
		"zero value":  {planv1.Comparison_COMPARISON_UNSPECIFIED: "x"},
		"empty token": {planv1.Comparison_COMPARISON_LT: ""},
		"duplicate":   {planv1.Comparison_COMPARISON_LT: "x", planv1.Comparison_COMPARISON_GT: "x"},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("newTable did not panic")
				}
			}()
			newTable(tokens)
		})
	}
}
