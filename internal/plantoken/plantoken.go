// Package plantoken maps the enums of the v1 contracts to the lowercase
// (or, for OverloadPolicy and InteractionShape, capitalised) string tokens
// that Typhon used before the enums existed, and back.
//
// The engine, series keys, counters, CLI output and evidence JSON keep
// using the tokens, so the enum change stays at the schema boundary. Never
// build a token from an enum's String(): that is the protobuf name, such as
// OUTCOME_STATUS_ERROR, not the token.
//
// Every enum's UNSPECIFIED value maps to "" and "" back to UNSPECIFIED. A
// Parse function reports false for a token with no value; a Token function
// returns the decimal number for a value it does not know. Plan loaders
// refuse such values first (CheckPlan), so the decimal form never reaches
// a series key; it only shows in messages about a peer's unknown value.
package plantoken

import (
	"strconv"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
)

// enum is a protobuf enum's Go type.
type enum interface{ ~int32 }

// table is a two-way map between one enum's values and their tokens.
type table[E enum] struct {
	tokens map[E]string
	values map[string]E
}

func newTable[E enum](tokens map[E]string) table[E] {
	t := table[E]{tokens: tokens, values: make(map[string]E, len(tokens)+1)}
	for v, tok := range tokens {
		if tok == "" || v == 0 {
			panic("plantoken: token table holds the zero value or an empty token")
		}
		if _, dup := t.values[tok]; dup {
			panic("plantoken: duplicate token " + tok)
		}
		t.values[tok] = v
	}
	t.values[""] = 0
	return t
}

func (t table[E]) token(v E) string {
	if v == 0 {
		return ""
	}
	if tok, ok := t.tokens[v]; ok {
		return tok
	}
	return strconv.Itoa(int(v))
}

func (t table[E]) parse(tok string) (E, bool) {
	v, ok := t.values[tok]
	return v, ok
}

var (
	overloadPolicies = newTable(map[planv1.OverloadPolicy]string{
		planv1.OverloadPolicy_OVERLOAD_POLICY_DROP:  "Drop",
		planv1.OverloadPolicy_OVERLOAD_POLICY_QUEUE: "Queue",
		planv1.OverloadPolicy_OVERLOAD_POLICY_ABORT: "Abort",
	})
	captureSources = newTable(map[planv1.CaptureSource]string{
		planv1.CaptureSource_CAPTURE_SOURCE_JSON_POINTER: "json_pointer",
		planv1.CaptureSource_CAPTURE_SOURCE_HEADER:       "header",
		planv1.CaptureSource_CAPTURE_SOURCE_BODY:         "body",
		planv1.CaptureSource_CAPTURE_SOURCE_REGEX:        "regex",
	})
	measures = newTable(map[planv1.Measure]string{
		planv1.Measure_MEASURE_ARRIVAL_LATENCY:    "latency_nano",
		planv1.Measure_MEASURE_SERVICE_LATENCY:    "service_nano",
		planv1.Measure_MEASURE_TIME_TO_FIRST_BYTE: "ttfb_nano",
		planv1.Measure_MEASURE_CHECKS:             "checks",
		planv1.Measure_MEASURE_JOURNEYS:           "journeys",
	})
	statistics = newTable(map[planv1.Statistic]string{
		planv1.Statistic_STATISTIC_COUNT:      "count",
		planv1.Statistic_STATISTIC_ERRORS:     "errors",
		planv1.Statistic_STATISTIC_ERROR_RATE: "error_rate",
		planv1.Statistic_STATISTIC_RATE:       "rate",
		planv1.Statistic_STATISTIC_MIN:        "min",
		planv1.Statistic_STATISTIC_MAX:        "max",
		planv1.Statistic_STATISTIC_MEAN:       "mean",
		planv1.Statistic_STATISTIC_P50:        "p50",
		planv1.Statistic_STATISTIC_P75:        "p75",
		planv1.Statistic_STATISTIC_P90:        "p90",
		planv1.Statistic_STATISTIC_P95:        "p95",
		planv1.Statistic_STATISTIC_P99:        "p99",
		planv1.Statistic_STATISTIC_P999:       "p999",
	})
	comparisons = newTable(map[planv1.Comparison]string{
		planv1.Comparison_COMPARISON_LTE: "lte",
		planv1.Comparison_COMPARISON_LT:  "lt",
		planv1.Comparison_COMPARISON_GTE: "gte",
		planv1.Comparison_COMPARISON_GT:  "gt",
	})
	dataFormats = newTable(map[planv1.DataFormat]string{
		planv1.DataFormat_DATA_FORMAT_CSV:       "csv",
		planv1.DataFormat_DATA_FORMAT_JSONL:     "jsonl",
		planv1.DataFormat_DATA_FORMAT_GENERATOR: "generator",
	})
	selectionModes = newTable(map[planv1.SelectionMode]string{
		planv1.SelectionMode_SELECTION_MODE_CYCLE:      "cycle",
		planv1.SelectionMode_SELECTION_MODE_SEQUENTIAL: "sequential",
		planv1.SelectionMode_SELECTION_MODE_RANDOM:     "random",
		planv1.SelectionMode_SELECTION_MODE_UNIQUE:     "unique",
	})
	partitionRules = newTable(map[planv1.PartitionRule]string{
		planv1.PartitionRule_PARTITION_RULE_SHARD:  "shard",
		planv1.PartitionRule_PARTITION_RULE_UNIQUE: "unique",
		planv1.PartitionRule_PARTITION_RULE_NONE:   "none",
		planv1.PartitionRule_PARTITION_RULE_SHARED: "shared",
	})
	hookPhases = newTable(map[planv1.HookPhase]string{
		planv1.HookPhase_HOOK_PHASE_SETUP:        "setup",
		planv1.HookPhase_HOOK_PHASE_TEARDOWN:     "teardown",
		planv1.HookPhase_HOOK_PHASE_SESSION_INIT: "session_init",
	})

	outcomeStatuses = newTable(map[adapterv1.OutcomeStatus]string{
		adapterv1.OutcomeStatus_OUTCOME_STATUS_OK:              "ok",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR:           "error",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT:         "timeout",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED:       "cancelled",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED:        "rejected",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_GENERATOR_FAULT: "generator_fault",
		adapterv1.OutcomeStatus_OUTCOME_STATUS_ADAPTER_FAULT:   "adapter_fault",
	})
	interactionShapes = newTable(map[adapterv1.InteractionShape]string{
		adapterv1.InteractionShape_INTERACTION_SHAPE_CALL:      "Call",
		adapterv1.InteractionShape_INTERACTION_SHAPE_SEND:      "Send",
		adapterv1.InteractionShape_INTERACTION_SHAPE_SUBSCRIBE: "Subscribe",
		adapterv1.InteractionShape_INTERACTION_SHAPE_STREAM:    "Stream",
	})
	sessionModels = newTable(map[adapterv1.SessionModel]string{
		adapterv1.SessionModel_SESSION_MODEL_NONE:    "none",
		adapterv1.SessionModel_SESSION_MODEL_SESSION: "session",
	})
	adapterCaptureSources = newTable(map[adapterv1.CaptureSource]string{
		adapterv1.CaptureSource_CAPTURE_SOURCE_JSON_POINTER: "json_pointer",
		adapterv1.CaptureSource_CAPTURE_SOURCE_HEADER:       "header",
		adapterv1.CaptureSource_CAPTURE_SOURCE_BODY:         "body",
		adapterv1.CaptureSource_CAPTURE_SOURCE_REGEX:        "regex",
	})

	runPhases = newTable(map[workerv1.RunPhase]string{
		workerv1.RunPhase_RUN_PHASE_QUEUED:     "queued",
		workerv1.RunPhase_RUN_PHASE_CREATED:    "created",
		workerv1.RunPhase_RUN_PHASE_VALIDATED:  "validated",
		workerv1.RunPhase_RUN_PHASE_RUNNING:    "running",
		workerv1.RunPhase_RUN_PHASE_PAUSED:     "paused",
		workerv1.RunPhase_RUN_PHASE_FINALIZING: "finalizing",
		workerv1.RunPhase_RUN_PHASE_COMPLETED:  "completed",
		workerv1.RunPhase_RUN_PHASE_ABORTED:    "aborted",
		workerv1.RunPhase_RUN_PHASE_FAILED:     "failed",
	})
	leaseStates = newTable(map[workerv1.LeaseState]string{
		workerv1.LeaseState_LEASE_STATE_ACTIVE:   "active",
		workerv1.LeaseState_LEASE_STATE_EXPIRED:  "expired",
		workerv1.LeaseState_LEASE_STATE_RELEASED: "released",
	})
)

// OverloadPolicyToken returns Drop, Queue or Abort.
func OverloadPolicyToken(v planv1.OverloadPolicy) string { return overloadPolicies.token(v) }

// ParseOverloadPolicy is the inverse of OverloadPolicyToken.
func ParseOverloadPolicy(tok string) (planv1.OverloadPolicy, bool) {
	return overloadPolicies.parse(tok)
}

// CaptureSourceToken returns json_pointer, header, body or regex.
func CaptureSourceToken(v planv1.CaptureSource) string { return captureSources.token(v) }

// ParseCaptureSource is the inverse of CaptureSourceToken. It does not
// accept the jsonpointer alias; the compiler normalises it first.
func ParseCaptureSource(tok string) (planv1.CaptureSource, bool) {
	return captureSources.parse(tok)
}

// MeasureToken returns the series suffix of a measure: latency_nano,
// service_nano, ttfb_nano, checks or journeys. Series keys
// (scenario.step.<measure>) are built from it.
func MeasureToken(v planv1.Measure) string { return measures.token(v) }

// ParseMeasure is the inverse of MeasureToken.
func ParseMeasure(tok string) (planv1.Measure, bool) { return measures.parse(tok) }

// StatisticToken returns count, errors, error_rate, rate, min, max, mean,
// p50, p75, p90, p95, p99 or p999.
func StatisticToken(v planv1.Statistic) string { return statistics.token(v) }

// ParseStatistic is the inverse of StatisticToken.
func ParseStatistic(tok string) (planv1.Statistic, bool) { return statistics.parse(tok) }

// ComparisonToken returns lte, lt, gte or gt.
func ComparisonToken(v planv1.Comparison) string { return comparisons.token(v) }

// ParseComparison is the inverse of ComparisonToken. It does not accept
// the <=, <, >= and > aliases; the compiler normalises them first.
func ParseComparison(tok string) (planv1.Comparison, bool) { return comparisons.parse(tok) }

// DataFormatToken returns csv, jsonl or generator.
func DataFormatToken(v planv1.DataFormat) string { return dataFormats.token(v) }

// ParseDataFormat is the inverse of DataFormatToken.
func ParseDataFormat(tok string) (planv1.DataFormat, bool) { return dataFormats.parse(tok) }

// SelectionModeToken returns cycle, sequential, random or unique.
func SelectionModeToken(v planv1.SelectionMode) string { return selectionModes.token(v) }

// ParseSelectionMode is the inverse of SelectionModeToken.
func ParseSelectionMode(tok string) (planv1.SelectionMode, bool) {
	return selectionModes.parse(tok)
}

// PartitionRuleToken returns shard, unique, none or shared.
func PartitionRuleToken(v planv1.PartitionRule) string { return partitionRules.token(v) }

// ParsePartitionRule is the inverse of PartitionRuleToken.
func ParsePartitionRule(tok string) (planv1.PartitionRule, bool) {
	return partitionRules.parse(tok)
}

// HookPhaseToken returns setup, teardown or session_init.
func HookPhaseToken(v planv1.HookPhase) string { return hookPhases.token(v) }

// ParseHookPhase is the inverse of HookPhaseToken.
func ParseHookPhase(tok string) (planv1.HookPhase, bool) { return hookPhases.parse(tok) }

// OutcomeStatusToken returns ok, error, timeout, cancelled, rejected,
// generator_fault or adapter_fault: the error class of a failed operation
// and the status as Typhon prints it.
func OutcomeStatusToken(v adapterv1.OutcomeStatus) string { return outcomeStatuses.token(v) }

// ParseOutcomeStatus is the inverse of OutcomeStatusToken.
func ParseOutcomeStatus(tok string) (adapterv1.OutcomeStatus, bool) {
	return outcomeStatuses.parse(tok)
}

// InteractionShapeToken returns Call, Send, Subscribe or Stream.
func InteractionShapeToken(v adapterv1.InteractionShape) string {
	return interactionShapes.token(v)
}

// ParseInteractionShape is the inverse of InteractionShapeToken.
func ParseInteractionShape(tok string) (adapterv1.InteractionShape, bool) {
	return interactionShapes.parse(tok)
}

// SessionModelToken returns none or session.
func SessionModelToken(v adapterv1.SessionModel) string { return sessionModels.token(v) }

// ParseSessionModel is the inverse of SessionModelToken.
func ParseSessionModel(tok string) (adapterv1.SessionModel, bool) {
	return sessionModels.parse(tok)
}

// AdapterCaptureSourceToken returns json_pointer, header, body or regex,
// as CaptureSourceToken does for the plan's enum.
func AdapterCaptureSourceToken(v adapterv1.CaptureSource) string {
	return adapterCaptureSources.token(v)
}

// ParseAdapterCaptureSource is the inverse of AdapterCaptureSourceToken.
func ParseAdapterCaptureSource(tok string) (adapterv1.CaptureSource, bool) {
	return adapterCaptureSources.parse(tok)
}

// RunPhaseToken returns queued, created, validated, running, paused,
// finalizing, completed, aborted or failed: the controller's phase names,
// as run.json, the resume journal and the CLI use them.
func RunPhaseToken(v workerv1.RunPhase) string { return runPhases.token(v) }

// ParseRunPhase is the inverse of RunPhaseToken.
func ParseRunPhase(tok string) (workerv1.RunPhase, bool) { return runPhases.parse(tok) }

// LeaseStateToken returns active, expired or released, and "" for no
// lease.
func LeaseStateToken(v workerv1.LeaseState) string { return leaseStates.token(v) }

// ParseLeaseState is the inverse of LeaseStateToken.
func ParseLeaseState(tok string) (workerv1.LeaseState, bool) { return leaseStates.parse(tok) }
