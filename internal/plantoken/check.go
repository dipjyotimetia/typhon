package plantoken

import (
	"fmt"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// CheckPlan refuses a plan whose enum fields the engine cannot read: a
// number this build does not know in any enum field, and UNSPECIFIED
// where the engine has no default for it (Step.opcode,
// Scenario.overload_policy, Capture.source, MetricDef.measure,
// DataSource.format, Hook.phase, Threshold.comparison, and
// Threshold.statistic unless Threshold.slo carries the statistic).
// DataSource.selection_mode and partition_rule may be UNSPECIFIED: the
// engine's default applies. Plan loaders call it, so a token built from a
// plan's enum is never the decimal fallback of an unknown value.
func CheckPlan(p *planv1.Plan) error {
	for i, st := range p.GetSteps() {
		if err := required("step", i, "opcode", st.GetOpcode()); err != nil {
			return err
		}
	}
	for i, sc := range p.GetScenarios() {
		if err := required("scenario", i, "overload_policy", sc.GetOverloadPolicy()); err != nil {
			return err
		}
	}
	for i, c := range p.GetCaptures() {
		if err := required("capture", i, "source", c.GetSource()); err != nil {
			return err
		}
	}
	for i, m := range p.GetMetrics() {
		if err := required("metric", i, "measure", m.GetMeasure()); err != nil {
			return err
		}
	}
	for i, ds := range p.GetDataSources() {
		if err := required("data source", i, "format", ds.GetFormat()); err != nil {
			return err
		}
		if err := known("data source", i, "selection_mode", ds.GetSelectionMode()); err != nil {
			return err
		}
		if err := known("data source", i, "partition_rule", ds.GetPartitionRule()); err != nil {
			return err
		}
	}
	for i, h := range p.GetHooks() {
		if err := required("hook", i, "phase", h.GetPhase()); err != nil {
			return err
		}
	}
	for i, th := range p.GetThresholds() {
		if err := required("threshold", i, "comparison", th.GetComparison()); err != nil {
			return err
		}
		check := required[planv1.Statistic]
		if th.GetSlo() != "" {
			check = known[planv1.Statistic]
		}
		if err := check("threshold", i, "statistic", th.GetStatistic()); err != nil {
			return err
		}
	}
	return nil
}

// planEnum is a generated plan enum.
type planEnum interface {
	~int32
	protoreflect.Enum
}

// required refuses UNSPECIFIED and unknown numbers.
func required[E planEnum](what string, i int, field string, v E) error {
	if v == 0 {
		return fmt.Errorf("plan %s %d has no %s", what, i, field)
	}
	return known(what, i, field, v)
}

// known refuses a number the enum does not declare.
func known[E planEnum](what string, i int, field string, v E) error {
	if v.Descriptor().Values().ByNumber(v.Number()) == nil {
		return fmt.Errorf("plan %s %d: %s %d is unknown to this build; compile the plan with the same typhon version", what, i, field, int32(v))
	}
	return nil
}
