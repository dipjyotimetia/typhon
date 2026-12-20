package plantoken

import (
	"time"

	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
)

// The engine numbers a step's metric and expressions 1-based, with 0 for
// none, while typhon.plan.v1 stores 0-based optional indexes. The helpers
// below convert at the plan boundary so nothing downstream changes. The
// getters accept a nil step and read it as having none.

// StepMetricID returns st's metric as a 1-based id: metric_index + 1, or
// 0 when st has none.
func StepMetricID(st *planv1.Step) uint32 {
	if st == nil {
		return 0
	}
	return toID(st.MetricIndex)
}

// SetStepMetricID sets st's metric from a 1-based id; 0 clears it.
func SetStepMetricID(st *planv1.Step, id uint32) { st.MetricIndex = fromID(id) }

// StepExprID returns st's expression as a 1-based id: expression_index +
// 1, or 0 when st has none.
func StepExprID(st *planv1.Step) uint32 {
	if st == nil {
		return 0
	}
	return toID(st.ExpressionIndex)
}

// SetStepExprID sets st's expression from a 1-based id; 0 clears it.
func SetStepExprID(st *planv1.Step, id uint32) { st.ExpressionIndex = fromID(id) }

// StepKeyExprID returns st's correlation-key expression as a 1-based id:
// key_expression_index + 1, or 0 when st has none.
func StepKeyExprID(st *planv1.Step) uint32 {
	if st == nil {
		return 0
	}
	return toID(st.KeyExpressionIndex)
}

// SetStepKeyExprID sets st's correlation-key expression from a 1-based
// id; 0 clears it.
func SetStepKeyExprID(st *planv1.Step, id uint32) { st.KeyExpressionIndex = fromID(id) }

func toID(index *uint32) uint32 {
	if index == nil {
		return 0
	}
	return *index + 1
}

func fromID(id uint32) *uint32 {
	if id == 0 {
		return nil
	}
	index := id - 1
	return &index
}

// HardEnd returns the plan's hard end: an offset from the start
// (Header.hard_end_offset_nano) and an absolute Unix-nanosecond deadline
// (Header.hard_end_unix_nano). A positive absUnixNano wins and offset is
// then zero; a zero or negative one is no deadline, and the offset
// stands. When neither is positive the engine default applies.
func HardEnd(p *planv1.Plan) (offset time.Duration, absUnixNano int64) {
	h := p.GetHeader()
	if abs := h.GetHardEndUnixNano(); abs > 0 {
		return 0, abs
	}
	return time.Duration(h.GetHardEndOffsetNano()), 0
}

// ThresholdStatistic returns the statistic token a threshold judges: its
// slo encoding (slo:..., slo-report:...) when set, otherwise
// StatisticToken(statistic). Verdicts, objective records and live checks
// read the statistic through it.
func ThresholdStatistic(th *planv1.Threshold) string {
	if s := th.GetSlo(); s != "" {
		return s
	}
	return StatisticToken(th.GetStatistic())
}
