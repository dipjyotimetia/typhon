// Package plan builds typhon.plan.v1 Plan values in Go.
//
// NewPlan starts the fluent builder: a Plan holds scenarios, HTTP steps,
// captures, checks, data sources, metrics and thresholds, the same plans a
// scenario YAML file describes. Plan.Build lowers it through the scenario
// compiler, so the result, its diagnostics and its content digest are
// exactly those of the equivalent YAML (Plan.YAML renders it). The typed
// tokens (Statistic, Comparison, OverloadPolicy, DataFormat, Selection,
// CaptureKind) name the values the YAML accepts.
//
// New and Builder are deprecated: they emit opcode-level plans that cannot
// run.
package plan

import (
	"errors"
	"fmt"

	"github.com/dipjyotimetia/typhon/contracts"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/plantoken"
)

// Builder accumulates one scenario, steps, and expressions at the plan
// level (opcodes and CEL). To build runnable plans with URLs, headers,
// bodies, captures, metrics, thresholds and several scenarios, use NewPlan.
//
// Deprecated: use NewPlan; Builder emits opcode-level plans that cannot run.
type Builder struct {
	name        string
	hasScenario bool
	workload    string
	policy      string
	ceiling     uint32
	steps       []stepCall
	exprs       []exprCall
	err         error
}

type stepCall struct {
	op   planv1.Opcode
	kind string
}

type exprCall struct {
	cel        string
	resultType string
}

// New starts a builder with the plan name. An empty name fails at Build.
//
// Deprecated: use NewPlan; Builder emits opcode-level plans that cannot run.
func New(name string) *Builder {
	return &Builder{name: name}
}

// Scenario records the single scenario. A second call fails at Build.
// The scenario entry step is 0. policy is an overload policy token: Drop,
// Queue or Abort; any other token fails at Build.
func (b *Builder) Scenario(workload, policy string, ceiling uint32) *Builder {
	if b == nil {
		return nil
	}
	if b.hasScenario {
		b.err = errors.New("plan: scenario may be set once")
		return b
	}
	b.hasScenario = true
	b.workload = workload
	b.policy = policy
	b.ceiling = ceiling
	return b
}

// Step appends one plan step in call order.
func (b *Builder) Step(opcode planv1.Opcode, kind string) *Builder {
	if b == nil {
		return nil
	}
	b.steps = append(b.steps, stepCall{op: opcode, kind: kind})
	return b
}

// Expr appends one CEL expression in call order.
func (b *Builder) Expr(cel, resultType string) *Builder {
	if b == nil {
		return nil
	}
	b.exprs = append(b.exprs, exprCall{cel: cel, resultType: resultType})
	return b
}

// Build returns the plan with contract version contracts.Version, seed 1,
// and content digest.
func (b *Builder) Build() (*planv1.Plan, error) {
	if b == nil || b.name == "" {
		return nil, errors.New("plan: name is required")
	}
	if b.err != nil {
		return nil, b.err
	}
	p := &planv1.Plan{
		Header: &planv1.Header{
			ContractVersion: contracts.Version,
			Name:            b.name,
			Seed:            1,
		},
	}
	if b.hasScenario {
		policy, ok := plantoken.ParseOverloadPolicy(b.policy)
		if !ok {
			return nil, fmt.Errorf("plan: unknown overload policy %q (want Drop, Queue or Abort)", b.policy)
		}
		p.Scenarios = []*planv1.Scenario{{
			EntryStepIndex:  0,
			WorkloadModel:   b.workload,
			OverloadPolicy:  policy,
			InFlightCeiling: b.ceiling,
		}}
	}
	for _, st := range b.steps {
		p.Steps = append(p.Steps, &planv1.Step{Opcode: st.op, Kind: st.kind})
	}
	for _, ex := range b.exprs {
		p.Expressions = append(p.Expressions, &planv1.Expression{Cel: ex.cel, ResultType: ex.resultType})
	}
	sum, err := canonical.Digest(p)
	if err != nil {
		return nil, err
	}
	p.Header.ContentDigest = append([]byte(nil), sum[:]...)
	return p, nil
}
