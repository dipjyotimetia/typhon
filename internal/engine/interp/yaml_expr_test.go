package interp

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/plantoken"
)

func TestCompiledExpressionsRun(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "expr.yaml")
	body := []byte(`
name: expr
scenarios:
  - name: jump
    workload: constant:1/s
    overload: Drop
    steps:
      - jumpIf:
          expr: "true"
          target: side
      - assert: "false"
      - name: side
        assert: "true"
      - end: true
  - name: other
    workload: constant:1/s
    overload: Drop
    slots: 1
    steps:
      - awaitReg:
          expr: "'abc'"
          slot: 0
      - assert: "false"
      - end: true
`)
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{path}, compiler.Options{})
	for _, d := range diags {
		t.Log(d.Error())
	}
	if err != nil {
		t.Fatal(err)
	}
	var jump, reg *planv1.Step
	for _, st := range plan.GetSteps() {
		switch st.GetOpcode() {
		case planv1.Opcode_OPCODE_JUMP_IF:
			jump = st
		case planv1.Opcode_OPCODE_AWAIT_REG:
			reg = st
		}
	}
	if jump == nil || plantoken.StepExprID(jump) != 1 {
		t.Fatalf("jump expr id %+v", jump)
	}
	if reg == nil || plantoken.StepKeyExprID(reg) == 0 || plantoken.StepExprID(reg) != 0 {
		t.Fatalf("awaitReg ids %+v", reg)
	}
	res, err := Execute(context.Background(), Request{
		Plan:     plan,
		Scenario: 0,
		Adapter:  okPort{},
		Clock:    port.NewVirtual(0),
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != StatusCompleted {
		t.Fatalf("status %s class %d", res.Status, res.FailureClass)
	}
}

type okPort struct{}

func (okPort) Prepare(context.Context, map[string]string, map[string]string) error { return nil }
func (okPort) OpenSession(context.Context, string, map[string]string) error        { return nil }
func (okPort) CloseSession(context.Context, string) error                          { return nil }
func (okPort) Execute(context.Context, port.ExecuteRequest) (*adapterv1.Outcome, error) {
	return &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK}, nil
}
func (okPort) Stream(context.Context, planv1.Opcode, port.ExecuteRequest) (*adapterv1.Outcome, error) {
	return &adapterv1.Outcome{Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK}, nil
}
func (okPort) Teardown(context.Context) error { return nil }
func (okPort) Credits() int                   { return 1 }

func TestStepTimeoutCancelsAdapter(t *testing.T) {
	plan := &planv1.Plan{
		Scenarios: []*planv1.Scenario{{}},
		Steps: []*planv1.Step{
			{Opcode: planv1.Opcode_OPCODE_OP, Kind: "http", TimeoutNano: int64(30 * time.Millisecond)},
			{Opcode: planv1.Opcode_OPCODE_END},
		},
	}
	start := time.Now()
	res, err := Execute(context.Background(), Request{
		Plan:    plan,
		Adapter: blockPort{},
		Clock:   port.NewSystem(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("timeout did not bound the call: %s", time.Since(start))
	}
	if res.Status != StatusFailed {
		t.Fatalf("status %s", res.Status)
	}
}

type blockPort struct{}

func (blockPort) Prepare(context.Context, map[string]string, map[string]string) error { return nil }
func (blockPort) OpenSession(context.Context, string, map[string]string) error        { return nil }
func (blockPort) CloseSession(context.Context, string) error                          { return nil }
func (blockPort) Execute(ctx context.Context, _ port.ExecuteRequest) (*adapterv1.Outcome, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func (blockPort) Stream(ctx context.Context, _ planv1.Opcode, _ port.ExecuteRequest) (*adapterv1.Outcome, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func (blockPort) Teardown(context.Context) error { return nil }
func (blockPort) Credits() int                   { return 1 }
