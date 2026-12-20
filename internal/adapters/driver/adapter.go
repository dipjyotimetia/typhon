package driver

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"

	"github.com/dipjyotimetia/typhon/contracts"
	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/pkg/adaptersdk"
)

const payloadSchema = `{"type":"object","properties":{"name":{"type":"string"},"input":{"type":"string"}},"required":["name"]}`

// Handler runs one named step under the execute context.
type Handler func(ctx context.Context, name, input string) (string, error)

// Adapter invokes a Handler for kind step.
type Adapter struct {
	mu       sync.Mutex
	h        Handler
	sessions map[string]struct{}
	shut     bool
}

type requestPayload struct {
	Name  string `json:"name"`
	Input string `json:"input"`
}

type captured struct {
	Output string `json:"output"`
}

// New returns a driver adapter. A nil handler fails Prepare.
func New(h Handler) *Adapter {
	return &Adapter{
		h:        h,
		sessions: map[string]struct{}{},
	}
}

// Descriptor publishes the reserved step kind.
func (a *Adapter) Descriptor() *adapterv1.AdapterDescriptor {
	return &adapterv1.AdapterDescriptor{
		Name:            "driver",
		ContractVersion: contracts.Version,
		Kinds: []*adapterv1.OperationKind{{
			Name:             "step",
			InteractionShape: adapterv1.InteractionShape_INTERACTION_SHAPE_CALL,
			JsonSchema:       payloadSchema,
		}},
	}
}

// Prepare fails when the handler is nil.
func (a *Adapter) Prepare(context.Context, map[string]string, map[string]string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.h == nil {
		return errors.New("driver: nil handler")
	}
	return nil
}

// OpenSession records a session key.
func (a *Adapter) OpenSession(_ context.Context, key string, _ map[string]string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.sessions == nil {
		a.sessions = map[string]struct{}{}
	}
	a.sessions[key] = struct{}{}
	return nil
}

// CloseSession drops a session key. An unknown key is not an error.
func (a *Adapter) CloseSession(_ context.Context, key string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.sessions, key)
	return nil
}

// Execute runs the handler for kind step. The handler sees ctx.
func (a *Adapter) Execute(ctx context.Context, sessionKey string, op *adapterv1.Operation) (*adapterv1.Outcome, error) {
	_ = sessionKey
	if op == nil {
		op = &adapterv1.Operation{}
	}
	dispatched := adaptersdk.MonoNano()
	if a.closed() {
		return finish(op, dispatched, adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR, nil, opmeta.ClassError, "adapter shut down"), nil
	}
	if op.GetKind() != "step" {
		return finish(op, dispatched, adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, nil, opmeta.ClassRejected, "unknown kind "+op.GetKind()), nil
	}
	h := a.handler()
	if h == nil {
		return finish(op, dispatched, adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR, nil, opmeta.ClassError, "nil handler"), nil
	}
	var payload requestPayload
	if len(op.GetPayload()) == 0 {
		return finish(op, dispatched, adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, nil, opmeta.ClassRejected, "invalid payload"), nil
	}
	if err := json.Unmarshal(op.GetPayload(), &payload); err != nil {
		return finish(op, dispatched, adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, nil, opmeta.ClassRejected, "invalid payload"), nil
	}
	payload.Name = strings.TrimSpace(payload.Name)
	if payload.Name == "" {
		return finish(op, dispatched, adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, nil, opmeta.ClassRejected, "name is required"), nil
	}
	if err := ctx.Err(); err != nil {
		st, class, msg := classify(ctx, err)
		return finish(op, dispatched, st, nil, class, msg), nil
	}
	output, err := h(ctx, payload.Name, payload.Input)
	if err != nil {
		st, class, msg := classify(ctx, err)
		return finish(op, dispatched, st, nil, class, msg), nil
	}
	reportBytes(ctx, payload.Input, output)
	return finish(op, dispatched, adapterv1.OutcomeStatus_OUTCOME_STATUS_OK, mustJSON(captured{Output: output}), "", ""), nil
}

// reportBytes reports the step's input as sent and its output as received,
// unless the handler reported bytes itself (it sees ctx, and so opmeta).
// A driver step has no phases: the handler is opaque.
func reportBytes(ctx context.Context, input, output string) {
	if sent, recv := opmeta.From(ctx).Bytes(); sent != 0 || recv != 0 {
		return
	}
	opmeta.AddBytes(ctx, int64(len(input)), int64(len(output)))
}

// Shutdown is idempotent.
func (a *Adapter) Shutdown(context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.shut = true
	return nil
}

func (a *Adapter) handler() Handler {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.h
}

func (a *Adapter) closed() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.shut
}

func classify(ctx context.Context, err error) (adapterv1.OutcomeStatus, string, string) {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT, opmeta.ClassTimeout, err.Error()
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED, opmeta.ClassCancelled, err.Error()
	}
	return adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR, opmeta.ClassError, err.Error()
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil || len(b) == 0 || b[0] != '{' {
		return []byte(`{}`)
	}
	return b
}

func finish(op *adapterv1.Operation, dispatched int64, st adapterv1.OutcomeStatus, cap []byte, class, msg string) *adapterv1.Outcome {
	if cap == nil {
		cap = []byte(`{}`)
	}
	done := max(adaptersdk.MonoNano(), dispatched)
	if st == adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
		class = ""
		msg = ""
	}
	return &adapterv1.Outcome{
		OpId:                  op.GetOpId(),
		Status:                st,
		CapturesJson:          cap,
		DispatchTimeUnixNano:  dispatched,
		FirstByteTimeUnixNano: done,
		CompleteTimeUnixNano:  done,
		ErrorClass:            class,
		ErrorMessage:          msg,
	}
}

var _ port.Builtin = (*Adapter)(nil)
