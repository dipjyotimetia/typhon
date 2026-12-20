package interp

import (
	"context"
	"testing"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// phaseAdapter returns fixed phases and bytes, and optionally reports bytes
// through opmeta the way the in-process adapters do.
type phaseAdapter struct {
	fakeAdapter
	out              *adapterv1.Outcome
	metaSent, metaRx int64
}

func (p *phaseAdapter) Execute(ctx context.Context, req port.ExecuteRequest) (*adapterv1.Outcome, error) {
	opmeta.AddBytes(ctx, p.metaSent, p.metaRx)
	return p.out, nil
}

func TestOpSampleCarriesPhasesAndBytes(t *testing.T) {
	plan := basePlan(
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_OP, Kind: "echo"},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_END},
	)
	cases := []struct {
		name             string
		metaSent, metaRx int64
		outSent, outRx   int64
		wantSent, wantRx int64
	}{
		{"outcome only", 0, 0, 11, 22, 11, 22},
		{"opmeta wins", 5, 6, 11, 22, 5, 6},
		{"per direction", 5, 0, 11, 22, 5, 22},
		{"negative outcome ignored", 0, 0, -4, -1, 0, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ad := &phaseAdapter{metaSent: c.metaSent, metaRx: c.metaRx, out: &adapterv1.Outcome{
				Status:     adapterv1.OutcomeStatus_OUTCOME_STATUS_OK,
				PhasesNano: map[string]int64{"dns": 1500, "waiting": 9000, "handshake": 700, "BAD": 1},
				BytesSent:  c.outSent, BytesReceived: c.outRx,
			}}
			res := execOK(t, plan, Request{Clock: port.NewVirtual(1000), Adapter: ad, SessionKey: "s"})
			if len(res.Ops) != 1 {
				t.Fatalf("ops %d", len(res.Ops))
			}
			op := res.Ops[0]
			if op.BytesSent != c.wantSent || op.BytesRecv != c.wantRx {
				t.Fatalf("bytes %d/%d, want %d/%d", op.BytesSent, op.BytesRecv, c.wantSent, c.wantRx)
			}
			dns, wait := opmeta.PhaseIndex("dns"), opmeta.PhaseIndex("waiting")
			if !op.Phases.Has(dns) || op.Phases.Nanos[dns] != 1500 || !op.Phases.Has(wait) || op.Phases.Nanos[wait] != 9000 {
				t.Fatalf("phases %+v", op.Phases)
			}
			if op.Phases.Has(opmeta.PhaseIndex("tls")) {
				t.Fatal("tls was not reported")
			}
			if len(op.Phases.Extra) != 1 || op.Phases.Extra[0] != (opmeta.Phase{Name: "handshake", Nanos: 700}) {
				t.Fatalf("extras %+v", op.Phases.Extra)
			}
		})
	}
}

func TestOpSampleWithoutPhases(t *testing.T) {
	plan := basePlan(
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_OP, Kind: "echo"},
		&planv1.Step{Opcode: planv1.Opcode_OPCODE_END},
	)
	res := execOK(t, plan, Request{Clock: port.NewVirtual(1000), Adapter: &fakeAdapter{status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK}, SessionKey: "s"})
	if len(res.Ops) != 1 || !res.Ops[0].Phases.Empty() || res.Ops[0].BytesSent != 0 {
		t.Fatalf("ops %+v", res.Ops)
	}
}
