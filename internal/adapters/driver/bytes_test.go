package driver

import (
	"context"
	"testing"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
)

func TestBytes(t *testing.T) {
	run := func(h Handler) (*adapterv1.Outcome, int64, int64) {
		t.Helper()
		op := &opmeta.Op{}
		out, err := New(h).Execute(opmeta.With(context.Background(), op), "", &adapterv1.Operation{
			Kind: "step", Payload: []byte(`{"name":"n","input":"abc"}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		s, r := op.Bytes()
		return out, s, r
	}
	// Input sent, output received; no phases for an opaque handler.
	out, sent, recv := run(func(context.Context, string, string) (string, error) { return "hello", nil })
	if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK || sent != 3 || recv != 5 || len(out.GetPhasesNano()) != 0 {
		t.Fatalf("status %s sent=%d recv=%d phases %v", out.GetStatus(), sent, recv, out.GetPhasesNano())
	}
	// A handler that reports its own bytes is not counted twice.
	_, sent, recv = run(func(ctx context.Context, _, _ string) (string, error) {
		opmeta.AddBytes(ctx, 100, 200)
		return "hello", nil
	})
	if sent != 100 || recv != 200 {
		t.Fatalf("handler bytes sent=%d recv=%d", sent, recv)
	}
}
