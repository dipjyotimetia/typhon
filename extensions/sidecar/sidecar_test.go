package sidecar_test

import (
	"context"
	"strings"
	"testing"

	"github.com/dipjyotimetia/typhon/extensions/sidecar"
	"github.com/dipjyotimetia/typhon/extensions/temporal"
	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCheckHostAndNeedBackend(t *testing.T) {
	cfg := map[string]string{"allow_hosts": "127.0.0.1,Mocks"}
	if err := sidecar.CheckHost(cfg, "x", "mocks"); err != nil {
		t.Fatal(err)
	}
	if err := sidecar.CheckHost(cfg, "x", "evil.example"); err == nil || !strings.Contains(err.Error(), "not allowlisted") {
		t.Fatalf("unlisted host: %v", err)
	}
	if err := sidecar.NeedBackend(cfg, "x", "project"); err == nil {
		t.Fatal("no backend outside lab accepted")
	}
	if err := sidecar.NeedBackend(map[string]string{"lab": "true"}, "x", "project"); err != nil {
		t.Fatal(err)
	}
}

// The handler runs the adapter's ops once Prepare configured it, and a
// refused configuration answers not ready.
func TestHandlerPrepareAndExecute(t *testing.T) {
	ctx := context.Background()
	h := temporal.NewHandler()
	_, err := h.Prepare(ctx, &adapterv1.PrepareRequest{Config: map[string]string{}})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("prepared without a backend outside lab: %v", err)
	}
	if _, err = h.Prepare(ctx, &adapterv1.PrepareRequest{Config: map[string]string{"lab": "true"}}); err != nil {
		t.Fatalf("lab prepare: %v", err)
	}
	v, _ := h.Validate(ctx, &adapterv1.ValidateRequest{Kinds: []*adapterv1.OperationKind{{Name: "scan"}}})
	if len(v.GetProblems()) == 0 {
		t.Fatal("unknown kind validated")
	}
	out, err := h.Execute(ctx, &adapterv1.Operation{OpId: 1, Kind: "start_workflow", Payload: []byte(`{"workflow":"W","id":"w1"}`)})
	if err != nil || out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
		t.Fatalf("execute: %v %v", out, err)
	}
	if _, err := h.Shutdown(ctx, &adapterv1.ShutdownRequest{}); err != nil {
		t.Fatal(err)
	}
}
