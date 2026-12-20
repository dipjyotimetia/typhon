package grpcstream

import (
	"context"
	"encoding/json"
	"net"
	"testing"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/adapters/grpcstream/rawstream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
)

func TestBidiEcho(t *testing.T) {
	if c := encoding.GetCodec("raw"); c == nil || c.Name() != "raw" {
		t.Fatal("raw codec is not registered")
	}
	addr := startEcho(t)
	ctx := context.Background()
	a := New()
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(map[string]any{
		"target":   addr,
		"messages": []string{"one", "two"},
	})
	if err != nil {
		t.Fatal(err)
	}
	out, err := a.Execute(ctx, "s", &adapterv1.Operation{OpId: 3, Kind: "bidi", Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
		t.Fatalf("status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
	if out.GetOpId() != 3 {
		t.Fatalf("op %d", out.GetOpId())
	}
	frames := decodeFrames(t, out)
	if len(frames) != 2 || frames[0] != "one" || frames[1] != "two" {
		t.Fatalf("frames %#v", frames)
	}
	if err := a.Shutdown(ctx); err != nil || a.Shutdown(ctx) != nil {
		t.Fatal("shutdown")
	}
}

func TestNonLoopbackAndLinkLocalRejected(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		target string
		allow  string
	}{
		{target: "192.0.2.1:1"},
		{target: "169.254.1.1:80"},
		{target: "169.254.1.1:80", allow: "169.254.1.1"},
		{target: "[fe80::1]:80", allow: "fe80::1"},
	}
	for _, tc := range cases {
		a := New()
		if err := a.Prepare(ctx, nil, map[string]string{"allow_hosts": tc.allow}); err != nil {
			t.Fatal(err)
		}
		payload, err := json.Marshal(map[string]any{
			"target":   tc.target,
			"messages": []string{"x"},
		})
		if err != nil {
			t.Fatal(err)
		}
		out, err := a.Execute(ctx, "s", &adapterv1.Operation{Kind: "bidi", Payload: payload})
		if err != nil {
			t.Fatal(err)
		}
		if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
			t.Fatalf("%s status %s (%s)", tc.target, out.GetStatus(), out.GetErrorMessage())
		}
	}
}

func TestUnknownKindRejected(t *testing.T) {
	a := New()
	if err := a.Prepare(context.Background(), nil, nil); err != nil {
		t.Fatal(err)
	}
	out, err := a.Execute(context.Background(), "s", &adapterv1.Operation{Kind: "step", Payload: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
		t.Fatalf("status %s", out.GetStatus())
	}
}

func TestDescriptorOmitsStep(t *testing.T) {
	d := New().Descriptor()
	if d.GetName() != "grpcstream" || d.GetContractVersion() != "1.0.0" {
		t.Fatalf("descriptor %+v", d)
	}
	kinds := d.GetKinds()
	if len(kinds) != 1 || kinds[0].GetName() != "bidi" || kinds[0].GetInteractionShape() != adapterv1.InteractionShape_INTERACTION_SHAPE_STREAM {
		t.Fatalf("kinds %+v", kinds)
	}
	if kinds[0].GetName() == "step" {
		t.Fatal("descriptor lists kind step")
	}
}

func startEcho(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	gs.RegisterService(&rawstream.EchoServiceDesc, nil)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(func() {
		gs.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

func decodeFrames(t *testing.T, out *adapterv1.Outcome) []string {
	t.Helper()
	raw := out.GetCapturesJson()
	if len(raw) == 0 || raw[0] != '{' {
		t.Fatalf("captures %s", raw)
	}
	var cap captured
	if err := json.Unmarshal(raw, &cap); err != nil {
		t.Fatal(err)
	}
	return cap.Frames
}
