// Package echo implements the typhon.adapter.v1 echo sidecar on the
// adapter SDK: the SDK runs the Execute stream (credits, cancels,
// deadlines, stats and sessions) and Server runs one operation at a time.
package echo

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"maps"
	"sync"
	"time"

	"github.com/dipjyotimetia/typhon/contracts"
	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/pkg/adaptersdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// slowDelay is how long the "slow" payload takes, long enough for a Cancel
// frame to reach it.
const slowDelay = 200 * time.Millisecond

// Server implements adaptersdk.Handler for the echo kind.
type Server struct {
	mu       sync.Mutex
	prepared bool
	config   map[string]string
}

var _ adaptersdk.Handler = (*Server)(nil)

// NewServer returns an echo adapter server.
func NewServer() *Server {
	return &Server{}
}

// Register registers the server on a gRPC registrar, behind the SDK's
// Execute loop. A standalone sidecar uses adaptersdk.Serve instead.
func (s *Server) Register(r grpc.ServiceRegistrar) {
	adapterv1.RegisterAdapterServiceServer(r, adaptersdk.NewServer(s))
}

func (s *Server) Describe(context.Context) (*adapterv1.AdapterDescriptor, error) {
	return &adapterv1.AdapterDescriptor{
		Name:            "typhon-echo",
		ContractVersion: contracts.Version,
		SessionModel:    adapterv1.SessionModel_SESSION_MODEL_NONE,
		Kinds: []*adapterv1.OperationKind{
			{Name: "echo", InteractionShape: adapterv1.InteractionShape_INTERACTION_SHAPE_CALL, JsonSchema: `{"type":"object","properties":{"payload":{"type":"string"}}}`},
		},
	}, nil
}

func (s *Server) Validate(_ context.Context, req *adapterv1.ValidateRequest) (*adapterv1.ValidateResponse, error) {
	for _, k := range req.GetKinds() {
		if k.GetName() == "step" {
			return &adapterv1.ValidateResponse{Problems: []string{"reserved kind step"}}, nil
		}
	}
	return &adapterv1.ValidateResponse{}, nil
}

func (s *Server) Prepare(_ context.Context, req *adapterv1.PrepareRequest) (*adapterv1.PrepareResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.GetConfig() == nil {
		return nil, status.Error(codes.FailedPrecondition, "config required")
	}
	s.config = make(map[string]string, len(req.GetConfig()))
	maps.Copy(s.config, req.GetConfig())
	s.prepared = true
	return &adapterv1.PrepareResponse{}, nil
}

// Execute echoes the payload back, base64-encoded in captures. The payload
// "slow" takes slowDelay first. The SDK stamps dispatch, answers an op
// whose deadline passed before it ran TIMEOUT, and turns a cancelled or
// expired context into CANCELLED or TIMEOUT.
func (s *Server) Execute(ctx context.Context, op *adapterv1.Operation) (*adapterv1.Outcome, error) {
	if op.GetKind() != "echo" {
		return &adapterv1.Outcome{OpId: op.GetOpId(), Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorMessage: "unknown kind"}, nil
	}
	firstByte := adaptersdk.MonoNano()
	captures, err := json.Marshal(map[string]string{
		"echo": base64.StdEncoding.EncodeToString(op.GetPayload()),
	})
	if err != nil {
		return nil, err
	}

	if string(op.GetPayload()) == "slow" {
		t := time.NewTimer(slowDelay)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-t.C:
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	completed := adaptersdk.MonoNano()
	if adaptersdk.PastDeadline(op.GetDeadlineUnixNano()) {
		return &adapterv1.Outcome{
			OpId: op.GetOpId(), Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT,
			FirstByteTimeUnixNano: firstByte, CompleteTimeUnixNano: completed,
		}, nil
	}

	// The payload goes out and comes back unchanged. An out-of-process
	// adapter reports bytes on the outcome; echo has no phases.
	n := int64(len(op.GetPayload()))
	return &adapterv1.Outcome{
		OpId: op.GetOpId(), Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK,
		CapturesJson:          captures,
		FirstByteTimeUnixNano: firstByte, CompleteTimeUnixNano: completed,
		BytesSent: n, BytesReceived: n,
	}, nil
}

func (s *Server) Shutdown(context.Context, *adapterv1.ShutdownRequest) (*adapterv1.ShutdownResponse, error) {
	return &adapterv1.ShutdownResponse{}, nil
}
