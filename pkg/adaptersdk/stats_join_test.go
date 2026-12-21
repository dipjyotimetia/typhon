package adaptersdk

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"google.golang.org/grpc"
)

type nopHandler struct{}

func (nopHandler) Describe(context.Context) (*adapterv1.AdapterDescriptor, error) {
	return &adapterv1.AdapterDescriptor{}, nil
}

func (nopHandler) Validate(context.Context, *adapterv1.ValidateRequest) (*adapterv1.ValidateResponse, error) {
	return &adapterv1.ValidateResponse{}, nil
}

func (nopHandler) Prepare(context.Context, *adapterv1.PrepareRequest) (*adapterv1.PrepareResponse, error) {
	return &adapterv1.PrepareResponse{}, nil
}

func (nopHandler) Execute(_ context.Context, op *adapterv1.Operation) (*adapterv1.Outcome, error) {
	return &adapterv1.Outcome{OpId: op.GetOpId(), Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_OK}, nil
}

func (nopHandler) Shutdown(context.Context, *adapterv1.ShutdownRequest) (*adapterv1.ShutdownResponse, error) {
	return &adapterv1.ShutdownResponse{}, nil
}

// slowStatsStream ends its input as soon as a stats frame starts going
// out, and records a stats Send that finishes after Execute returned.
type slowStatsStream struct {
	grpc.ServerStream
	ctx      context.Context
	sending  chan struct{}
	once     sync.Once
	returned atomic.Bool
	late     atomic.Bool
}

func (s *slowStatsStream) Context() context.Context { return s.ctx }

func (s *slowStatsStream) Recv() (*adapterv1.ExecuteRequest, error) {
	<-s.sending
	return nil, io.EOF
}

func (s *slowStatsStream) Send(f *adapterv1.ExecuteResponse) error {
	if f.GetStats() == nil {
		return nil
	}
	s.once.Do(func() { close(s.sending) })
	time.Sleep(100 * time.Millisecond)
	if s.returned.Load() {
		s.late.Store(true)
	}
	return nil
}

// Regression: Execute waits for the stats goroutine, so no stats frame is
// sent on a stream whose handler has returned (grpc-go forbids it).
func TestExecuteJoinsStatsSender(t *testing.T) {
	s := &slowStatsStream{ctx: t.Context(), sending: make(chan struct{})}
	svc, ok := NewServer(nopHandler{}, withStatsInterval(5*time.Millisecond)).(*adapterSvc)
	if !ok {
		t.Fatal("NewServer did not return *adapterSvc")
	}
	if err := svc.Execute(s); err != nil {
		t.Fatal(err)
	}
	s.returned.Store(true)
	time.Sleep(200 * time.Millisecond)
	if s.late.Load() {
		t.Fatal("a stats frame was sent after Execute returned")
	}
}
