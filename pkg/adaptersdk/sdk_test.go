package adaptersdk_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/pkg/adapterkit"
	sdk "github.com/dipjyotimetia/typhon/pkg/adaptersdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type echoHandler struct{}

func (echoHandler) Describe(context.Context) (*adapterv1.AdapterDescriptor, error) {
	return &adapterv1.AdapterDescriptor{
		Name:            "sdk-echo",
		ContractVersion: "1.0.0",
		Kinds: []*adapterv1.OperationKind{{
			Name:             "echo",
			InteractionShape: adapterv1.InteractionShape_INTERACTION_SHAPE_CALL,
		}},
	}, nil
}

func (echoHandler) Validate(_ context.Context, req *adapterv1.ValidateRequest) (*adapterv1.ValidateResponse, error) {
	for _, k := range req.GetKinds() {
		if k.GetName() == "step" {
			return &adapterv1.ValidateResponse{Problems: []string{"reserved kind step"}}, nil
		}
	}
	return &adapterv1.ValidateResponse{}, nil
}

func (echoHandler) Prepare(context.Context, *adapterv1.PrepareRequest) (*adapterv1.PrepareResponse, error) {
	return &adapterv1.PrepareResponse{}, nil
}

func (echoHandler) Execute(_ context.Context, op *adapterv1.Operation) (*adapterv1.Outcome, error) {
	captures, err := json.Marshal(map[string]string{"echo": string(op.GetPayload())})
	if err != nil {
		return nil, err
	}
	return &adapterv1.Outcome{
		OpId:         op.GetOpId(),
		Status:       adapterv1.OutcomeStatus_OUTCOME_STATUS_OK,
		CapturesJson: captures,
	}, nil
}

func (echoHandler) Shutdown(context.Context, *adapterv1.ShutdownRequest) (*adapterv1.ShutdownResponse, error) {
	return &adapterv1.ShutdownResponse{}, nil
}

type blockHandler struct{ echoHandler }

func (blockHandler) Execute(ctx context.Context, _ *adapterv1.Operation) (*adapterv1.Outcome, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func serveBuf(t *testing.T, h sdk.Handler) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- sdk.Serve(ctx, lis, h)
	}()
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		cancel()
		<-errCh
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		cancel()
		<-errCh
	})
	return conn
}

func TestHandlerPassesConformanceKit(t *testing.T) {
	conn := serveBuf(t, echoHandler{})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err := adapterkit.Run(ctx, conn, []adapterkit.Case{{
		Kind:    "echo",
		Payload: []byte("hi"),
		Check: func(o *adapterv1.Outcome) error {
			if o.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
				return fmt.Errorf("status %v", o.GetStatus())
			}
			if string(o.GetCapturesJson()) != `{"echo":"hi"}` {
				return fmt.Errorf("captures %s", o.GetCapturesJson())
			}
			return nil
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestExecuteCancel(t *testing.T) {
	conn := serveBuf(t, blockHandler{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cli := adapterv1.NewAdapterServiceClient(conn)
	stream, err := cli.Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Credit{
		Credit: &adapterv1.Credit{WindowOps: 1},
	}}); err != nil {
		t.Fatal(err)
	}
	const opID = uint64(7)
	if err := stream.Send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Operation{Operation: &adapterv1.Operation{
		OpId: opID, Kind: "echo", Payload: []byte("block"),
	}}}); err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Cancel{
		Cancel: &adapterv1.Cancel{Target: &adapterv1.Cancel_OpId{OpId: opID}},
	}}); err != nil {
		t.Fatal(err)
	}

	timeout := time.After(5 * time.Second)
	for {
		type recvd struct {
			frame *adapterv1.ExecuteResponse
			err   error
		}
		ch := make(chan recvd, 1)
		go func() {
			f, err := stream.Recv()
			ch <- recvd{f, err}
		}()
		select {
		case r := <-ch:
			if r.err != nil {
				t.Fatal(r.err)
			}
			o := r.frame.GetOutcome()
			if o == nil || o.GetOpId() != opID {
				continue
			}
			if o.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED {
				t.Fatalf("status %v, want CANCELLED", o.GetStatus())
			}
			if _, err := cli.Shutdown(ctx, &adapterv1.ShutdownRequest{}); err != nil {
				t.Fatal(err)
			}
			if _, err := cli.Shutdown(ctx, &adapterv1.ShutdownRequest{}); err != nil {
				t.Fatal(err)
			}
			return
		case <-timeout:
			t.Fatal("timed out waiting for CANCELLED")
		}
	}
}

// countingBlock blocks until its context ends and counts its calls.
type countingBlock struct {
	blockHandler
	calls atomic.Int32
}

func (h *countingBlock) Execute(ctx context.Context, op *adapterv1.Operation) (*adapterv1.Outcome, error) {
	h.calls.Add(1)
	return h.blockHandler.Execute(ctx, op)
}

// Regression: an op that runs past its deadline is TIMEOUT, not ERROR,
// and one whose deadline passed before it was dispatched never reaches
// the handler.
func TestDeadlineIsTimeout(t *testing.T) {
	h := &countingBlock{}
	conn := serveBuf(t, h)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	stream, err := adapterv1.NewAdapterServiceClient(conn).Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	frames := []*adapterv1.ExecuteRequest{
		{Frame: &adapterv1.ExecuteRequest_Credit{Credit: &adapterv1.Credit{WindowOps: 2}}},
		{Frame: &adapterv1.ExecuteRequest_Operation{Operation: &adapterv1.Operation{OpId: 1, Kind: "echo", DeadlineUnixNano: time.Now().Add(-time.Second).UnixNano()}}},
		{Frame: &adapterv1.ExecuteRequest_Operation{Operation: &adapterv1.Operation{OpId: 2, Kind: "echo", DeadlineUnixNano: time.Now().Add(20 * time.Millisecond).UnixNano()}}},
	}
	for _, f := range frames {
		if err := stream.Send(f); err != nil {
			t.Fatal(err)
		}
	}
	got := map[uint64]adapterv1.OutcomeStatus{}
	for len(got) < 2 {
		fr, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if out := fr.GetOutcome(); out != nil {
			got[out.GetOpId()] = out.GetStatus()
		}
	}
	if got[1] != adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT || got[2] != adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT {
		t.Fatalf("statuses %v, want TIMEOUT for both", got)
	}
	if n := h.calls.Load(); n != 1 {
		t.Fatalf("handler ran %d times, want 1 (the expired op must not run)", n)
	}
}

type refuseHandler struct {
	echoHandler
	err error
}

func (h refuseHandler) Prepare(context.Context, *adapterv1.PrepareRequest) (*adapterv1.PrepareResponse, error) {
	return nil, h.err
}

// A Handler refuses Prepare with an error: a plain error reaches the host
// as FAILED_PRECONDITION with its text, and a status error as it is.
func TestPrepareRefusalIsAStatus(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		wantCode codes.Code
		wantMsg  string
	}{
		{name: "plain", err: errors.New("no dsn"), wantCode: codes.FailedPrecondition, wantMsg: "no dsn"},
		{name: "status", err: status.Error(codes.InvalidArgument, "bad"), wantCode: codes.InvalidArgument, wantMsg: "bad"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := serveBuf(t, refuseHandler{err: tc.err})
			_, err := adapterv1.NewAdapterServiceClient(conn).Prepare(t.Context(), &adapterv1.PrepareRequest{})
			st := status.Convert(err)
			if st.Code() != tc.wantCode || st.Message() != tc.wantMsg {
				t.Fatalf("prepare = %v, want %s %q", err, tc.wantCode, tc.wantMsg)
			}
		})
	}
}

// Describe wraps the Handler's descriptor in a DescribeResponse.
func TestDescribeWrapsDescriptor(t *testing.T) {
	conn := serveBuf(t, echoHandler{})
	resp, err := adapterv1.NewAdapterServiceClient(conn).Describe(t.Context(), &adapterv1.DescribeRequest{})
	if err != nil || resp.GetAdapter().GetName() != "sdk-echo" {
		t.Fatalf("describe = %v, %v", resp, err)
	}
}
