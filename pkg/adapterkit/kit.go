// Package adapterkit runs typhon.adapter.v1 conformance against any server.
package adapterkit

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/dipjyotimetia/typhon/contracts"
	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"github.com/dipjyotimetia/typhon/internal/plantoken"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Far-future monotonic deadline. Adapter clocks start at process boot, so a
// host-local time.Since value can already be in the past for a long-lived sidecar.
const farDeadlineMono int64 = 1 << 62

// Case is one Execute operation. Check, when set, judges the outcome.
// A nil Check requires OutcomeStatus_OUTCOME_STATUS_OK.
type Case struct {
	Kind    string
	Payload []byte
	Check   func(*adapterv1.Outcome) error
}

// options holds what Options set.
type options struct {
	prepareConfig  map[string]string
	prepareSecrets map[string]string
}

// Option configures Run.
type Option func(*options)

// WithPrepareConfig sets the config Run sends in its Prepare request, in
// place of the default ready=1. Use it for an adapter whose Prepare needs
// real options, such as a driver name.
func WithPrepareConfig(config map[string]string) Option {
	return func(o *options) { o.prepareConfig = config }
}

// WithPrepareSecrets sets the secrets Run sends in its Prepare request. By
// default it sends none.
func WithPrepareSecrets(secrets map[string]string) Option {
	return func(o *options) { o.prepareSecrets = secrets }
}

// Run exercises Describe, Validate, Prepare, Execute, and Shutdown twice.
//
// Describe must report a contract_version with this module's major
// version. Validate sends a single kind named "step" and requires at least
// one problem. Prepare sends config ready=1 and no secrets unless
// WithPrepareConfig or WithPrepareSecrets says otherwise, and requires
// success. Execute grants a credit window large enough for every case, then
// waits until each operation has an outcome. Both Shutdown calls run while
// the execute stream is still open; the stream is closed after they return.
func Run(ctx context.Context, conn *grpc.ClientConn, cases []Case, opts ...Option) error {
	if conn == nil {
		return errors.New("adapterkit: conn required")
	}
	o := options{prepareConfig: map[string]string{"ready": "1"}}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	cli := adapterv1.NewAdapterServiceClient(conn)

	resp, err := cli.Describe(ctx, &adapterv1.DescribeRequest{})
	if status.Code(err) == codes.Unimplemented {
		return fmt.Errorf("adapterkit: describe: server does not implement typhon.adapter.v1; rebuild it against contract 1.x: %w", err)
	}
	if err != nil {
		return fmt.Errorf("adapterkit: describe: %w", err)
	}
	desc := resp.GetAdapter()
	if !contracts.SameMajor(desc.GetContractVersion()) {
		return fmt.Errorf("adapterkit: contract_version %q, want %s.x", desc.GetContractVersion(), strings.SplitN(contracts.Version, ".", 2)[0])
	}
	if len(desc.GetKinds()) == 0 {
		return errors.New("adapterkit: describe returned no kinds")
	}

	val, err := cli.Validate(ctx, &adapterv1.ValidateRequest{
		Kinds: []*adapterv1.OperationKind{{Name: "step"}},
	})
	if err != nil {
		return fmt.Errorf("adapterkit: validate: %w", err)
	}
	if len(val.GetProblems()) == 0 {
		return errors.New("adapterkit: validate accepted reserved kind step")
	}

	if _, err := cli.Prepare(ctx, &adapterv1.PrepareRequest{
		Config:  o.prepareConfig,
		Secrets: o.prepareSecrets,
	}); err != nil {
		return fmt.Errorf("adapterkit: prepare: %w", err)
	}

	closeStream, err := executeCases(ctx, cli, cases)
	if err != nil {
		if closeStream != nil {
			_ = closeStream()
		}
		return err
	}

	if _, err := cli.Shutdown(ctx, &adapterv1.ShutdownRequest{Reason: "conformance"}); err != nil {
		_ = closeStream()
		return fmt.Errorf("adapterkit: shutdown: %w", err)
	}
	if _, err := cli.Shutdown(ctx, &adapterv1.ShutdownRequest{Reason: "conformance"}); err != nil {
		_ = closeStream()
		return fmt.Errorf("adapterkit: shutdown again: %w", err)
	}
	if err := closeStream(); err != nil {
		return err
	}
	return nil
}

// executeCases sends one credit window and one operation per case, then waits
// for every outcome. The returned function half-closes the stream and reads
// until EOF.
func executeCases(ctx context.Context, cli adapterv1.AdapterServiceClient, cases []Case) (func() error, error) {
	stream, err := cli.Execute(ctx)
	if err != nil {
		return nil, fmt.Errorf("adapterkit: execute: %w", err)
	}

	type recvd struct {
		frame *adapterv1.ExecuteResponse
		err   error
	}
	recv := make(chan recvd, 64)
	go func() {
		defer close(recv)
		for {
			frame, err := stream.Recv()
			select {
			case recv <- recvd{frame, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	closeStream := func() error {
		if err := stream.CloseSend(); err != nil {
			return fmt.Errorf("adapterkit: close execute: %w", err)
		}
		for {
			select {
			case <-ctx.Done():
				return fmt.Errorf("adapterkit: execute close: %w", ctx.Err())
			case r, ok := <-recv:
				if !ok {
					return nil
				}
				if r.err == nil {
					continue
				}
				if errors.Is(r.err, io.EOF) {
					return nil
				}
				return fmt.Errorf("adapterkit: execute close: %w", r.err)
			}
		}
	}

	window := uint32(len(cases))
	if err := stream.Send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Credit{
		Credit: &adapterv1.Credit{OpCount: window},
	}}); err != nil {
		return closeStream, fmt.Errorf("adapterkit: credit: %w", err)
	}

	for i, c := range cases {
		op := &adapterv1.Operation{
			OpId:             uint64(i + 1),
			Kind:             c.Kind,
			Payload:          c.Payload,
			DeadlineUnixNano: farDeadlineMono,
		}
		if err := stream.Send(&adapterv1.ExecuteRequest{Frame: &adapterv1.ExecuteRequest_Operation{Operation: op}}); err != nil {
			return closeStream, fmt.Errorf("adapterkit: op %d: %w", i+1, err)
		}
	}

	got := make(map[uint64]*adapterv1.Outcome, len(cases))
	for len(got) < len(cases) {
		select {
		case <-ctx.Done():
			return closeStream, fmt.Errorf("adapterkit: execute: %w", ctx.Err())
		case r, ok := <-recv:
			if !ok {
				return closeStream, errors.New("adapterkit: execute stream closed before outcomes")
			}
			if r.err != nil {
				return closeStream, fmt.Errorf("adapterkit: execute recv: %w", r.err)
			}
			switch f := r.frame.GetFrame().(type) {
			case *adapterv1.ExecuteResponse_Outcome:
				id := f.Outcome.GetOpId()
				if _, exists := got[id]; !exists {
					got[id] = f.Outcome
				}
			}
		}
	}

	for i, c := range cases {
		id := uint64(i + 1)
		o := got[id]
		if o == nil {
			return closeStream, fmt.Errorf("adapterkit: missing outcome for op %d", id)
		}
		if c.Check != nil {
			if err := c.Check(o); err != nil {
				return closeStream, fmt.Errorf("adapterkit: op %d: %w", id, err)
			}
			continue
		}
		if o.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
			return closeStream, fmt.Errorf("adapterkit: op %d status %q, want ok", id, plantoken.OutcomeStatusToken(o.GetStatus()))
		}
	}
	return closeStream, nil
}
