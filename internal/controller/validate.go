package controller

import (
	"context"
	"sync"

	"buf.build/go/protovalidate"
	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
)

// requestValidator checks requests against the protovalidate rules of
// typhon.worker.v1. It is built once, on first use.
var requestValidator = sync.OnceValues(func() (protovalidate.Validator, error) {
	return protovalidate.New()
})

// validateRequests is a Connect server interceptor that checks every
// request message against its protovalidate rules: the request of a unary
// call and each message a streaming call receives. A message that breaks
// a rule ends the call with InvalidArgument before the handler sees it.
// The rules only restate refusals the handlers make themselves, which
// stay, so a request the handlers accepted, or answered in-band, is never
// refused here.
//
// onInvalid, when set, is called with the call's procedure each time a
// message is refused, so a handler that counts its own refusals (CreateRun's
// typhon_serve_runs_refused_total) still counts the ones made here.
func validateRequests(onInvalid func(procedure string)) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			return next(ctx, spec, validatingStream{ServerStream: stream, procedure: spec.Procedure, onInvalid: onInvalid})
		}
	}
}

// validatingStream validates each message it receives.
type validatingStream struct {
	connect.ServerStream
	procedure string
	onInvalid func(procedure string)
}

func (s validatingStream) Receive(msg any) error {
	if err := s.ServerStream.Receive(msg); err != nil {
		return err
	}
	err := validateMessage(msg)
	if err != nil && s.onInvalid != nil && connect.CodeOf(err) == connect.CodeInvalidArgument {
		s.onInvalid(s.procedure)
	}
	return err
}

// validateMessage returns an InvalidArgument error when msg breaks one of
// its protovalidate rules.
func validateMessage(msg any) error {
	m, ok := msg.(proto.Message)
	if !ok {
		return nil
	}
	v, err := requestValidator()
	if err != nil {
		return connect.NewError(connect.CodeInternal, "request validator: "+err.Error())
	}
	if err := v.Validate(m); err != nil {
		return connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	return nil
}
