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
// stay, so a request the handlers accepted is never refused here.
func validateRequests() connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			return next(ctx, spec, validatingStream{stream})
		}
	}
}

// validatingStream validates each message it receives.
type validatingStream struct {
	connect.ServerStream
}

func (s validatingStream) Receive(msg any) error {
	if err := s.ServerStream.Receive(msg); err != nil {
		return err
	}
	return validateMessage(msg)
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
