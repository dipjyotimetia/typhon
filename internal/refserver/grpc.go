package refserver

import (
	"context"
	"errors"
	"time"

	refserverv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/refserver/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dipjyotimetia/typhon/internal/admission"
)

type echoGRPC struct {
	refserverv1.UnimplementedEchoServiceServer
	srv *Server
}

func (e *echoGRPC) Echo(ctx context.Context, req *refserverv1.EchoRequest) (*refserverv1.EchoResponse, error) {
	entry := time.Now()
	lim, _ := e.srv.script.admission()
	queued, err := lim.Acquire(ctx)
	if errors.Is(err, admission.ErrRejected) {
		e.srv.truth.append(TruthRecord{
			Transport: "grpc",
			Method:    "Echo",
			QueueNS:   queued.Nanoseconds(),
			SojournNS: time.Since(entry).Nanoseconds(),
			GRPCCode:  codes.ResourceExhausted.String(),
			Rejected:  true,
		})
		return nil, status.Error(codes.ResourceExhausted, "over capacity")
	}
	if err != nil {
		e.srv.truth.append(e.srv.cancelledRecord("grpc", "Echo", entry, queued))
		return nil, status.FromContextError(err).Err()
	}
	serviceNS, ok := e.srv.serve(ctx, lim)
	if !ok {
		e.srv.truth.append(e.srv.cancelledRecord("grpc", "Echo", entry, queued))
		return nil, status.Error(codes.Canceled, context.Canceled.Error())
	}

	if e.srv.script.shouldError() {
		e.srv.truth.append(TruthRecord{
			Transport:     "grpc",
			Method:        "Echo",
			ServiceTimeNS: serviceNS,
			QueueNS:       queued.Nanoseconds(),
			SojournNS:     time.Since(entry).Nanoseconds(),
			GRPCCode:      codes.Internal.String(),
		})
		return nil, status.Error(codes.Internal, "scripted error")
	}

	body := req.GetBody()
	sb := e.srv.script.slowBody()
	if sb.Enabled && sb.BodyBytes > 0 && len(body) == 0 {
		body = make([]byte, sb.BodyBytes)
	}

	// The response is written after the handler returns, so the gRPC
	// sojourn ends at the handler's return.
	e.srv.truth.append(TruthRecord{
		Transport:     "grpc",
		Method:        "Echo",
		ServiceTimeNS: serviceNS,
		QueueNS:       queued.Nanoseconds(),
		SojournNS:     time.Since(entry).Nanoseconds(),
		StatusCode:    200,
	})

	return &refserverv1.EchoResponse{Body: body}, nil
}

func (s *Server) newGRPCServer() *grpc.Server {
	grpcSrv := grpc.NewServer()
	refserverv1.RegisterEchoServiceServer(grpcSrv, &echoGRPC{srv: s})
	return grpcSrv
}
