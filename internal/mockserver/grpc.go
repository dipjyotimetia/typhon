package mockserver

import (
	"context"
	"io"
	"time"

	refserverv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/refserver/v1"
	"github.com/dipjyotimetia/typhon/internal/adapters/grpcstream/rawstream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TalkMethod is the bidi stream method the grpcstream adapter calls by
// default: each frame is answered with the same bytes.
const TalkMethod = rawstream.TalkMethod

// EchoMethod is the unary echo (protobuf, so `json` requests work through
// server reflection).
const EchoMethod = "/typhon.refserver.v1.EchoService/Echo"

type echoGRPC struct {
	refserverv1.UnimplementedEchoServiceServer
	s *Server
}

func (e *echoGRPC) Echo(ctx context.Context, req *refserverv1.EchoRequest) (*refserverv1.EchoResponse, error) {
	entry := time.Now()
	failed, queued, err := e.s.work(ctx, EPGRPCEcho)
	in := proto.Size(req)
	if rejected(err) {
		e.s.stats.Observe(EPGRPCEcho, Observation{Service: time.Since(entry) - queued, Queue: queued, Total: time.Since(entry), Rejected: true, In: in})
		return nil, status.Error(codes.ResourceExhausted, "over capacity")
	}
	if err != nil {
		e.s.cancelled(EPGRPCEcho, entry, entry, queued, in)
		return nil, status.FromContextError(err).Err()
	}
	if failed {
		e.s.stats.Observe(EPGRPCEcho, Observation{Service: time.Since(entry) - queued, Queue: queued, Total: time.Since(entry), Failed: true, In: in})
		return nil, status.Error(codes.Unavailable, "scripted failure")
	}
	resp := &refserverv1.EchoResponse{Body: req.GetBody()}
	// gRPC writes the response after the handler returns, so total ends
	// here too.
	e.s.stats.Observe(EPGRPCEcho, Observation{Service: time.Since(entry) - queued, Queue: queued, Total: time.Since(entry), In: in, Out: proto.Size(resp)})
	return resp, nil
}

// talkDesc mirrors rawstream.EchoServiceDesc with a service time per
// frame. Frames use the grpcstream adapter's raw codec.
func (s *Server) talkDesc() *grpc.ServiceDesc {
	d := rawstream.EchoServiceDesc
	d.Streams = []grpc.StreamDesc{{
		StreamName:    "Talk",
		ServerStreams: true,
		ClientStreams: true,
		Handler: func(_ any, stream grpc.ServerStream) error {
			for {
				var frame []byte
				err := stream.RecvMsg(&frame)
				if err == io.EOF {
					return nil
				}
				if err != nil {
					return err
				}
				start := time.Now()
				failed, queued, err := s.work(stream.Context(), EPGRPCTalk)
				if rejected(err) {
					s.stats.Observe(EPGRPCTalk, Observation{Service: time.Since(start) - queued, Queue: queued, Total: time.Since(start), Rejected: true, In: len(frame)})
					return status.Error(codes.ResourceExhausted, "over capacity")
				}
				if err != nil {
					s.cancelled(EPGRPCTalk, start, start, queued, len(frame))
					return status.FromContextError(err).Err()
				}
				if failed {
					s.stats.Observe(EPGRPCTalk, Observation{Service: time.Since(start) - queued, Queue: queued, Total: time.Since(start), Failed: true, In: len(frame)})
					return status.Error(codes.Unavailable, "scripted failure")
				}
				service := time.Since(start) - queued
				if err := stream.SendMsg(&frame); err != nil {
					return err
				}
				s.stats.Observe(EPGRPCTalk, Observation{Service: service, Queue: queued, Total: time.Since(start), In: len(frame), Out: len(frame)})
			}
		},
	}}
	return &d
}

func (s *Server) newGRPC() *grpc.Server {
	g := grpc.NewServer()
	refserverv1.RegisterEchoServiceServer(g, &echoGRPC{s: s})
	// A nil implementation skips the handler type check: talkDesc's handler
	// needs none.
	g.RegisterService(s.talkDesc(), nil)
	reflection.Register(g)
	return g
}
