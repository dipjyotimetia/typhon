package mockserver

import (
	"context"
	"io"
	"time"

	refserverv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/refserver/v1"
	"github.com/dipjyotimetia/typhon/internal/adapters/grpcstream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TalkMethod is the bidi stream method the grpcstream adapter calls by
// default: each frame is answered with the same bytes.
const TalkMethod = "/typhon.stream.v1.EchoService/Talk"

// EchoMethod is the unary echo (protobuf, so `json` requests work through
// server reflection).
const EchoMethod = "/typhon.refserver.v1.EchoService/Echo"

type echoGRPC struct {
	refserverv1.UnimplementedEchoServiceServer
	s *Server
}

func (e *echoGRPC) Echo(ctx context.Context, req *refserverv1.EchoRequest) (*refserverv1.EchoResponse, error) {
	start := time.Now()
	failed, err := e.s.work(ctx, EPGRPCEcho)
	if err != nil {
		return nil, status.FromContextError(err).Err()
	}
	in := proto.Size(req)
	if failed {
		e.s.stats.Record(EPGRPCEcho, time.Since(start), true, in, 0)
		return nil, status.Error(codes.Unavailable, "scripted failure")
	}
	resp := &refserverv1.EchoResponse{Body: req.GetBody()}
	e.s.stats.Record(EPGRPCEcho, time.Since(start), false, in, proto.Size(resp))
	return resp, nil
}

// talkDesc mirrors grpcstream.EchoServiceDesc with a service time per
// frame. Frames use the grpcstream adapter's raw codec.
func (s *Server) talkDesc() *grpc.ServiceDesc {
	d := grpcstream.EchoServiceDesc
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
				failed, err := s.work(stream.Context(), EPGRPCTalk)
				if err != nil {
					return status.FromContextError(err).Err()
				}
				if failed {
					s.stats.Record(EPGRPCTalk, time.Since(start), true, len(frame), 0)
					return status.Error(codes.Unavailable, "scripted failure")
				}
				service := time.Since(start)
				if err := stream.SendMsg(&frame); err != nil {
					return err
				}
				s.stats.Record(EPGRPCTalk, service, false, len(frame), len(frame))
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
