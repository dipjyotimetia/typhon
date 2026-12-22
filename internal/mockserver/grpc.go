package mockserver

import (
	"context"
	"io"
	"time"

	refserverv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/refserver/v1"
	"github.com/dipjyotimetia/typhon/internal/adapters/grpcstream/rawstream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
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
	o, err := e.s.work(ctx, EPGRPCEcho)
	in := proto.Size(req)
	if rejected(err) {
		e.s.stats.Observe(EPGRPCEcho, Observation{Service: time.Since(entry) - o.queued, Queue: o.queued, Total: time.Since(entry), Rejected: true, Kind: "rejected", In: in})
		return nil, status.Error(codes.ResourceExhausted, "over capacity")
	}
	if err != nil {
		e.s.cancelled(EPGRPCEcho, entry, entry, o.queued, in)
		return nil, status.FromContextError(err).Err()
	}
	if o.fail != nil {
		e.s.stats.Observe(EPGRPCEcho, Observation{Service: time.Since(entry) - o.queued, Queue: o.queued, Total: time.Since(entry), Failed: true, Kind: o.fail.key, Stall: o.stall, In: in})
		return nil, grpcFailure(ctx, o.fail)
	}
	resp := &refserverv1.EchoResponse{Body: req.GetBody()}
	// gRPC writes the response after the handler returns, so total ends
	// here too.
	e.s.stats.Observe(EPGRPCEcho, Observation{Service: time.Since(entry) - o.queued, Queue: o.queued, Total: time.Since(entry), Stall: o.stall, In: in, Out: proto.Size(resp)})
	return resp, nil
}

// grpcFailure is the status a scripted error answers with. A hang that
// outlived the client's deadline ends with the context's status; one that
// ran its time out, with UNAVAILABLE.
func grpcFailure(ctx context.Context, f *failure) error {
	switch f.kind {
	case "hang":
		if err := ctx.Err(); err != nil {
			return status.FromContextError(err).Err()
		}
		return status.Error(codes.Unavailable, "scripted hang")
	case "reset":
		return status.Error(codes.Unavailable, "stream reset")
	}
	return status.Error(f.code, "scripted failure")
}

// talkDesc mirrors rawstream.EchoServiceDesc with a service time per
// frame, and adds the server-streaming Feed. Frames use the grpcstream adapter's raw codec.
func (s *Server) talkDesc() *grpc.ServiceDesc {
	d := rawstream.EchoServiceDesc
	d.Streams = []grpc.StreamDesc{{
		StreamName:    "Feed",
		ServerStreams: true,
		Handler:       s.feedStream,
	}, {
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
				o, err := s.work(stream.Context(), EPGRPCTalk)
				if rejected(err) {
					s.stats.Observe(EPGRPCTalk, Observation{Service: time.Since(start) - o.queued, Queue: o.queued, Total: time.Since(start), Rejected: true, Unanswered: true, Kind: "rejected", In: len(frame)})
					return status.Error(codes.ResourceExhausted, "over capacity")
				}
				if err != nil {
					s.cancelled(EPGRPCTalk, start, start, o.queued, len(frame))
					return status.FromContextError(err).Err()
				}
				if o.fail != nil && o.fail.kind != "reset" {
					s.stats.Observe(EPGRPCTalk, Observation{Service: time.Since(start) - o.queued, Queue: o.queued, Total: time.Since(start), Failed: true, Unanswered: true, Kind: o.fail.key, Stall: o.stall, In: len(frame)})
					return grpcFailure(stream.Context(), o.fail)
				}
				service := time.Since(start) - o.queued
				if err := stream.SendMsg(&frame); err != nil {
					// Read and served, but the client went away before
					// the answer.
					s.cancelled(EPGRPCTalk, start, start, o.queued, len(frame))
					return err
				}
				if o.fail != nil {
					// reset: the frame is answered, then the stream fails
					// mid-conversation.
					s.stats.Observe(EPGRPCTalk, Observation{Service: service, Queue: o.queued, Total: time.Since(start), Failed: true, Kind: o.fail.key, Stall: o.stall, In: len(frame), Out: len(frame)})
					return grpcFailure(stream.Context(), o.fail)
				}
				s.stats.Observe(EPGRPCTalk, Observation{Service: service, Queue: o.queued, Total: time.Since(start), Stall: o.stall, In: len(frame), Out: len(frame)})
			}
		},
	}}
	return &d
}

func (s *Server) newGRPC() *grpc.Server {
	opts, conns := grpcOptions(s.cfg.GRPC)
	s.grpcConns = conns
	if s.grpcTLS != nil {
		opts = append(opts, grpc.Creds(credentials.NewTLS(s.grpcTLS.Clone())))
	}
	g := grpc.NewServer(opts...)
	refserverv1.RegisterEchoServiceServer(g, &echoGRPC{s: s})
	// A nil implementation skips the handler type check: talkDesc's handler
	// needs none.
	g.RegisterService(s.talkDesc(), nil)
	reflection.Register(g)
	return g
}
