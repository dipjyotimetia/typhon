package mockserver

import (
	"context"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/stats"
)

// grpcConns counts the gRPC server's transport connections. It is a
// stats.Handler that ignores everything but connections.
type grpcConns struct {
	accepted, active, peak, closed atomic.Int64
}

func (g *grpcConns) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }
func (g *grpcConns) HandleRPC(context.Context, stats.RPCStats)                       {}
func (g *grpcConns) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (g *grpcConns) HandleConn(_ context.Context, st stats.ConnStats) {
	switch st.(type) {
	case *stats.ConnBegin:
		g.accepted.Add(1)
		n := g.active.Add(1)
		for {
			p := g.peak.Load()
			if n <= p || g.peak.CompareAndSwap(p, n) {
				return
			}
		}
	case *stats.ConnEnd:
		g.active.Add(-1)
		g.closed.Add(1)
	}
}

func (g *grpcConns) reset() {
	g.accepted.Store(0)
	g.closed.Store(0)
	g.peak.Store(g.active.Load())
}

func (g *grpcConns) snapshot() *GRPCConnStats {
	return &GRPCConnStats{Accepted: g.accepted.Load(), Active: g.active.Load(), Peak: g.peak.Load(), Closed: g.closed.Load()}
}

// grpcOptions are the server options of the grpc section, and the
// connection counter they install. Without the section there are none,
// and the server runs on the library's defaults as before.
func grpcOptions(c *GRPCConn) ([]grpc.ServerOption, *grpcConns) {
	if c == nil {
		return nil, nil
	}
	g := &grpcConns{}
	opts := []grpc.ServerOption{grpc.StatsHandler(g)}
	if c.MaxConcurrentStreams > 0 {
		opts = append(opts, grpc.MaxConcurrentStreams(c.MaxConcurrentStreams))
	}
	if c.MaxConnectionAge > 0 || c.MaxConnectionAgeGrace > 0 {
		opts = append(opts, grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionAge:      c.MaxConnectionAge.d(),
			MaxConnectionAgeGrace: c.MaxConnectionAgeGrace.d(),
		}))
	}
	if c.KeepaliveMinTime > 0 {
		opts = append(opts, grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             c.KeepaliveMinTime.d(),
			PermitWithoutStream: true,
		}))
	}
	return opts, g
}
