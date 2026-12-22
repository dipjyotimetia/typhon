package mockserver

import (
	"context"
	"crypto/tls"
	"errors"
	"maps"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"github.com/dipjyotimetia/typhon/internal/admission"
)

// Server runs every mocked protocol whose listen address is set.
type Server struct {
	cfg   Config
	beh   *behaviour
	stats *Stats
	// bodies are each endpoint's canned error bodies.
	bodies map[string]cannedBodies

	// Bound addresses, set by Start (port 0 resolved).
	HTTPAddr     string
	HTTPSAddr    string
	GRPCAddr     string
	PubSubAddr   string
	TemporalAddr string
	// TLSDir holds the generated ca.pem, server.pem and server-key.pem
	// (empty when TLS is off or the config names its own certificate).
	TLSDir string
	// tmpDir is TLSDir when the server made it, to remove on Close.
	tmpDir string

	pubsub *pubsubState
	// auth mints and checks expiring tokens (nil without the section).
	auth     *authState
	temporal *temporalState
	// conns counts the shop HTTP listener's connections (nil until Start).
	conns *connTracker
	// httpsConns and tlsStats count the HTTPS listener (nil without it).
	httpsConns *connTracker
	tlsStats   *tlsStats
	// grpcTLS is the gRPC listener's TLS config (nil for cleartext).
	grpcTLS *tls.Config
	// ws counts WebSocket sessions.
	ws *wsTracker
	// grpcConns counts gRPC connections when the grpc section is set.
	grpcConns *grpcConns
	// gzip compresses the shop's answers (nil without http.gzip).
	gzip *gzipper
	// feeds draws and counts the gRPC Feed streams.
	feeds *feedState
	// catalog draws product descriptions; nil keeps the fixed text.
	catalog *catalog
	// clock is the timeline pauses, bursts and warm-up run on; reset
	// replaces it.
	clock atomic.Pointer[timeline]

	httpSrvs []*http.Server
	grpcSrv  *grpc.Server
	wg       sync.WaitGroup
	once     sync.Once
	// done is closed by Close, ending Start's watcher of its context.
	done chan struct{}
}

// New builds a server from a validated config.
func New(cfg Config) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	// Endpoints left out of a hand-built config behave as the defaults.
	def := DefaultConfig()
	eps := make(map[string]Endpoint, len(def.Endpoints))
	maps.Copy(eps, def.Endpoints)
	maps.Copy(eps, cfg.Endpoints)
	cfg.Endpoints = eps
	if cfg.QueueLimit == 0 {
		cfg.QueueLimit = def.QueueLimit
	}
	s := &Server{
		cfg:    cfg,
		beh:    newBehaviour(cfg),
		stats:  newStats(),
		bodies: newCannedBodies(),
		pubsub: newPubSub(cfg.Subscriptions, cfg.QueueLimit),
		done:   make(chan struct{}),
	}
	s.ws = newWSTracker(cfg.WS, s.beh.seed)
	s.auth = newAuth(cfg.Auth, s.beh.seed)
	s.feeds = newFeedState(cfg.GRPC, s.beh.seed)
	s.gzip = newGzipper(cfg.HTTP)
	s.pubsub.atLeastOnce(cfg.PubSubDelivery, s.beh.seed)
	s.temporal = newTemporal(cfg.Workflows, s.beh.seed)
	if cfg.Payload != nil {
		s.catalog = newCatalog(s.beh.seed, *cfg.Payload)
	}
	s.clock.Store(newTimeline(cfg, s.beh.seed))
	return s, nil
}

// Reset clears the server's record and restarts its clock: warm-up runs
// again and the pause and burst schedules are redrawn from the seed.
func (s *Server) Reset() {
	s.stats.Reset()
	s.clock.Store(newTimeline(s.cfg, s.beh.seed))
	if s.conns != nil {
		s.conns.reset()
	}
	if s.httpsConns != nil {
		s.httpsConns.reset()
		s.tlsStats.reset()
	}
	if s.grpcConns != nil {
		s.grpcConns.reset()
	}
	s.ws.reset()
	s.pubsub.reset()
	if s.auth != nil {
		s.auth.reset()
	}
	s.feeds.reset()
	s.temporal.reset()
}

// Snapshot is the server's record: /mock/stats.
func (s *Server) Snapshot() Snapshot {
	snap := s.stats.Snapshot()
	snap.Events = s.clock.Load().events()
	if s.HTTPAddr != "" || s.HTTPSAddr != "" {
		snap.WS = s.ws.snapshot()
	}
	if s.auth != nil {
		snap.Auth = s.auth.snapshot()
	}
	if s.GRPCAddr != "" {
		snap.Feeds = s.feeds.snapshot()
	}
	if s.TemporalAddr != "" && s.temporal.runs != nil {
		snap.Workflows = s.temporal.snapshot()
	}
	if s.PubSubAddr != "" {
		snap.Subscriptions = s.pubsub.snapshot()
	}
	if s.conns != nil || s.grpcConns != nil || s.httpsConns != nil {
		snap.Connections = &Connections{}
	}
	if s.conns != nil {
		snap.Connections.HTTP = s.conns.snapshot()
	}
	if s.grpcConns != nil {
		snap.Connections.GRPC = s.grpcConns.snapshot()
	}
	if s.httpsConns != nil {
		snap.Connections.HTTPS = s.tlsStats.snapshot(s.httpsConns)
	}
	return snap
}

// Stats is the server-side record of every request.
func (s *Server) Stats() *Stats { return s.stats }

// Config is the effective configuration.
func (s *Server) Config() Config { return s.cfg }

// Start listens on every configured address and serves until Close or ctx
// ends.
func (s *Server) Start(ctx context.Context) error {
	s.clock.Store(newTimeline(s.cfg, s.beh.seed))
	type listener struct {
		addr *string
		h    http.Handler
	}
	// The data plane must keep up with the load generator: no per-request
	// logging, and idle keep-alive connections are kept two minutes.
	var lns []net.Listener
	fail := func(err error) error {
		for _, l := range lns {
			_ = l.Close()
		}
		s.removeTmpDir()
		return err
	}
	httpOnes := []listener{
		{&s.HTTPAddr, s.httpRoutes()},
		{&s.PubSubAddr, s.pubsubRoutes()},
		{&s.TemporalAddr, s.temporalRoutes()},
	}
	addrs := []string{s.cfg.Listen.HTTP, s.cfg.Listen.PubSub, s.cfg.Listen.Temporal}
	var serve []func()
	for i, l := range httpOnes {
		if addrs[i] == "" {
			continue
		}
		ln, err := net.Listen("tcp", addrs[i])
		if err != nil {
			return fail(err)
		}
		lns = append(lns, ln)
		*l.addr = ln.Addr().String()
		hs := &http.Server{Handler: l.h, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
		if i == 0 {
			// The shop listener: its connections are counted, and the
			// http section shapes them.
			if c := s.cfg.HTTP; c != nil && c.IdleTimeout > 0 {
				hs.IdleTimeout = c.IdleTimeout.d()
			}
			s.conns = newConnTracker(s.cfg.HTTP, hs.IdleTimeout)
			ln = &trackedListener{Listener: ln, t: s.conns}
			hs.ConnState = connState
			if c := s.cfg.HTTP; c != nil && c.MaxRequestsPerConn > 0 {
				hs.ConnContext = connContext
				hs.Handler = limitRequests(hs.Handler, int64(c.MaxRequestsPerConn))
			}
		}
		s.httpSrvs = append(s.httpSrvs, hs)
		serve = append(serve, func() { _ = hs.Serve(ln) })
	}
	var base *tls.Config
	if s.cfg.Listen.HTTPS != "" || (s.cfg.TLS != nil && s.cfg.TLS.GRPC && s.cfg.Listen.GRPC != "") {
		var err error
		if base, s.TLSDir, err = serverTLS(s.cfg.TLS); err != nil {
			return fail(err)
		}
		if s.cfg.TLS == nil || s.cfg.TLS.Dir == "" {
			s.tmpDir = s.TLSDir
		}
		if s.TLSDir != "" {
			// /mock/config shows where the CA is.
			t := TLSConf{}
			if s.cfg.TLS != nil {
				t = *s.cfg.TLS
			}
			t.Dir = s.TLSDir
			s.cfg.TLS = &t
		}
	}
	if s.cfg.Listen.HTTPS != "" {
		ln, err := net.Listen("tcp", s.cfg.Listen.HTTPS)
		if err != nil {
			return fail(err)
		}
		lns = append(lns, ln)
		s.HTTPSAddr = ln.Addr().String()
		hs := s.newHTTPSServer(base)
		tln := &trackedListener{Listener: ln, t: s.httpsConns}
		s.httpSrvs = append(s.httpSrvs, hs)
		serve = append(serve, func() { _ = hs.ServeTLS(tln, "", "") })
	}
	if s.cfg.TLS != nil && s.cfg.TLS.GRPC {
		s.grpcTLS = base
	}
	if s.cfg.Listen.GRPC != "" {
		ln, err := net.Listen("tcp", s.cfg.Listen.GRPC)
		if err != nil {
			return fail(err)
		}
		lns = append(lns, ln)
		s.GRPCAddr = ln.Addr().String()
		s.grpcSrv = s.newGRPC()
		serve = append(serve, func() { _ = s.grpcSrv.Serve(ln) })
	}
	for _, f := range serve {
		s.wg.Go(f)
	}
	go func() {
		select {
		case <-ctx.Done():
			_ = s.Close()
		case <-s.done:
		}
	}()
	return nil
}

// Close stops every listener, giving requests in flight up to 5s.
func (s *Server) Close() error {
	s.once.Do(func() {
		close(s.done)
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, hs := range s.httpSrvs {
			_ = hs.Shutdown(shCtx)
		}
		if s.grpcSrv != nil {
			done := make(chan struct{})
			go func() { s.grpcSrv.GracefulStop(); close(done) }()
			select {
			case <-done:
			case <-shCtx.Done():
				s.grpcSrv.Stop()
			}
		}
		s.removeTmpDir()
	})
	s.wg.Wait()
	return nil
}

func (s *Server) removeTmpDir() {
	if s.tmpDir != "" {
		_ = os.RemoveAll(s.tmpDir)
	}
}

// outcome is what work decided for one request.
type outcome struct {
	// fail is the scripted error to answer with, nil for none.
	fail *failure
	// queued is the wait for a worker, which the caller leaves out of the
	// service time.
	queued time.Duration
	// stall is the part of the service time spent waiting out pauses.
	stall time.Duration
}

// kind is the errorsByKind key of the scripted error, if any.
func (o outcome) kind() string {
	if o.fail == nil {
		return ""
	}
	return o.fail.key
}

// work sleeps endpoint ep's drawn service time and reports whether the
// request is a scripted error. When ep has a capacity it first waits for a
// worker, and holds it while it sleeps. The service time is scaled by the
// warm-up and the capacity's contention, replaced by a slow failure's
// after, and stretched by pauses: a request that starts or would end inside one waits for it to end. A hang
// holds the request for its time instead, or until ctx ends, and returns
// without error: the caller ends it without an answer. err is
// admission.ErrRejected when the capacity turned the request away, or
// ctx's error when ctx ended first.
func (s *Server) work(ctx context.Context, ep string) (o outcome, err error) {
	lim := s.beh.limits[ep]
	var util float64
	if lim != nil {
		o.queued, err = lim.Acquire(ctx)
		if err != nil {
			return o, err
		}
		defer lim.Release()
		util = float64(lim.InService()) / float64(s.beh.eps[ep].Capacity.Workers)
	}
	tl := s.clock.Load()
	el := tl.elapsed()
	factor := 1.0
	if len(tl.bursts) > 0 {
		factor = tl.burstFactor(ep, el)
	}
	d, fail := s.beh.drawFailure(ep, factor)
	o.fail = fail
	if fail != nil && fail.kind == "hang" {
		_ = sleep(ctx, fail.hold)
		return o, nil
	}
	if fail != nil && fail.after > 0 {
		d = fail.after
	} else {
		d = tl.warm(d, el)
	}
	if lim != nil {
		var extra time.Duration
		if k := s.beh.eps[ep].Capacity.Contention; k != nil && d > 0 && (fail == nil || fail.after == 0) {
			stretched := scale(d, k.stretch(util))
			extra, d = stretched-d, stretched
		}
		s.stats.utilised(ep, util, extra)
	}
	if tl.pauses != nil {
		if p := tl.pausedUntil(el); p > 0 {
			if err := sleep(ctx, p); err != nil {
				return o, err
			}
			o.stall += p
		}
	}
	if err := sleep(ctx, d); err != nil {
		return o, err
	}
	if tl.pauses != nil {
		if p := tl.pausedUntil(tl.elapsed()); p > 0 {
			if err := sleep(ctx, p); err != nil {
				return o, err
			}
			o.stall += p
		}
	}
	return o, nil
}

// sleep waits d, or until ctx ends.
func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// cancelled records a request ep could not answer because its client
// went away (ctx ended) while it waited for a worker or was served, so
// the server's count agrees with what the client sent. start is when the
// work began (queueing included), entry when the handler was entered.
func (s *Server) cancelled(ep string, entry, start time.Time, queued time.Duration, in int) {
	s.stats.Observe(ep, Observation{Service: time.Since(start) - queued, Queue: queued, Total: time.Since(entry), Cancelled: true, In: in})
}

// rejected reports whether err is a capacity rejection.
func rejected(err error) bool { return errors.Is(err, admission.ErrRejected) }
