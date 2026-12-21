package adaptersdk

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"time"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// defaultStatsInterval is how often an Execute stream reports AdapterStats.
const defaultStatsInterval = time.Second

// defaultShutdownGrace bounds how long Serve waits for RPCs in flight once
// its context ends. Execute streams end as soon as the context does; this
// is the backstop for handlers that ignore their context.
const defaultShutdownGrace = 5 * time.Second

// serveConfig holds what ServeOptions set.
type serveConfig struct {
	grpcOpts      []grpc.ServerOption
	shutdownGrace time.Duration
	statsInterval time.Duration
}

func newServeConfig(opts []ServeOption) serveConfig {
	c := serveConfig{
		shutdownGrace: defaultShutdownGrace,
		statsInterval: defaultStatsInterval,
	}
	for _, o := range opts {
		if o != nil {
			o(&c)
		}
	}
	return c
}

// ServeOption configures Serve and NewServer.
type ServeOption func(*serveConfig)

// WithGRPCServerOptions adds options to the grpc.Server that Serve creates,
// such as TLS credentials, interceptors or message size limits. NewServer
// ignores it: its host owns the grpc.Server.
func WithGRPCServerOptions(o ...grpc.ServerOption) ServeOption {
	return func(c *serveConfig) {
		c.grpcOpts = append(c.grpcOpts, o...)
	}
}

// WithShutdownGrace sets how long Serve waits, once its context ends, for
// RPCs still running before it cuts them off. The default is 5 seconds; a
// value of zero or less keeps the default. NewServer ignores it.
func WithShutdownGrace(d time.Duration) ServeOption {
	return func(c *serveConfig) {
		if d > 0 {
			c.shutdownGrace = d
		}
	}
}

// withStatsInterval sets how often an Execute stream reports AdapterStats.
// Unexported: only tests shorten it.
func withStatsInterval(d time.Duration) ServeOption {
	return func(c *serveConfig) {
		if d > 0 {
			c.statsInterval = d
		}
	}
}

// Handler implements one adapter operation at a time.
// Stream framing, credits, and cancellation stay inside Serve.
//
// Describe returns the descriptor itself; Serve wraps it in a
// DescribeResponse. Prepare refuses a configuration by returning an error:
// a gRPC status error is sent as it is, and any other error is sent as
// FAILED_PRECONDITION with the error's text. Execute should set
// Outcome.Status; one left OUTCOME_STATUS_UNSPECIFIED becomes OK when the
// error is nil and ERROR otherwise (see Serve).
type Handler interface {
	Describe(context.Context) (*adapterv1.AdapterDescriptor, error)
	Validate(context.Context, *adapterv1.ValidateRequest) (*adapterv1.ValidateResponse, error)
	Prepare(context.Context, *adapterv1.PrepareRequest) (*adapterv1.PrepareResponse, error)
	Execute(context.Context, *adapterv1.Operation) (*adapterv1.Outcome, error)
	Shutdown(context.Context, *adapterv1.ShutdownRequest) (*adapterv1.ShutdownResponse, error)
}

// Subscriber is implemented by a Handler with Subscribe-shaped kinds (such
// as a Kafka consume). Serve routes the Subscribe RPC to it; without it,
// Subscribe answers Unimplemented.
type Subscriber interface {
	Subscribe(*adapterv1.SubscribeRequest, grpc.ServerStreamingServer[adapterv1.SubscribeResponse]) error
}

// NewServer returns h as a typhon.adapter.v1 AdapterService server, for a host that registers it
// on a grpc.Server of its own instead of calling Serve. It runs the same
// Execute loop as Serve, but its streams end only when their client or the
// grpc.Server ends them, and Handler.Shutdown runs only on the Shutdown RPC.
//
// Options that configure the grpc.Server or its shutdown (WithGRPCServerOptions,
// WithShutdownGrace) have no effect here.
func NewServer(h Handler, opts ...ServeOption) adapterv1.AdapterServiceServer {
	c := newServeConfig(opts)
	return &adapterSvc{h: h, statsInterval: c.statsInterval}
}

// Serve registers a typhon.adapter.v1 AdapterService server on lis and blocks until ctx is
// cancelled or lis is closed. Cancelling ctx ends open Execute streams and
// cancels their operations; RPCs still running after a short grace are cut
// off. Handler.Shutdown is called once before Serve returns.
func Serve(ctx context.Context, lis net.Listener, h Handler, opts ...ServeOption) error {
	if ctx == nil {
		return errors.New("adaptersdk: nil context")
	}
	if lis == nil {
		return errors.New("adaptersdk: nil listener")
	}
	if h == nil {
		return errors.New("adaptersdk: nil handler")
	}
	c := newServeConfig(opts)

	gs := grpc.NewServer(c.grpcOpts...)
	adapterv1.RegisterAdapterServiceServer(gs, &adapterSvc{h: h, life: ctx.Done(), statsInterval: c.statsInterval})

	errCh := make(chan error, 1)
	go func() {
		errCh <- gs.Serve(lis)
	}()

	var serveErr error
	select {
	case <-ctx.Done():
		force := time.AfterFunc(c.shutdownGrace, gs.Stop)
		gs.GracefulStop()
		force.Stop()
		<-errCh
		serveErr = ctx.Err()
	case serveErr = <-errCh:
		gs.Stop()
	}

	// ctx may already be done; Shutdown still gets to run.
	_, shutErr := h.Shutdown(context.WithoutCancel(ctx), &adapterv1.ShutdownRequest{})
	if serveErr != nil && shutErr != nil {
		return fmt.Errorf("%w; shutdown: %w", serveErr, shutErr)
	}
	if serveErr != nil {
		return serveErr
	}
	return shutErr
}

type adapterSvc struct {
	adapterv1.UnimplementedAdapterServiceServer
	h Handler
	// life closes when Serve's context ends; nil (never) for NewServer.
	life <-chan struct{}
	// statsInterval is how often an Execute stream reports AdapterStats;
	// zero means defaultStatsInterval.
	statsInterval time.Duration
}

func (a *adapterSvc) Describe(ctx context.Context, _ *adapterv1.DescribeRequest) (*adapterv1.DescribeResponse, error) {
	d, err := a.h.Describe(ctx)
	if err != nil {
		return nil, err
	}
	return &adapterv1.DescribeResponse{Adapter: d}, nil
}

func (a *adapterSvc) Validate(ctx context.Context, req *adapterv1.ValidateRequest) (*adapterv1.ValidateResponse, error) {
	return a.h.Validate(ctx, req)
}

func (a *adapterSvc) Prepare(ctx context.Context, req *adapterv1.PrepareRequest) (*adapterv1.PrepareResponse, error) {
	resp, err := a.h.Prepare(ctx, req)
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if resp == nil {
		resp = &adapterv1.PrepareResponse{}
	}
	return resp, nil
}

func (a *adapterSvc) Shutdown(ctx context.Context, req *adapterv1.ShutdownRequest) (*adapterv1.ShutdownResponse, error) {
	return a.h.Shutdown(ctx, req)
}

func (a *adapterSvc) Subscribe(req *adapterv1.SubscribeRequest, stream grpc.ServerStreamingServer[adapterv1.SubscribeResponse]) error {
	if sub, ok := a.h.(Subscriber); ok {
		return sub.Subscribe(req, stream)
	}
	return status.Error(codes.Unimplemented, "subscribe is not implemented")
}

func (a *adapterSvc) ManageSessions(stream grpc.BidiStreamingServer[adapterv1.ManageSessionsRequest, adapterv1.ManageSessionsResponse]) error {
	for {
		cmd, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		switch c := cmd.GetCommand().(type) {
		case *adapterv1.ManageSessionsRequest_Open:
			key := ""
			if c.Open != nil {
				key = c.Open.GetSessionKey()
			}
			if err := stream.Send(&adapterv1.ManageSessionsResponse{Event: &adapterv1.ManageSessionsResponse_Ready{
				Ready: &adapterv1.SessionReady{SessionKey: key},
			}}); err != nil {
				return err
			}
		case *adapterv1.ManageSessionsRequest_Ping:
			if err := stream.Send(&adapterv1.ManageSessionsResponse{Event: &adapterv1.ManageSessionsResponse_Pong{
				Pong: &adapterv1.SessionPong{PingSendTimeUnixNano: c.Ping.GetSendTimeUnixNano()},
			}}); err != nil {
				return err
			}
		case *adapterv1.ManageSessionsRequest_Close:
			return nil
		}
	}
}

func (a *adapterSvc) Execute(stream grpc.BidiStreamingServer[adapterv1.ExecuteRequest, adapterv1.ExecuteResponse]) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	st := &execLoop{
		ctx:    ctx,
		h:      a.h,
		stream: stream,
		active: make(map[uint64]context.CancelFunc),
		queued: make(map[uint64]*adapterv1.Operation),
	}

	frames := make(chan *adapterv1.ExecuteRequest, 64)
	var recvErr error
	go func() {
		defer close(frames)
		for {
			frame, err := stream.Recv()
			if err != nil {
				if !errors.Is(err, io.EOF) {
					recvErr = err
				}
				cancel()
				return
			}
			select {
			case frames <- frame:
			case <-ctx.Done():
				return
			}
		}
	}()

	// The stats sender is joined before Execute returns: grpc-go forbids
	// Send once the handler has returned.
	var statsWG sync.WaitGroup
	statsCtx, statsStop := context.WithCancel(ctx)
	defer statsStop()
	statsWG.Go(func() {
		interval := a.statsInterval
		if interval <= 0 {
			interval = defaultStatsInterval
		}
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-statsCtx.Done():
				return
			case <-t.C:
				if err := st.sendStats(); err != nil {
					return
				}
			}
		}
	})

	stopping := false
loop:
	for {
		var frame *adapterv1.ExecuteRequest
		select {
		case f, ok := <-frames:
			if !ok {
				break loop
			}
			frame = f
		case <-a.life:
			// Serve is stopping: end the stream and cancel its ops
			// rather than wait for the host to close it.
			stopping = true
			cancel()
			break loop
		}
		if frame == nil {
			continue
		}
		switch f := frame.GetFrame().(type) {
		case *adapterv1.ExecuteRequest_Credit:
			st.addCredit(f.Credit)
		case *adapterv1.ExecuteRequest_Cancel:
			st.applyCancel(f.Cancel)
		case *adapterv1.ExecuteRequest_Operation:
			st.enqueue(f.Operation)
		}
	}
	statsStop()
	st.wg.Wait()
	statsWG.Wait()
	if stopping {
		// The reader may still be running, so recvErr is not read here.
		return status.Error(codes.Unavailable, "adapter is shutting down")
	}
	return recvErr
}

type execLoop struct {
	ctx    context.Context
	h      Handler
	stream grpc.BidiStreamingServer[adapterv1.ExecuteRequest, adapterv1.ExecuteResponse]

	sendMu sync.Mutex

	mu      sync.Mutex
	credits uint32
	// refund counts queued ops answered CANCELLED by applyCancel. They
	// never took a credit, but the host returns one credit for every
	// outcome, so the next refund credits received are absorbed.
	refund     uint32
	inFlight   uint32
	queueDepth uint32
	errors     uint64
	active     map[uint64]context.CancelFunc
	// pending is the queue of ops waiting for a credit, in arrival order.
	// queued indexes the ones still waiting by op_id: a cancel removes an
	// op from queued only, and drain skips queue entries no longer in it,
	// so cancelling one op costs a map lookup, not a walk of the queue.
	// Op ids are unique on a stream (Operation.op_id).
	pending []*adapterv1.Operation
	queued  map[uint64]*adapterv1.Operation
	wg      sync.WaitGroup
}

func (st *execLoop) send(frame *adapterv1.ExecuteResponse) error {
	st.sendMu.Lock()
	defer st.sendMu.Unlock()
	return st.stream.Send(frame)
}

func (st *execLoop) sendStats() error {
	st.mu.Lock()
	stats := &adapterv1.AdapterStats{
		QueueDepth:    st.queueDepth,
		InFlightCount: st.inFlight,
		ErrorCount:    st.errors,
	}
	st.mu.Unlock()
	return st.send(&adapterv1.ExecuteResponse{Frame: &adapterv1.ExecuteResponse_Stats{Stats: stats}})
}

func (st *execLoop) addCredit(c *adapterv1.Credit) {
	st.mu.Lock()
	if c != nil {
		n := c.GetOpCount()
		k := min(n, st.refund)
		st.refund -= k
		st.credits += n - k
	}
	st.mu.Unlock()
	st.drain()
}

func (st *execLoop) enqueue(op *adapterv1.Operation) {
	if op == nil {
		return
	}
	st.mu.Lock()
	st.pending = append(st.pending, op)
	st.queued[op.GetOpId()] = op
	st.queueDepth = uint32(len(st.queued))
	st.mu.Unlock()
	st.drain()
}

func (st *execLoop) drain() {
	for {
		st.mu.Lock()
		// Drop cancelled entries from the head of the queue.
		for len(st.pending) > 0 && st.queued[st.pending[0].GetOpId()] != st.pending[0] {
			st.pending[0] = nil
			st.pending = st.pending[1:]
		}
		if len(st.pending) == 0 {
			// Let the backing array go once the queue is empty.
			st.pending = nil
		}
		if st.credits == 0 || len(st.pending) == 0 {
			st.queueDepth = uint32(len(st.queued))
			st.mu.Unlock()
			return
		}
		op := st.pending[0]
		st.pending[0] = nil
		st.pending = st.pending[1:]
		delete(st.queued, op.GetOpId())
		st.credits--
		st.queueDepth = uint32(len(st.queued))
		opCtx, opCancel := opContext(st.ctx, op.GetDeadlineUnixNano())
		st.active[op.GetOpId()] = opCancel
		st.inFlight++
		st.mu.Unlock()

		st.wg.Go(func() { st.run(opCtx, opCancel, op) })
	}
}

func (st *execLoop) run(opCtx context.Context, opCancel context.CancelFunc, op *adapterv1.Operation) {
	dispatched := MonoNano()
	var outcome *adapterv1.Outcome
	if PastDeadline(op.GetDeadlineUnixNano()) {
		// It waited for credit past its deadline: answer without running.
		outcome = materialize(op, dispatched, dispatched, nil, context.DeadlineExceeded)
	} else {
		out, err := st.h.Execute(opCtx, op)
		completed := max(MonoNano(), dispatched)
		outcome = materialize(op, dispatched, completed, out, err)
	}

	st.mu.Lock()
	delete(st.active, op.GetOpId())
	if st.inFlight > 0 {
		st.inFlight--
	}
	if outcome.GetStatus() != adapterv1.OutcomeStatus_OUTCOME_STATUS_OK {
		st.errors++
	}
	st.mu.Unlock()
	opCancel()
	_ = st.send(&adapterv1.ExecuteResponse{Frame: &adapterv1.ExecuteResponse_Outcome{Outcome: outcome}})
}

// applyCancel cancels the ops a Cancel frame targets: a running op's
// context, and a queued op is answered CANCELLED without running. A single
// op_id (what the host sends when it gives up on one op) is a map lookup;
// up_to_op_id walks the running and queued ops.
func (st *execLoop) applyCancel(c *adapterv1.Cancel) {
	if c == nil {
		return
	}
	var dropped []*adapterv1.Operation
	st.mu.Lock()
	switch t := c.GetTarget().(type) {
	case *adapterv1.Cancel_OpId:
		if t.OpId == 0 {
			break
		}
		if cancel, ok := st.active[t.OpId]; ok {
			cancel()
		}
		if op, ok := st.queued[t.OpId]; ok {
			delete(st.queued, t.OpId)
			dropped = append(dropped, op)
		}
	default:
		for id, cancel := range st.active {
			if matchCancel(id, c) {
				cancel()
			}
		}
		for id, op := range st.queued {
			if matchCancel(id, c) {
				delete(st.queued, id)
				dropped = append(dropped, op)
			}
		}
		// Answer in queue order, as the queue would have run them.
		slices.SortFunc(dropped, func(a, b *adapterv1.Operation) int { return cmp.Compare(a.GetOpId(), b.GetOpId()) })
	}
	if len(st.pending) > 2*len(st.queued)+64 {
		// Mostly cancelled entries: compact, so a queue stuck behind a
		// live op does not keep every cancelled op's payload. Amortised
		// O(1) per cancel.
		st.compactLocked()
	}
	st.queueDepth = uint32(len(st.queued))
	st.refund += uint32(len(dropped))
	st.mu.Unlock()

	for _, op := range dropped {
		now := MonoNano()
		outcome := materialize(op, now, now, nil, context.Canceled)
		st.mu.Lock()
		st.errors++
		st.mu.Unlock()
		_ = st.send(&adapterv1.ExecuteResponse{Frame: &adapterv1.ExecuteResponse_Outcome{Outcome: outcome}})
	}
}

// compactLocked drops cancelled entries from the queue. st.mu is held.
func (st *execLoop) compactLocked() {
	kept := make([]*adapterv1.Operation, 0, len(st.queued))
	for _, op := range st.pending {
		if st.queued[op.GetOpId()] == op {
			kept = append(kept, op)
		}
	}
	st.pending = kept
}

// matchCancel reports whether id is targeted by a cancel frame.
// Target op_id matches that operation; target up_to_op_id matches every
// id at or below it. A zero value, or no target, matches nothing.
func matchCancel(id uint64, c *adapterv1.Cancel) bool {
	switch t := c.GetTarget().(type) {
	case *adapterv1.Cancel_OpId:
		return t.OpId != 0 && id == t.OpId
	case *adapterv1.Cancel_UpToOpId:
		return t.UpToOpId != 0 && id <= t.UpToOpId
	}
	return false
}

// materialize turns a handler result into an outcome. A nil outcome with a
// nil error becomes ERROR. context.Canceled becomes CANCELLED and
// context.DeadlineExceeded becomes TIMEOUT, whatever status the handler
// set. Any other status the handler set is kept; a status left
// UNSPECIFIED becomes OK when err is nil and ERROR otherwise, so the wire
// always carries an explicit status. Zero phase stamps are filled in.
func materialize(op *adapterv1.Operation, dispatched, completed int64, out *adapterv1.Outcome, err error) *adapterv1.Outcome {
	// UNSPECIFIED means "not forced" here.
	forced := adapterv1.OutcomeStatus_OUTCOME_STATUS_UNSPECIFIED
	switch {
	case errors.Is(err, context.Canceled):
		forced = adapterv1.OutcomeStatus_OUTCOME_STATUS_CANCELLED
	case errors.Is(err, context.DeadlineExceeded):
		forced = adapterv1.OutcomeStatus_OUTCOME_STATUS_TIMEOUT
	}
	if out == nil {
		out = &adapterv1.Outcome{OpId: op.GetOpId(), Status: adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR}
		if forced != adapterv1.OutcomeStatus_OUTCOME_STATUS_UNSPECIFIED {
			out.Status = forced
		}
		if err != nil {
			out.ErrorMessage = err.Error()
		} else {
			out.ErrorMessage = "nil outcome"
		}
	} else {
		if out.OpId == 0 {
			out.OpId = op.GetOpId()
		}
		switch {
		case forced != adapterv1.OutcomeStatus_OUTCOME_STATUS_UNSPECIFIED:
			out.Status = forced
		case out.Status != adapterv1.OutcomeStatus_OUTCOME_STATUS_UNSPECIFIED:
		case err == nil:
			out.Status = adapterv1.OutcomeStatus_OUTCOME_STATUS_OK
		default:
			out.Status = adapterv1.OutcomeStatus_OUTCOME_STATUS_ERROR
		}
		if err != nil && out.ErrorMessage == "" {
			out.ErrorMessage = err.Error()
		}
	}
	if out.DispatchTimeUnixNano == 0 {
		out.DispatchTimeUnixNano = dispatched
	}
	if out.CompleteTimeUnixNano == 0 {
		out.CompleteTimeUnixNano = completed
	}
	if out.FirstByteTimeUnixNano == 0 {
		first := out.DispatchTimeUnixNano
		if out.CompleteTimeUnixNano != 0 && (first == 0 || first > out.CompleteTimeUnixNano) {
			first = out.CompleteTimeUnixNano
		}
		out.FirstByteTimeUnixNano = first
	}
	return out
}

// DeadlineGrace is added to an operation's deadline before the SDK cancels
// it on its own; the host cancels on time and sends a Cancel frame, so this
// is only the backstop for a lost frame or a host that went away.
const DeadlineGrace = time.Second

// unixDeadlineFloor separates wall-clock deadlines (Unix nanoseconds, what
// the engine sends) from small monotonic offsets some tests use, which
// carry no meaning in this process.
const unixDeadlineFloor = int64(1_000_000_000_000_000_000)

// PastDeadline reports whether an operation's deadline (Unix nanoseconds,
// as the host sends it) has passed. Zero, and small values that are not
// wall-clock times, never pass.
func PastDeadline(deadlineUnixNano int64) bool {
	return deadlineUnixNano >= unixDeadlineFloor && time.Now().UnixNano() > deadlineUnixNano
}

// opContext is the context an operation runs under: cancelled by a Cancel
// frame, the stream ending, or its deadline plus DeadlineGrace.
func opContext(parent context.Context, deadlineUnixNano int64) (context.Context, context.CancelFunc) {
	if deadlineUnixNano < unixDeadlineFloor {
		return context.WithCancel(parent)
	}
	return context.WithDeadline(parent, time.Unix(0, deadlineUnixNano).Add(DeadlineGrace))
}
