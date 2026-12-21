package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/internal/logging"
	"github.com/dipjyotimetia/typhon/internal/pbtime"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Compile-time check that Manager serves WorkerControlService.
var _ workerv1.WorkerControlServiceServer = (*Manager)(nil)

var errExpectedFull = errors.New("controller: expected workers already registered")

// Serve answers WorkerControlService on lis until Shutdown or Stop: ConnectRPC
// handlers that also speak gRPC and gRPC-Web, next to the status API,
// Prometheus metrics and the dashboard (see Handler). Plaintext serves
// HTTP/1.1 and h2c; with Options.TLS it serves HTTPS with HTTP/2. Serve
// called after Shutdown or Stop returns nil at once.
func (m *Manager) Serve(lis net.Listener) error {
	return m.serve(lis, m.tlsCfg)
}

// ServePlaintext is Serve in plaintext (HTTP/1.1 and h2c) whatever
// Options.TLS says. `local` serves the loopback listener its own worker
// processes dial with it, next to a TLS listener for remote workers, so
// that Shutdown covers both.
func (m *Manager) ServePlaintext(lis net.Listener) error {
	return m.serve(lis, nil)
}

func (m *Manager) serve(lis net.Listener, tlsCfg *tls.Config) error {
	srv := newControlServer(m.Handler(), tlsCfg)
	m.mu.Lock()
	if m.stopped {
		m.unlock()
		return nil
	}
	if m.servers == nil {
		m.servers = make(map[*http.Server]struct{})
	}
	m.servers[srv] = struct{}{}
	m.unlock()
	err := serveControl(srv, lis)
	m.mu.Lock()
	delete(m.servers, srv)
	m.unlock()
	return err
}

// newControlServer is the HTTP server of a controller listener: HTTP/1.1
// plus h2c in plaintext, or HTTP/1.1 plus HTTP/2 with tlsCfg (cloned).
func newControlServer(h http.Handler, tlsCfg *tls.Config) *http.Server {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	srv := &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		Protocols:         protocols,
		// Ping an HTTP/2 connection that has gone quiet, and drop it when
		// the ping goes unanswered, as the worker's transport does from its
		// side. A worker whose host died leaves a half-open connection that
		// no read would otherwise notice for many minutes, holding its
		// OpenSession goroutines. This applies to h2c and to HTTP/2 over TLS.
		HTTP2: &http.HTTP2Config{
			SendPingTimeout: 10 * time.Second,
			PingTimeout:     5 * time.Second,
		},
	}
	if tlsCfg != nil {
		protocols.SetHTTP2(true)
		srv.TLSConfig = tlsCfg.Clone()
	} else {
		protocols.SetUnencryptedHTTP2(true)
	}
	return srv
}

// serveControl serves srv on lis, over TLS when newControlServer gave it a
// TLS config, until it is shut down; a shutdown returns nil.
func serveControl(srv *http.Server, lis net.Listener) error {
	var err error
	if srv.TLSConfig != nil {
		err = srv.ServeTLS(lis, "", "")
	} else {
		err = srv.Serve(lis)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// beginStop marks the manager stopped, which ends every OpenSession and
// WatchRun (see stopping), and returns the servers to stop.
func (m *Manager) beginStop() []*http.Server {
	m.mu.Lock()
	defer m.unlock()
	if !m.stopped {
		m.stopped = true
		close(m.stopping)
	}
	out := make([]*http.Server, 0, len(m.servers))
	for s := range m.servers {
		out = append(out, s)
	}
	return out
}

// Shutdown stops serving gracefully. Every OpenSession sends the frames still
// queued for its worker (the StopWorker that Finish or Abort queued, say)
// and ends cleanly, every WatchRun ends, the listeners close, and requests
// under way, such as an evidence upload, run to completion. When ctx ends
// first the remaining connections are closed at once and Shutdown returns
// ctx's error. Serve then returns nil.
func (m *Manager) Shutdown(ctx context.Context) error {
	var errs []error
	for _, s := range m.beginStop() {
		if err := s.Shutdown(ctx); err != nil {
			_ = s.Close()
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Stop closes the listeners and every open stream at once, unblocking
// Serve. A frame still queued for a worker, or an upload under way, is
// cut off; Shutdown is the graceful form.
func (m *Manager) Stop() {
	for _, s := range m.beginStop() {
		_ = s.Close()
	}
}

// RegisterWorker checks the worker token, plan digest, and worker limit,
// then grants a lease.
func (m *Manager) RegisterWorker(ctx context.Context, req *workerv1.RegisterWorkerRequest) (*workerv1.RegisterWorkerResponse, error) {
	res, err := m.register(ctx, req)
	if err != nil {
		code, reason := statusReason(err)
		// The worker retries Unavailable, ResourceExhausted and
		// AlreadyExists (a slot not free yet), so those are routine.
		level := slog.LevelWarn
		switch code {
		case codes.ResourceExhausted.String(), codes.AlreadyExists.String():
			level = slog.LevelInfo
		}
		m.event(level, evWorkerRefused, "worker registration refused",
			workerAttr(req.GetWorkerInstanceId()), slog.String("code", code), slog.String("reason", reason))
	}
	return res, err
}

func (m *Manager) register(ctx context.Context, req *workerv1.RegisterWorkerRequest) (*workerv1.RegisterWorkerResponse, error) {
	id, err := m.authorizeCtx(ctx, ActionRegister)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	m.mu.Lock()
	defer m.unlock()
	if len(m.digest) == 0 || m.runID == "" {
		return nil, status.Error(codes.FailedPrecondition, "run is not open")
	}
	if req.GetRunId() != m.runID {
		return nil, status.Error(codes.FailedPrecondition, "unknown run")
	}
	if !bytes.Equal(req.GetPlanContentDigest(), m.digest) {
		return nil, status.Error(codes.FailedPrecondition, "plan digest mismatch")
	}
	if err := m.checkFleetIdentityLocked(req); err != nil {
		return nil, err
	}
	if m.execID != "" {
		if err := m.checkStrictIdentityLocked(req); err != nil {
			return nil, err
		}
	}
	workerID := req.GetWorkerInstanceId()
	join := id.Role == RoleJoin
	if join {
		if err := m.checkJoinLocked(id, workerID); err != nil {
			return nil, err
		}
	}
	if workerID == "" {
		workerID = id.Subject
	}
	if workerID == "" {
		workerID = "worker"
	}
	if err := checkWorkerID(id, workerID); err != nil {
		return nil, err
	}
	now := m.now()
	if m.finishing {
		return nil, status.Error(codes.FailedPrecondition, "run is "+string(PhaseFinalizing))
	}
	if m.phase == PhaseFinalizing || m.phase == PhaseCompleted || m.phase == PhaseAborted || m.phase == PhaseFailed {
		// Nothing left to run: a worker that joins now could only upload an
		// empty bundle that would count as its slot's evidence.
		return nil, status.Error(codes.FailedPrecondition, "run is "+string(m.phase))
	}
	if m.execID != "" && m.startedLocked() {
		// A worker resumes transport with OpenSession, never a fresh grant
		// after the prepared fleet has been committed. The answer starts
		// "run is ", so a spare takes it as the end of its wait.
		return nil, status.Error(codes.FailedPrecondition, "run is started: a strict execution grants no slot after its start; an existing worker reconnects its session")
	}
	if m.noHandoverLocked() {
		// A resumable run (ADR-032) never hands a started slot on, so a
		// restarted controller knows from its journal which worker owns
		// which share of the load.
		return nil, status.Error(codes.FailedPrecondition, "run is started: a resumable run grants no slot after its start; an existing worker reconnects its session")
	}
	if m.execID != "" && m.sealClosedLocked() {
		// The started slot count is fixed; a spare keeps waiting, and
		// learns at the start that it is not needed.
		return nil, status.Error(codes.ResourceExhausted, "the fleet is sealed; no slot is granted before the start")
	}
	var sessionToken string
	if join {
		// A join token names no worker, so whoever holds it chooses the
		// id. Refuse an id whose holder still has a live lease: otherwise
		// one shared token could take over any running worker's slot,
		// fence it out and upload evidence in its name.
		if w := m.workers[workerID]; w != nil && w.bound && !w.evicted && !m.leaseFencedLocked(workerID, now) {
			return nil, status.Error(codes.AlreadyExists, "worker id is held by a live worker")
		}
		id = Identity{Role: RoleWorker, Subject: workerID}
		// The minted token is good for this run only, for the hard end
		// plus a day of slack for the upload; never forever.
		sessionToken = IssueScopedToken(m.secret, RoleWorker, workerID, m.runID, now.Add(m.hardEnd+m.lead+24*time.Hour))
	}
	if err := CheckLimits(m.limits, m.activeCountLocked(now, workerID), 0, 0); err != nil {
		return nil, status.Error(codes.ResourceExhausted, "max workers exceeded")
	}
	// A new worker is only recorded once it holds a slot, so registrations
	// refused for want of one (a shared join token used past the expected
	// count, say) leave nothing behind.
	w := m.workers[workerID]
	fresh := w == nil
	rejoin := !fresh && w.bound && !w.evicted
	if fresh {
		w = &workerState{id: workerID, slot: -1, inbox: newFrameQueue(inboxDepth)}
	}
	if !w.bound && len(m.slots) == 0 && m.otherLiveWorkerLocked(workerID, now) {
		// With no expected worker count there is no sharding: every
		// worker would run the whole plan as shard 0 of 1, and the merged
		// verdict would judge a load nobody planned. One worker only.
		return nil, status.Error(codes.ResourceExhausted, "controller: no expected worker count is set, so only one worker may run; set the worker count (controller --workers N)")
	}
	if !w.bound {
		slot, b, aerr := m.assignLocked(workerID, now)
		if aerr != nil {
			return nil, status.Error(codes.ResourceExhausted, "expected workers already registered")
		}
		w.evicted = false
		w.slot = slot
		w.bind(b)
	}
	if fresh {
		m.workers[workerID] = w
	}
	m.recordFleetIdentityLocked(req)
	w.subject = id.Subject
	if id.Subject != "" {
		m.bySubject[id.Subject] = workerID
	}
	token, exp := m.grantLocked(m.runID, workerID, w.scenario, w.shard, w.count, m.leaseTTL, now)
	w.token = token
	w.preparedFence = 0
	w.expiry = exp
	late := (m.phase == PhaseRunning || m.phase == PhasePaused) && !m.startAt.IsZero()
	m.eventLocked(slog.LevelInfo, evWorkerRegistered, "worker registered",
		workerAttr(workerID),
		slog.Int("slot", w.slot),
		scenariosAttr(w.scenarios),
		slog.Uint64("shard", uint64(w.shard)),
		slog.Uint64("shard_count", uint64(w.count)),
		slog.Uint64("vu_shard", uint64(w.vuShard)),
		slog.Uint64("vu_shard_count", uint64(w.vuCount)),
		slog.Uint64("fence", token),
		logging.Millis("lease_ttl_ms", m.leaseTTL),
		slog.Bool("join", join),
		slog.Bool("rejoin", rejoin),
		slog.Bool("late", late),
		slog.String("engine_version", req.GetEngineVersion()),
	)
	if late {
		// A worker that joins after Start (late, or as a replacement) would
		// otherwise wait forever for a StartScenario that was only queued to
		// workers known at Start time. A paused run pauses it straight away.
		start := m.startFrameLocked(w, m.startAt)
		start.GetScenarioCommand().StateVersion = m.stateVersion
		w.inbox.push(start)
		if m.phase == PhasePaused {
			pause := pauseFrame()
			pause.GetScenarioCommand().StateVersion = m.stateVersion
			w.inbox.push(pause)
		}
	}
	return &workerv1.RegisterWorkerResponse{
		WorkerId:           workerID,
		SessionToken:       sessionToken,
		FencingToken:       token,
		LeaseExpireTime:    pbtime.Timestamp(exp.UnixNano()),
		PrepareBeforeStart: m.execID != "",
		// A strict quorum: prepare only for the sealed binding.
		PrepareOnSeal: m.sealMode(),
		// A resumable run never hands a started slot on, so a worker may
		// keep its load through a controller outage.
		AutonomousUntilHardEnd: m.resume,
		PreparationMaxArrivals: m.budget,
		PreparationDuration:    pbtime.Duration(m.hardEnd),
		Binding: &workerv1.RunBinding{
			RunId:             m.runID,
			PlanContentDigest: append([]byte(nil), m.digest...),
			ShardIndex:        w.shard,
			ShardCount:        w.count,
			ScenarioIndexes:   append([]uint32(nil), w.scenarios...),
			VuShardIndex:      w.vuShard,
			VuShardCount:      w.vuCount,
			DataShardIndex:    w.dataShard,
			DataShardCount:    w.dataCount,
			HeartbeatInterval: pbtime.Duration(m.hbEvery),
			MaxUploadBytes:    uint64(m.maxUploadLocked()),
			SharedUploadDir:   m.sharedUploadDir,
			LiveStepLimit:     uint32(min(m.liveStepsN*liveStepHeadroom, maxLiveStepLimit)),
		},
	}, nil
}

// notePreparedLocked only accepts an acknowledgment from the current
// session for the current grant, after the lease has been renewed.
func (m *Manager) notePreparedLocked(w *workerState, gen, token uint64, hb *workerv1.WorkerHeartbeat) {
	if m.sealMode() && m.sealed == nil {
		// A strict quorum prepares only for the sealed binding.
		return
	}
	if m.execID == "" || m.phase != PhaseValidated || w.sessGen != gen || !w.bound || w.evicted ||
		token == 0 || w.token != token || hb.GetPreparedFencingToken() != token || !hb.GetClockMeasured() {
		return
	}
	w.preparedFence = token
}

// checkFleetIdentityLocked holds every worker to the engine build and data
// digest the first worker to hold a slot reported; a worker that differs
// would merge results from another build or other input files into the
// same verdict. A worker that sends neither is not checked.
// It only checks: recordFleetIdentityLocked pins the identity once a
// registration has succeeded, so a refused caller leaves nothing behind.
func (m *Manager) checkFleetIdentityLocked(req *workerv1.RegisterWorkerRequest) error {
	if v := req.GetEngineVersion(); v != "" && m.fleetVersion != "" && v != m.fleetVersion {
		return status.Error(codes.FailedPrecondition, fmt.Sprintf("engine version %q differs from the fleet's %q", v, m.fleetVersion))
	}
	if d := req.GetDataDigest(); len(d) > 0 && m.fleetData != nil && !bytes.Equal(d, m.fleetData) {
		return status.Error(codes.FailedPrecondition, "data files differ from the fleet's (data digest mismatch)")
	}
	return nil
}

// recordFleetIdentityLocked pins the fleet's engine build and data digest
// from the first registration that is granted a slot. Call it only after
// checkFleetIdentityLocked passed and every refusal check is behind us.
func (m *Manager) recordFleetIdentityLocked(req *workerv1.RegisterWorkerRequest) {
	if v := req.GetEngineVersion(); v != "" && m.fleetVersion == "" {
		m.fleetVersion = v
	}
	if d := req.GetDataDigest(); len(d) > 0 && m.fleetData == nil {
		m.fleetData = append([]byte(nil), d...)
	}
}

// checkJoinLocked validates a join-token registration. A join token is
// scoped to one run, expires, carries the run's nonce, and names no worker:
// the instance id names the worker, and the worker gets its own token. An
// unscoped join token (from an older release) never expires and is refused.
func (m *Manager) checkJoinLocked(id Identity, workerID string) error {
	if id.Run != m.runID || id.Expiry.IsZero() {
		return status.Error(codes.PermissionDenied, ErrUnauthorized.Error())
	}
	if m.joinNonce != "" && subtle.ConstantTimeCompare([]byte(id.Subject), []byte(m.joinNonce)) != 1 {
		return status.Error(codes.PermissionDenied, ErrUnauthorized.Error())
	}
	if len(m.slots) == 0 {
		// The expected worker count is what caps join registrations.
		return status.Error(codes.FailedPrecondition, "join tokens need an expected worker count (controller --workers N)")
	}
	if workerID == "" {
		return status.Error(codes.InvalidArgument, "join registration needs a worker instance id")
	}
	return nil
}

// OpenSession answers heartbeats and forwards queued scenario commands.
// The worker is the metadata worker-id, or the token subject when that matches
// a registered worker. The session frames carry no worker id.
func (m *Manager) OpenSession(stream workerv1.WorkerControlService_OpenSessionServer) error {
	ctx := stream.Context()
	id, err := m.authorizeCtx(ctx, ActionHeartbeat)
	if err != nil {
		return err
	}
	md, _ := metadata.FromIncomingContext(ctx)
	m.mu.Lock()
	w := m.lookupWorkerLocked(id, md)
	if w == nil {
		m.unlock()
		return status.Error(codes.FailedPrecondition, "unknown worker")
	}
	if err := checkWorkerID(id, w.id); err != nil {
		m.unlock()
		return err
	}
	inbox := w.inbox
	workerID := w.id
	token := w.token
	// A resumable run's slot holder whose lease lapsed during a partition
	// comes back at its fence (see reopenLocked).
	m.reopenLocked(workerID, token, m.now())
	leaseEnd := w.expiry
	// A worker that reconnects while its old stream lingers would otherwise
	// have two streams draining one inbox, each frame reaching only one of
	// them. The newest stream wins; the older one ends.
	supersedes := w.sessCancel != nil
	if supersedes {
		w.sessCancel()
	}
	sctx, cancel := context.WithCancel(ctx)
	w.sessGen++
	gen := w.sessGen
	w.sessCancel = cancel
	m.unlock()
	if supersedes {
		m.event(slog.LevelInfo, evSessionSuperseded, "older session superseded by a new one", workerAttr(workerID), slog.Uint64("session", gen))
	}
	if gen > 1 {
		m.event(slog.LevelInfo, evWorkerReconnected, "worker session reconnected", workerAttr(workerID), slog.Uint64("session", gen))
	} else {
		m.event(slog.LevelDebug, evSessionOpened, "worker session opened", workerAttr(workerID), slog.Uint64("session", gen))
	}
	opened := time.Now()
	var endErr error
	defer func() {
		m.mu.Lock()
		if w.sessGen == gen {
			w.sessCancel = nil
		}
		m.unlock()
		cancel()
		attrs := []slog.Attr{workerAttr(workerID), slog.Uint64("session", gen), sinceMs("duration_ms", opened)}
		if endErr != nil {
			_, reason := statusReason(endErr)
			attrs = append(attrs, slog.String("reason", reason))
		}
		m.event(slog.LevelDebug, evSessionClosed, "worker session closed", attrs...)
	}()
	superseded := func() bool { return sctx.Err() != nil && ctx.Err() == nil }
	// drain sends every queued frame. A frame this stream cannot send goes
	// back to the head of the queue for the next stream, in order.
	drain := func() error {
		for {
			frame, ok := inbox.pop()
			if !ok {
				return nil
			}
			if frame == nil {
				continue
			}
			if sctx.Err() != nil {
				inbox.pushFront(frame)
				if superseded() {
					return status.Error(codes.Aborted, "superseded by a newer session")
				}
				return status.FromContextError(ctx.Err()).Err()
			}
			if err := stream.Send(frame); err != nil {
				inbox.pushFront(frame)
				return err
			}
		}
	}
	if err := drain(); err != nil {
		endErr = err
		return err
	}

	// recv is stamped as the frame comes off the wire, so time spent queued
	// here does not count as clock offset.
	type stampedHeartbeat struct {
		*workerv1.WorkerHeartbeat
		recv time.Time
	}
	hbCh := make(chan stampedHeartbeat, 8)
	errCh := make(chan error, 1)
	go func() {
		for {
			frame, err := stream.Recv()
			if err != nil {
				errCh <- err
				return
			}
			hb := frame.GetHeartbeat()
			if hb == nil {
				continue
			}
			select {
			case hbCh <- stampedHeartbeat{hb, m.now()}:
			default:
			}
		}
	}()

	// The session ends when the worker's lease lapses without a heartbeat.
	// Lease expiry alone ends nothing else: without this a worker that
	// froze, or whose connection went half-open, would keep this stream
	// and its goroutines until the transport noticed. The worker is told
	// Aborted, as for a refused renewal, if it is still there to hear it.
	leaseTimer := time.NewTimer(leaseEnd.Sub(m.now()))
	defer leaseTimer.Stop()
	for {
		// A superseded stream must stop taking frames even when the inbox is
		// also ready, since select picks among ready cases at random.
		if superseded() {
			endErr = status.Error(codes.Aborted, "superseded by a newer session")
			return endErr
		}
		select {
		case <-sctx.Done():
			if ctx.Err() == nil {
				endErr = status.Error(codes.Aborted, "superseded by a newer session")
				return endErr
			}
			endErr = status.FromContextError(ctx.Err()).Err()
			return endErr
		case err := <-errCh:
			if errors.Is(err, io.EOF) {
				return nil
			}
			endErr = err
			return err
		case <-m.stopping:
			// The controller is shutting down: send what is queued for
			// this worker, such as the StopWorker of a finished run, and
			// end the stream cleanly.
			if err := drain(); err != nil {
				endErr = err
				return err
			}
			return nil
		case <-leaseTimer.C:
			now := m.now()
			m.mu.Lock()
			dead := m.leaseDeadLocked(workerID, now)
			next := w.expiry
			m.unlock()
			if !dead {
				// Renewed under another stream or a new registration.
				leaseTimer.Reset(next.Sub(now))
				continue
			}
			endErr = status.Error(codes.Aborted, "lease expired without a heartbeat")
			return endErr
		case hb := <-hbCh:
			now := hb.recv
			m.mu.Lock()
			w.lastHeartbeat = now
			w.inFlight = hb.GetInFlightOpCount()
			w.cpu = hb.GetCpuUtilization()
			if p := hb.GetProgress(); p != nil {
				if lat := p.GetWindowLatency(); lat != nil {
					if !w.evicted {
						m.liveLat.add(lat, now)
					}
					// Kept out of the stored progress: it was counted.
					p.WindowLatency = nil
				}
				if len(p.GetStepLatency()) > 0 || p.GetOmittedStepCount() > 0 {
					if !w.evicted && m.liveStepsN > 0 {
						m.liveSteps.add(p.GetStepLatency(), p.GetOmittedStepCount(), len(m.plan.GetMetrics()), m.liveStepsN*liveStepHeadroom, now)
					}
					p.StepLatency = nil
				}
				w.progress = p
			}
			firstClock := false
			if hb.GetClockMeasured() {
				firstClock = !w.clockMeasured
				w.clockOffset = time.Duration(hb.GetClockOffsetNano())
				w.clockRTT = time.Duration(hb.GetClockRttNano())
				w.clockMeasured = true
			}
			if w.token != token && w.sealedFrom == token {
				// The fleet seal gave this worker a new fencing token
				// while the stream was open under the old one.
				token = w.token
			}
			// The adoption above and the renewal happen in one critical
			// section: a seal applied between them would leave the
			// renewal holding the pre-seal token, which is refused as
			// stale, and a sealed execution cannot be sealed again.
			exp, rerr := m.renewLocked(workerID, token, m.now())
			var ack *workerv1.OpenSessionResponse
			if rerr == nil {
				ack = ackFrame(hb.GetSendTime(), exp.UnixNano(), now.UnixNano())
				m.notePreparedLocked(w, gen, token, hb.WorkerHeartbeat)
				m.desiredStateLocked(w, ack.GetHeartbeatAck())
			}
			m.unlock()
			m.logHeartbeat(workerID, hb.WorkerHeartbeat, firstClock)
			if rerr != nil {
				m.event(slog.LevelWarn, evWorkerFenced, "lease renewal refused; the worker must stop", workerAttr(workerID), slog.String("reason", rerr.Error()))
				endErr = status.Error(codes.Aborted, "lease rejected")
				return endErr
			}
			leaseTimer.Reset(exp.Sub(m.now()))
			if err := stream.Send(ack); err != nil {
				endErr = err
				return err
			}
		case <-inbox.ready:
			if err := drain(); err != nil {
				endErr = err
				return err
			}
		}
	}
}

// logHeartbeat logs a heartbeat at debug and, the first time a worker
// reports a clock measurement, its offset at info (warn when the offset
// is less certain than --max-clock-skew allows).
func (m *Manager) logHeartbeat(workerID string, hb *workerv1.WorkerHeartbeat, firstClock bool) {
	offset := time.Duration(hb.GetClockOffsetNano())
	rtt := time.Duration(hb.GetClockRttNano())
	if firstClock {
		level := slog.LevelInfo
		uncertainty := rtt / 2
		if m.maxSkew > 0 && uncertainty > m.maxSkew {
			level = slog.LevelWarn
		}
		m.event(level, evClockOffset, "worker clock offset measured",
			workerAttr(workerID),
			logging.Millis("offset_ms", offset),
			logging.Millis("rtt_ms", rtt),
			logging.Millis("uncertainty_ms", uncertainty),
			logging.Millis("skew_bound_ms", skewBound(offset, rtt)),
		)
	}
	if !m.debugOn() {
		return
	}
	attrs := []slog.Attr{
		workerAttr(workerID),
		slog.Uint64("in_flight", uint64(hb.GetInFlightOpCount())),
		slog.Float64("cpu", hb.GetCpuUtilization()),
	}
	if hb.GetClockMeasured() {
		attrs = append(attrs, logging.Millis("clock_offset_ms", offset), logging.Millis("clock_rtt_ms", rtt))
	}
	m.event(slog.LevelDebug, evHeartbeat, "worker heartbeat", attrs...)
}

// bundleUpload is an evidence bundle that has reached the controller whole,
// from UploadEvidence's chunks or ImportEvidence's file, with the worker
// and fencing token it was sent under. Its getters read like the request
// messages', so the lease checks take either.
type bundleUpload struct {
	runID    string
	workerID string
	fence    uint64
	body     []byte
}

func (u *bundleUpload) GetRunId() string {
	if u == nil {
		return ""
	}
	return u.runID
}

func (u *bundleUpload) GetWorkerId() string {
	if u == nil {
		return ""
	}
	return u.workerID
}

func (u *bundleUpload) GetFencingToken() uint64 {
	if u == nil {
		return 0
	}
	return u.fence
}

// uploadRef is what the lease checks read from an upload: the run, the
// worker and the fencing token it was sent under.
type uploadRef interface {
	GetRunId() string
	GetWorkerId() string
	GetFencingToken() uint64
}

// ImportEvidence stores the bundle an active worker wrote to the shared
// upload directory and names with a file:// URI. The lease is checked
// before the file is read, so a stale worker's bundle is never read; the
// bundle is then stored as a streamed upload's would be.
func (m *Manager) ImportEvidence(ctx context.Context, req *workerv1.ImportEvidenceRequest) (*workerv1.ImportEvidenceResponse, error) {
	began := time.Now()
	rec, size, err := m.importEvidence(ctx, req)
	m.logUpload(began, req, size, rec, err)
	if err != nil {
		return nil, err
	}
	return &workerv1.ImportEvidenceResponse{Receipt: rec}, nil
}

func (m *Manager) importEvidence(ctx context.Context, req *workerv1.ImportEvidenceRequest) (*workerv1.EvidenceReceipt, int, error) {
	id, err := m.authorizeCtx(ctx, ActionUpload)
	if err != nil {
		return nil, 0, err
	}
	if req == nil {
		return rejected("missing request"), 0, nil
	}
	if err := checkWorkerID(id, req.GetWorkerId()); err != nil {
		return nil, 0, err
	}
	m.mu.Lock()
	reason := m.uploadRejectionLocked(req)
	if m.sharedUploadDir == "" {
		reason = "uri payload rejected"
	}
	m.unlock()
	if reason != "" {
		return rejected(reason), 0, nil
	}
	up, err := m.resolveBundleURI(req)
	if err != nil {
		return nil, 0, err
	}
	rec, err := m.storeBundle(up)
	return rec, len(up.body), err
}

// logUpload records an upload's answer: upload.received or
// upload.refused, with the bundle's size in bytes.
func (m *Manager) logUpload(began time.Time, req uploadRef, size int, res *workerv1.EvidenceReceipt, err error) {
	attrs := []slog.Attr{
		workerAttr(req.GetWorkerId()),
		slog.Int("bytes", size),
		slog.Uint64("fence", req.GetFencingToken()),
	}
	switch {
	case err != nil:
		code, reason := statusReason(err)
		m.event(slog.LevelWarn, evUploadRefused, "evidence upload refused", append(attrs, slog.String("code", code), slog.String("reason", reason))...)
	case !res.GetAccepted():
		m.event(slog.LevelWarn, evUploadRefused, "evidence upload refused", append(attrs, slog.String("reason", res.GetRejectionReason()))...)
	default:
		m.event(slog.LevelInfo, evUploadReceived, "evidence upload received", append(attrs,
			slog.String("sha256", hex.EncodeToString(res.GetStoredBundleSha256())),
			sinceMs("store_ms", began))...)
	}
}

// storeBundle stores a whole bundle up has brought: a strict execution's
// through uploadStrict, a legacy run's after its lease is checked and its
// contents inspected.
func (m *Manager) storeBundle(up *bundleUpload) (*workerv1.EvidenceReceipt, error) {
	if m.execID != "" {
		return m.uploadStrict(up)
	}
	// Check the lease first so a stale worker's bytes are never unzipped,
	// then inspect and write without the lock: a bundle can be hundreds of
	// MiB, and heartbeats, RegisterWorker and status must not wait on it. The
	// lease is checked again before the bundle counts.
	m.mu.Lock()
	runID := m.runID
	evID := m.evidenceID
	maxUp := m.maxUploadLocked()
	if reason := m.uploadRejectionLocked(up); reason != "" {
		m.unlock()
		return rejected(reason), nil
	}
	m.unlock()
	// The transport limit leaves room for the request envelope; the
	// bundle itself is held to the advertised max_upload_bytes.
	if n := len(up.body); n > maxUp {
		return nil, status.Errorf(codes.ResourceExhausted, "controller: evidence bundle is %d bytes, over the %d byte upload limit", n, maxUp)
	}
	body := up.body
	// Inspect before writing so a malformed bundle never replaces a good one on disk.
	ev, ierr := inspectBundleLimits(body, m.bundleLimits)
	if ierr != nil {
		return nil, status.Errorf(codes.InvalidArgument, "controller: evidence: %v", ierr)
	}
	path := m.bundlePath(evID, up.GetWorkerId())
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".upload-*")
	if err != nil {
		return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(body); err != nil {
		_ = tmp.Close()
		return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	if err := tmp.Close(); err != nil {
		return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	if err := os.Chmod(tmp.Name(), 0o644); err != nil {
		return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	return m.commitUpload(up, runID, tmp.Name(), path, ev, sha256.Sum256(body))
}

// commitUpload makes a checked bundle, written to tmpName beside path, the
// worker's stored upload: the lease is checked again, the file renamed
// into place and the bundle counted. sum is the bundle's SHA-256.
func (m *Manager) commitUpload(req uploadRef, runID, tmpName, path string, ev storedEvidence, sum [sha256.Size]byte) (*workerv1.EvidenceReceipt, error) {
	// A resumable legacy run makes the bundle durable before it counts.
	// The sync of a bundle of hundreds of MiB runs before commitMu, so
	// it holds up neither other workers' commits nor Finish.
	if m.legacyJournal() {
		if err := syncUploadFile(tmpName); err != nil {
			return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
		}
	}
	// commitMu orders the commit with Finish (beginFinish takes it) and
	// with another upload's commit. The rename runs without mu, so a slow
	// evidence volume stalls neither heartbeats nor lease renewals: a
	// healthy worker must not be fenced because the disk is slow. The
	// slot is marked committing meanwhile, so it is not failed over.
	m.commitMu.Lock()
	defer m.commitMu.Unlock()
	m.mu.Lock()
	if m.runID != runID {
		m.unlock()
		return rejected("unknown run"), nil
	}
	if reason := m.uploadRejectionLocked(req); reason != "" {
		m.unlock()
		return rejected(reason), nil
	}
	slot := -1
	if w := m.workers[req.GetWorkerId()]; w != nil && w.slot >= 0 && w.slot < len(m.slots) && m.slots[w.slot].holder == w.id {
		slot = w.slot
		m.slots[slot].committing = true
	}
	// A resumable legacy run makes the bundle durable and writes its
	// receipt before it counts, so a resumed controller finds it.
	journaling := m.legacyJournal()
	m.unlock()
	renameErr := renameFile(tmpName, path)
	if renameErr == nil && journaling {
		renameErr = writeUploadReceipt(path, req.GetWorkerId(), req.GetFencingToken(), sum)
	}
	m.mu.Lock()
	defer m.unlock()
	if slot >= 0 {
		m.slots[slot].committing = false
	}
	if renameErr != nil {
		return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", renameErr)
	}
	if m.bundles == nil {
		m.bundles = make(map[string]storedEvidence)
	}
	ev.bundle = path
	m.bundles[req.GetWorkerId()] = ev
	if slot >= 0 && m.slots[slot].holder == req.GetWorkerId() {
		m.slots[slot].uploaded = true
	}
	digest := append([]byte(nil), sum[:]...)
	return &workerv1.EvidenceReceipt{
		Accepted:           true,
		StoredBundleSha256: digest,
	}, nil
}

// syncUploadFile syncs a stored bundle's temp file; a variable so a test
// can see which locks are held while it runs.
var syncUploadFile = syncFile

// uploadRejectionLocked says why req may not store evidence now, or "".
func (m *Manager) uploadRejectionLocked(req uploadRef) string {
	if m.runID != "" && req.GetRunId() != "" && req.GetRunId() != m.runID {
		return "unknown run"
	}
	// Finish is reading the uploads without mu; a write now could change
	// a file under the merge.
	if m.finishing {
		return "run is finalizing"
	}
	// A completed run has published its merged result without this
	// upload; an aborted or failed run is never merged.
	switch m.phase {
	case PhaseCompleted, PhaseAborted, PhaseFailed:
		return "run is " + string(m.phase)
	case PhaseCreated, PhaseValidated:
		// A strict or resumable run keys its receipts by slot, and a
		// seal or quorum start re-numbers the slots: evidence stored
		// before the start would be judged against the wrong slot.
		if m.execID != "" || m.legacyJournal() {
			return "run is not started"
		}
	}
	m.reopenLocked(req.GetWorkerId(), req.GetFencingToken(), m.now())
	return m.leaseRejection(req.GetWorkerId(), req.GetRunId(), req.GetFencingToken(), m.now())
}

func (m *Manager) authorizeCtx(ctx context.Context, action string) (Identity, error) {
	tok, err := bearerToken(ctx)
	if err != nil {
		return Identity{}, status.Error(codes.Unauthenticated, ErrBadToken.Error())
	}
	id, err := m.authorizeToken(tok, action)
	switch {
	case errors.Is(err, ErrBadToken):
		return Identity{}, status.Error(codes.Unauthenticated, ErrBadToken.Error())
	case err != nil:
		return Identity{}, status.Error(codes.PermissionDenied, ErrUnauthorized.Error())
	}
	return id, nil
}

// authorizeToken is the one check every way into the controller applies to
// a bearer token: its MAC and expiry, its role's right to action, and, for
// a token scoped to a run, that the run is the open one. A viewer token for
// another run under the same secret must read nothing here. It returns
// ErrBadToken or ErrUnauthorized, which never carry the token.
func (m *Manager) authorizeToken(tok, action string) (Identity, error) {
	id, err := ParseToken(m.secret, tok)
	if err != nil {
		return Identity{}, ErrBadToken
	}
	if err := Authorize(id, action); err != nil {
		return Identity{}, ErrUnauthorized
	}
	if id.Run != "" {
		m.mu.Lock()
		run := m.runID
		m.unlock()
		if id.Run != run {
			return Identity{}, ErrUnauthorized
		}
	}
	return id, nil
}

func bearerToken(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", ErrBadToken
	}
	vals := md.Get("authorization")
	if len(vals) == 0 {
		return "", ErrBadToken
	}
	const prefix = "Bearer "
	v := strings.TrimSpace(vals[0])
	if !strings.HasPrefix(v, prefix) {
		return "", ErrBadToken
	}
	tok := strings.TrimSpace(v[len(prefix):])
	if tok == "" {
		return "", ErrBadToken
	}
	return tok, nil
}

func (m *Manager) lookupWorkerLocked(id Identity, md metadata.MD) *workerState {
	if md != nil {
		vals := md.Get("worker-id")
		if len(vals) > 0 && vals[0] != "" {
			return m.workers[vals[0]]
		}
	}
	if id.Subject == "" {
		return nil
	}
	if wid := m.bySubject[id.Subject]; wid != "" {
		return m.workers[wid]
	}
	return m.workers[id.Subject]
}

// bind records what the worker runs, from its slot's binding.
func (w *workerState) bind(b slotBinding) {
	w.scenarios = b.scenarios
	w.scenario = b.scenario
	w.shard = b.shard
	w.count = b.count
	w.vuShard = b.vuShard
	w.vuCount = b.vuCount
	w.dataShard = b.dataShard
	w.dataCount = b.dataCount
	w.bound = true
}

// wholePlan is the binding of a worker that runs the plan unsharded.
func wholePlan() slotBinding { return slotBinding{scenario: 0, shard: 0, count: 1} }

// assignLocked picks a slot for workerID. A never-filled slot comes first.
// Otherwise, while the run can still use load, a slot whose holder's lease
// has lapsed (and is fenced, see leaseFencedLocked) before it uploaded is
// taken over: the old holder is evicted, and
// its late upload fails the lease check because the fencing token moved on.
// The new holder gets the slot's binding whole, closed-loop share included.
func (m *Manager) assignLocked(workerID string, now time.Time) (int, slotBinding, error) {
	if len(m.slots) == 0 {
		return -1, wholePlan(), nil
	}
	pick := -1
	for i, sl := range m.slots {
		if sl.holder == "" {
			pick = i
			break
		}
	}
	// A strict or resumable run never hands a started slot to a
	// replacement: the new worker would replay a share of the load another
	// already sent part of, and a resumed controller could not tell the
	// two apart. stopOnWorkerLossLocked marks the slot lost instead.
	if pick < 0 && !m.noHandoverLocked() && m.phase != PhaseFinalizing && m.phase != PhaseCompleted {
		for i, sl := range m.slots {
			if sl.uploaded || sl.committing || sl.holder == workerID || !m.leaseFencedLocked(sl.holder, now) {
				continue
			}
			if old := m.workers[sl.holder]; old != nil {
				old.evicted = true
				old.bound = false
				old.slot = -1
			}
			// Before Start the dead holder never sent load, so handing its
			// slot on loses nothing and is not a failover; only after
			// Start does a lost share of the load invalidate the verdict.
			if m.startedLocked() {
				m.failovers++
				m.slots[i].takeoverAt = now
				m.eventLocked(slog.LevelWarn, evFailover, "worker slot failed over to a replacement",
					slog.Int("slot", i),
					workerAttr(workerID),
					slog.String("previous_worker_id", sl.holder),
					slog.Int("failovers", m.failovers),
					slog.String("phase", string(m.phase)),
				)
			}
			pick = i
			break
		}
	}
	if pick < 0 {
		return -1, slotBinding{}, errExpectedFull
	}
	b, ok := m.slotBindingLocked(pick)
	if !ok {
		return -1, slotBinding{}, errExpectedFull
	}
	m.slots[pick].holder = workerID
	return pick, b, nil
}

// startedLocked reports whether the run has been started, so workers may
// already have sent load.
func (m *Manager) startedLocked() bool {
	return m.phase == PhaseRunning || m.phase == PhasePaused || !m.startAt.IsZero()
}

// slotBindingLocked is what slot runs. With at most one expected worker
// that is the whole plan.
func (m *Manager) slotBindingLocked(slot int) (slotBinding, bool) {
	if m.expected <= 1 {
		return wholePlan(), true
	}
	if slot < 0 || slot >= len(m.bindings) || len(m.bindings[slot].scenarios) == 0 {
		return slotBinding{}, false
	}
	return m.bindings[slot], true
}

// otherLiveWorkerLocked reports whether a worker other than workerID holds
// a bound lease that is not yet fenced, so it may still be sending load.
func (m *Manager) otherLiveWorkerLocked(workerID string, now time.Time) bool {
	for id, w := range m.workers {
		if id != workerID && w.bound && !w.evicted && !m.leaseFencedLocked(id, now) {
			return true
		}
	}
	return false
}

// leaseDeadLocked reports whether workerID holds no live lease at now.
func (m *Manager) leaseDeadLocked(workerID string, now time.Time) bool {
	l := m.leases[workerID]
	return l == nil || l.state != leaseActive || !now.Before(l.expiry)
}

// leaseFencedLocked reports whether workerID's lease ran out long enough
// ago, its expiry plus fenceMargin, that the worker has stopped its load,
// so its slot may go to another worker. A lease is refused renewal from
// its expiry on, but the worker only notices on its next lease check, and
// handing the slot over at the expiry instant would have two workers
// sending the same share of the load meanwhile. A released lease (revoked,
// or replaced by a newer grant for its shard) is fenced at once.
func (m *Manager) leaseFencedLocked(workerID string, now time.Time) bool {
	l := m.leases[workerID]
	if l == nil || l.state == leaseReleased {
		return true
	}
	return !now.Before(l.expiry.Add(m.fenceMargin))
}

// activeCountLocked is the number of active workers after admitting workerID.
func (m *Manager) activeCountLocked(now time.Time, workerID string) int {
	n := 0
	already := false
	for id, l := range m.leases {
		if l.state == leaseActive && now.Before(l.expiry) {
			n++
			if id == workerID {
				already = true
			}
		}
	}
	if !already {
		n++
	}
	return n
}

// checkWorkerID rejects worker ids that are unsafe as a path element, and stops
// a worker-role caller from acting as any worker but its own token subject.
// Operators may act for any worker.
func checkWorkerID(id Identity, workerID string) error {
	if !validWorkerID(workerID) {
		return status.Error(codes.InvalidArgument, "invalid worker id")
	}
	if id.Role == RoleWorker && id.Subject != "" && workerID != id.Subject {
		return status.Error(codes.PermissionDenied, ErrUnauthorized.Error())
	}
	return nil
}

// validWorkerID allows 1-128 characters of [A-Za-z0-9._-], excluding "." and "..".
// The id becomes a directory name under the evidence root.
func validWorkerID(s string) bool {
	if s == "" || len(s) > 128 || s == "." || s == ".." {
		return false
	}
	for _, r := range s {
		ok := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-'
		if !ok {
			return false
		}
	}
	return true
}

func (m *Manager) bundlePath(evidenceID, workerID string) string {
	return filepath.Join(m.dir, evidenceID, "workers", workerID, "bundle.bin")
}

// rejected is the receipt of an upload refused for reason. A refusal is a
// final answer the worker does not retry, so it travels in the receipt,
// not as an RPC error.
func rejected(reason string) *workerv1.EvidenceReceipt {
	return &workerv1.EvidenceReceipt{
		Accepted:        false,
		RejectionReason: reason,
	}
}

// renameFile publishes an upload's temporary file; tests replace it to
// stand for a slow evidence volume.
var renameFile = os.Rename
