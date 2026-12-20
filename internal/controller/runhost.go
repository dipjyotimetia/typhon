package controller

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1/workerv1connect"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	"github.com/dipjyotimetia/typhon/internal/execid"
	"github.com/dipjyotimetia/typhon/internal/logging"
	"github.com/dipjyotimetia/typhon/internal/pbtime"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// A Host is a multi-run controller (`typhon controller serve`, ADR-030):
// one listener in front of many runs, each an unchanged single-run
// Manager with its own plan, run id, secret, tokens, evidence directory
// and worker fleet.
//
// Isolation rests on credentials, not on trust in the caller. Every run
// gets a random secret of its own at admission, and every token it hands
// out (join, viewer, operator, and the worker tokens its Manager mints at
// registration) is scoped to its run id and signed with that secret. A
// WorkerControlService call or a status read is routed by the run its token
// names, and that run's Manager checks the token against its own secret;
// a token of run A presented to run B (by naming B in the token, or B in
// the request) fails one of the two checks. The admin token, signed with
// the Host's own secret, admits, lists and cancels runs, and is good on
// no run's WorkerControlService.
//
// Admission is fail-closed against the Host's limits: concurrent runs,
// workers per run, two budgets that each run reserves in full while it
// is in progress (memory: its upload buffers and worker state; evidence:
// workers times the upload limit), and its team's quota. A run that does
// not fit is refused (ResourceExhausted), or with HostOptions.MaxQueued
// waits in the queue (ADR-033, runhost_queue.go).
//
// Each admitted run is driven unattended, as `controller --auto` drives
// one: wait for its workers (or a quorum), start, wait for the hard end
// and the uploads, finish. Its verdict is the single-run verdict: the Host
// adds no tolerance. Finished runs stay listed (and their evidence stays
// on disk) until the retention limits drop them from memory.
type Host struct {
	opts HostOptions
	now  func() time.Time
	log  *slog.Logger

	mu       sync.Mutex
	runs     map[string]*hostedRun
	memUsed  uint64
	evUsed   uint64
	admitted uint64
	refused  map[string]uint64
	stopped  bool
	// queue holds the queued runs in submission order (ADR-033).
	queue []*hostedRun
	seq   uint64
	// quotas are the team quotas; nil is none (SetQuotas replaces them).
	quotas *Quotas
	// Queue counters since start.
	queuedTotal, queueExpired, queueCancelled uint64
	// notes are log events to write once mu is released (unlock).
	notes []func()
	// queuedMux answers WorkerControlService calls for runs without a Manager.
	queuedMux http.Handler
	servers   map[*http.Server]struct{}
	drivers   sync.WaitGroup
	janitor   chan struct{}
	janitorWG sync.WaitGroup
}

// HostOptions configures a Host. Zero values take the defaults named.
type HostOptions struct {
	// Secret signs and checks the admin token (role operator, no run
	// scope). Required, at least MinSecretBytes.
	Secret string
	// Dir is the evidence root: each run writes <Dir>/<evidence id>/ (a
	// strict run <Dir>/<execution id>/), as a single-run controller does.
	// Required.
	Dir string
	// StateDir holds the submitted plans while their runs are retained.
	// Empty uses <Dir>/.typhon-serve.
	StateDir string
	// MaxRuns caps runs in progress (admitted and not yet finished). Zero
	// uses DefaultHostMaxRuns.
	MaxRuns int
	// MaxWorkersPerRun caps one run's worker slots, and its Manager refuses
	// registrations past it. Zero uses DefaultHostMaxWorkersPerRun.
	MaxWorkersPerRun int
	// MemoryBudgetBytes is the memory every run in progress reserves from
	// in total (see RunMemoryReservation). Zero uses
	// DefaultHostMemoryBudget.
	MemoryBudgetBytes uint64
	// EvidenceBudgetBytes, when positive, caps the evidence the runs in
	// progress may write in total, counted as workers times the upload
	// limit of each. Zero does not cap it.
	EvidenceBudgetBytes uint64
	// RetainFinished is how many finished runs stay listed, and RetainFor
	// for how long; the older are dropped from memory (their evidence stays
	// on disk). Zero uses DefaultHostRetainFinished and
	// DefaultHostRetainFor.
	RetainFinished int
	RetainFor      time.Duration
	// MaxPlanBytes caps a submitted plan's files in total. Zero uses
	// DefaultHostMaxPlanBytes.
	MaxPlanBytes int
	// TLS serves HTTPS; nil serves plaintext (HTTP/1.1 and h2c).
	TLS *tls.Config
	// MetricsToken, when set, is a bearer token that may scrape GET
	// /metrics besides the admin token. /metrics names every team's runs,
	// so it is never open.
	MetricsToken string
	// Per-run settings, as on a single-run controller.
	EngineVersion        string
	MaxUploadBytes       int
	MaxConcurrentUploads int
	MaxBundleBytes       uint64
	MaxBundleSeries      int
	LeaseTTL             time.Duration
	MaxClockSkew         time.Duration
	SharedUploadDir      string
	LiveSteps            int
	Limits               Limits
	// Compile turns the plan files under dir into a plan, and for a
	// strict run (strict set) the digest of the data files they read.
	// Required; the CLI passes the compiler.
	Compile func(dir string, scenarios []string, strict bool) (*planv1.Plan, []byte, error)
	// ParseGates parses CreateRunRequest.gates (controller --gate). Nil
	// refuses any gate override.
	ParseGates func([]string) (map[string]verdict.Gate, error)
	// Logger receives the Host's and every run's events.
	Logger *slog.Logger
	// Now is the Host's clock. Nil uses time.Now.
	Now func() time.Time
	// Poll is how often a run's driver looks at its progress and ticks
	// its Manager. Zero uses 200ms.
	Poll time.Duration
	// MaxQueued is how many runs may wait in the queue for capacity
	// (ADR-033). Zero queues none: a run that does not fit now is refused.
	MaxQueued int
	// QueueTimeout is the longest a run waits in the queue; a submit may
	// ask for less. Zero uses DefaultHostQueueTimeout.
	QueueTimeout time.Duration
	// Quotas are the per-team quotas; nil is none. SetQuotas replaces
	// them while serving.
	Quotas *Quotas
}

// Host defaults.
const (
	DefaultHostMaxRuns          = 16
	DefaultHostMaxWorkersPerRun = 1000
	DefaultHostMemoryBudget     = 8 << 30
	DefaultHostRetainFinished   = 100
	DefaultHostRetainFor        = 24 * time.Hour
	DefaultHostMaxPlanBytes     = 64 << 20
	// DefaultHostUploadsPerRun is how many uploads one hosted run reads at
	// once unless MaxConcurrentUploads says otherwise. A single-run
	// controller defaults to one per CPU; a Host shares its memory between
	// runs, so each holds fewer bundles at once.
	DefaultHostUploadsPerRun = 2
	// hostRunBaseBytes is what a run reserves besides its upload buffers:
	// the merge at Finish, its plan and live views.
	hostRunBaseBytes = 64 << 20
	// hostWorkerStateBytes is what a run reserves per worker slot: the
	// worker's state, inbox and live progress.
	hostWorkerStateBytes = 256 << 10
	// hostCancelGrace bounds how long a cancelled run waits for its
	// workers' uploads before it is finished partially.
	hostCancelGrace = 30 * time.Second
	// hostMaxFiles caps the files of one submitted plan.
	hostMaxFiles = 1000
)

// hostedRun is one run of a Host.
type hostedRun struct {
	// id and evidenceID are set once, under Host.mu, before the run is
	// listed, and never written again, so they are read without the lock.
	id, evidenceID, team, execID string
	mgr                          *Manager
	handler                      http.Handler
	workers                      int
	minWorkers                   int
	registerTimeout, finishGrace time.Duration
	// prepareTimeout bounds a strict quorum's preparation after its seal.
	prepareTimeout time.Duration
	planDir        string
	created        time.Time
	memRes, evRes  uint64
	cancel         chan struct{}
	cancelOnce     sync.Once
	done           chan struct{}

	// What opening the run's Manager takes, kept from submission while
	// the run is queued. The secret signs the run's tokens, so they are
	// checked against it before the Manager exists.
	secret, nonce string
	digest        []byte
	dataDigest    []byte
	gates         map[string]verdict.Gate
	maxArrivals   uint64
	maxLostShare  float64
	allowPause    bool
	seq           uint64

	// Guarded by Host.mu.
	state         hostRunState
	listed        bool
	plan          *planv1.Plan
	queuedAt      time.Time
	queueDeadline time.Time
	admittedAt    time.Time
	queueReason   string
	queueMsg      string
	// globalBlocked is set once the dispatch chose this queued run and
	// the controller's memory or evidence budget kept it out. Until it
	// leaves the queue it is a barrier: no run submitted after it is
	// admitted first, so fair share between teams never starves a large
	// run.
	globalBlocked bool
	// finalPhase is the phase of a run that ended without a Manager.
	finalPhase Phase
	finished   time.Time
	errMsg     string
}

var hostOperator = Identity{Role: RoleOperator, Subject: "serve"}

// NewHost checks opts and returns a Host with no runs.
func NewHost(opts HostOptions) (*Host, error) {
	if err := CheckSecret(opts.Secret); err != nil {
		return nil, fmt.Errorf("controller: %w", err)
	}
	if opts.Dir == "" {
		return nil, errors.New("controller: serve needs an evidence directory")
	}
	if opts.Compile == nil {
		return nil, errors.New("controller: serve needs a plan compiler")
	}
	if opts.StateDir == "" {
		opts.StateDir = filepath.Join(opts.Dir, ".typhon-serve")
	}
	if opts.MaxRuns <= 0 {
		opts.MaxRuns = DefaultHostMaxRuns
	}
	if opts.MaxWorkersPerRun <= 0 {
		opts.MaxWorkersPerRun = DefaultHostMaxWorkersPerRun
	}
	if opts.MemoryBudgetBytes == 0 {
		opts.MemoryBudgetBytes = DefaultHostMemoryBudget
	}
	if opts.RetainFinished <= 0 {
		opts.RetainFinished = DefaultHostRetainFinished
	}
	if opts.RetainFor <= 0 {
		opts.RetainFor = DefaultHostRetainFor
	}
	if opts.MaxPlanBytes <= 0 {
		opts.MaxPlanBytes = DefaultHostMaxPlanBytes
	}
	if opts.MaxUploadBytes <= 0 {
		opts.MaxUploadBytes = DefaultMaxUploadBytes
	}
	if opts.MaxConcurrentUploads <= 0 {
		opts.MaxConcurrentUploads = DefaultHostUploadsPerRun
	}
	if opts.Poll <= 0 {
		opts.Poll = 200 * time.Millisecond
	}
	if opts.MaxQueued < 0 {
		opts.MaxQueued = 0
	}
	if opts.QueueTimeout <= 0 {
		opts.QueueTimeout = DefaultHostQueueTimeout
	}
	if err := os.MkdirAll(filepath.Join(opts.StateDir, "plans"), 0o700); err != nil {
		return nil, fmt.Errorf("controller: serve state: %w", err)
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	h := &Host{
		opts:    opts,
		now:     now,
		log:     logging.OrDiscard(opts.Logger).With(logging.KeyComponent, logging.ComponentController),
		runs:    make(map[string]*hostedRun),
		refused: make(map[string]uint64),
		servers: make(map[*http.Server]struct{}),
		janitor: make(chan struct{}),
		quotas:  opts.Quotas,
	}
	h.queuedMux = newQueuedMux(h)
	h.janitorWG.Go(h.sweep)
	return h, nil
}

// RunMemoryReservation is what a hosted run of the given worker count
// reserves from the Host's memory budget: its upload buffers (uploads read
// at once times the upload limit), a fixed share for its merge and live
// views, and a share per worker slot.
func RunMemoryReservation(workers, uploads, maxUpload int) uint64 {
	return uint64(uploads)*uint64(maxUpload) + hostRunBaseBytes + uint64(workers)*hostWorkerStateBytes
}

// CreateRun admits a run, or queues it. See RunAdminService.CreateRun.
//
// The request is validated, its plan staged and compiled; then, in one
// critical section, the run is refused at once when it could never be
// admitted, given its run id, put at the back of its team's queue and the
// queue dispatched. When the dispatch admits it, the run is opened here
// and the answer is as for a run that never queued. Otherwise it stays
// queued (phase "queued") when queueing is on (HostOptions.MaxQueued),
// the request allows it and the queue has room; else it is taken back out
// and refused with what blocks it.
func (h *Host) CreateRun(req *workerv1.CreateRunRequest) (*workerv1.CreateRunResponse, error) {
	if req == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, ("missing request"))
	}
	workers := int(req.GetWorkerCount())
	switch {
	case workers < 1:
		return nil, h.refuse("invalid", connect.CodeInvalidArgument, "worker_count must be at least 1")
	case workers > h.opts.MaxWorkersPerRun:
		return nil, h.refuse("workers", connect.CodeResourceExhausted, fmt.Sprintf("worker_count %d exceeds the per-run limit %d", workers, h.opts.MaxWorkersPerRun))
	case int(req.GetMinWorkerCount()) > workers:
		return nil, h.refuse("invalid", connect.CodeInvalidArgument, "min_worker_count exceeds worker_count")
	case !(req.GetMaxLostShare() >= 0 && req.GetMaxLostShare() < 1):
		return nil, h.refuse("invalid", connect.CodeInvalidArgument, "max_lost_share must be at least 0 and under 1")
	case !validTeam(req.GetTeam()):
		return nil, h.refuse("invalid", connect.CodeInvalidArgument, "team must be at most 64 characters of [A-Za-z0-9._-]")
	case pbtime.AsDuration(req.GetRegisterTimeout()) < 0 || pbtime.AsDuration(req.GetFinishGrace()) < 0 || pbtime.AsDuration(req.GetTokenTtl()) < 0 || pbtime.AsDuration(req.GetPrepareTimeout()) < 0 || pbtime.AsDuration(req.GetQueueTimeout()) < 0:
		return nil, h.refuse("invalid", connect.CodeInvalidArgument, "durations must not be negative")
	}
	execID := req.GetExecutionId()
	if execID != "" {
		if err := execid.Check(execID); err != nil {
			return nil, h.refuse("invalid", connect.CodeInvalidArgument, err.Error())
		}
	}
	var gates map[string]verdict.Gate
	if len(req.GetGates()) > 0 {
		if h.opts.ParseGates == nil {
			return nil, h.refuse("invalid", connect.CodeInvalidArgument, "gate overrides are not accepted")
		}
		g, err := h.opts.ParseGates(req.GetGates())
		if err != nil {
			return nil, h.refuse("invalid", connect.CodeInvalidArgument, err.Error())
		}
		gates = g
	}
	memRes := RunMemoryReservation(workers, h.opts.MaxConcurrentUploads, h.opts.MaxUploadBytes)
	evRes := uint64(workers) * uint64(h.opts.MaxUploadBytes)
	// A cheap check first, so a run that would be refused anyway is
	// refused before the plan is written and compiled; the decision
	// itself is taken below, under the same lock as the run id.
	if err := h.precheck(req.GetTeam(), uint64(workers), memRes, evRes, h.mayQueue(req)); err != nil {
		return nil, err
	}

	planDir, scenarios, err := h.stagePlan(req)
	if err != nil {
		return nil, err
	}
	keep := false
	defer func() {
		if !keep {
			_ = os.RemoveAll(planDir)
		}
	}()
	plan, dataDigest, err := h.opts.Compile(planDir, scenarios, execID != "")
	if err != nil {
		// Name the submitter's files by their paths in the plan, not by
		// where the controller staged them.
		msg := strings.ReplaceAll(err.Error(), planDir+string(filepath.Separator), "")
		msg = strings.ReplaceAll(msg, planDir, ".")
		return nil, h.refuse("plan", connect.CodeInvalidArgument, "plan: "+msg)
	}
	// What Open would refuse is refused now, not after a wait in the
	// queue.
	if err := precheckPlan(plan, workers, h.opts.Limits); err != nil {
		return nil, h.refuse("open", connect.CodeFailedPrecondition, err.Error())
	}
	digest, err := canonical.Digest(plan)
	if err != nil {
		return nil, h.refuse("plan", connect.CodeInvalidArgument, "plan digest: "+err.Error())
	}
	if execID != "" {
		// A strict execution runs once per evidence volume. Its claim at
		// Open is what guarantees it; this only refuses up front one that
		// would wait in the queue to be refused there.
		if _, err := os.Lstat(filepath.Join(h.opts.Dir, execID)); err == nil {
			return nil, h.refuse("duplicate", connect.CodeAlreadyExists, fmt.Sprintf("execution %q was already admitted on this evidence volume; an execution never runs twice (collect it, or submit a new execution)", execID))
		} else if !errors.Is(err, fs.ErrNotExist) {
			return nil, h.refuse("open", connect.CodeFailedPrecondition, "controller: claim execution "+execID+": cannot read the evidence volume")
		}
	}
	secret, err := randomHex(32)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err.Error())
	}
	nonce, err := NewJoinNonce()
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err.Error())
	}

	now := h.now()
	r := &hostedRun{
		team:            req.GetTeam(),
		execID:          execID,
		workers:         workers,
		minWorkers:      int(req.GetMinWorkerCount()),
		registerTimeout: durOr(pbtime.AsDuration(req.GetRegisterTimeout()), 5*time.Minute),
		prepareTimeout:  durOr(pbtime.AsDuration(req.GetPrepareTimeout()), DefaultPrepareTimeout),
		finishGrace:     durOr(pbtime.AsDuration(req.GetFinishGrace()), DefaultFinishGrace(2*time.Minute, workers)),
		planDir:         planDir,
		created:         now,
		memRes:          memRes,
		evRes:           evRes,
		cancel:          make(chan struct{}),
		done:            make(chan struct{}),
		secret:          secret,
		nonce:           nonce,
		plan:            plan,
		digest:          digest[:],
		dataDigest:      dataDigest,
		gates:           gates,
		maxArrivals:     req.GetMaxArrivals(),
		maxLostShare:    req.GetMaxLostShare(),
		allowPause:      req.GetAllowPause(),
		state:           runQueued,
	}

	// Refuse what could never be admitted, name the run, queue it and
	// dispatch under one lock, so two admissions can neither both fit in
	// the last of a budget nor both take one run id.
	h.mu.Lock()
	if h.stopped {
		h.unlock()
		return nil, connect.NewError(connect.CodeUnavailable, ("controller is shutting down"))
	}
	if reason, msg := h.neverFitsLocked(r); reason != "" {
		h.refused[reason]++
		h.unlock()
		return nil, connect.NewError(connect.CodeResourceExhausted, msg)
	}
	runID := execID
	if runID == "" {
		runID = h.freeRunIDLocked(PlanRunID(plan))
	} else if old, ok := h.runs[runID]; ok && (old.state != runFinished || old.mgr != nil) {
		// A strict execution never runs twice: its claim on the evidence
		// volume would refuse it at Open, so refuse it here, before the
		// finished run's listing is dropped for a run that cannot open.
		// One that ended in the queue (cancelled, timed out) never
		// opened a Manager and claimed nothing: it may be submitted
		// again, and its stale listing is dropped below. (The check of
		// the evidence volume above refuses one whose Open claimed it.)
		h.refused["duplicate"]++
		h.unlock()
		if old.state != runFinished {
			return nil, connect.NewError(connect.CodeAlreadyExists, fmt.Sprintf("execution %q is queued or in progress", runID))
		}
		return nil, connect.NewError(connect.CodeAlreadyExists, fmt.Sprintf("execution %q already ran on this controller; an execution never runs twice (collect it, or submit a new execution)", runID))
	}
	if err := checkRunID(runID); err != nil {
		h.refused["plan"]++
		h.unlock()
		return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	r.id = runID
	if execID == "" {
		r.evidenceID = NewEvidenceID(runID, now)
	} else {
		r.evidenceID = execID
	}
	// A finished run of the same id is dropped from memory (its evidence
	// stays on disk) once the new run is queued or admitted, so the id
	// routes to the new run; a refused run leaves it listed.
	old := h.runs[runID]
	h.runs[runID] = r
	h.enqueueLocked(r, now, h.queueTimeout(req))
	launch := h.dispatchLocked(now)
	mine := r.state == runAdmitting
	if mine {
		// CreateRun opens its own run; launch opens any other.
		launch = slices.DeleteFunc(launch, func(x *hostedRun) bool { return x == r })
	}
	if !mine {
		if code, reason, msg := h.keepQueuedLocked(r, h.mayQueue(req)); reason != "" {
			h.dequeueLocked(r)
			if old != nil {
				h.runs[runID] = old
			} else {
				delete(h.runs, runID)
			}
			h.refused[reason]++
			h.unlock()
			h.launch(launch)
			return nil, connect.NewError(code, msg)
		}
		r.listed = true
		h.queuedTotal++
		reason, position := r.queueReason, h.queuePositionsLocked()[r]
		h.note(func() {
			logging.Event(h.log, slog.LevelInfo, "serve.run_queued", "run queued", slog.String(logging.KeyRunID, runID),
				slog.String("evidence_id", r.evidenceID), slog.String("team", r.team), slog.Int("workers", workers),
				slog.String("reason", reason), slog.Int("position", position), logging.Millis("queue_timeout_ms", r.queueDeadline.Sub(now)))
		})
	}
	if old != nil {
		h.evictLocked(old)
	}
	h.unlock()
	h.launch(launch)
	if mine {
		if err := h.activate(r, true); err != nil {
			h.drivers.Done()
			return nil, err
		}
	}
	keep = true

	ttl := pbtime.AsDuration(req.GetTokenTtl())
	if ttl == 0 {
		ttl = hardEndDuration(plan) + r.registerTimeout + 24*time.Hour
	}
	if !mine {
		// The run's clock starts when it leaves the queue: its tokens
		// also cover the longest it may wait there.
		ttl += r.queueDeadline.Sub(now)
	}
	exp := now.Add(ttl)
	res := &workerv1.CreateRunResponse{
		RunId:            runID,
		EvidenceId:       r.evidenceID,
		JoinToken:        IssueJoinToken(secret, runID, nonce, exp),
		ViewerToken:      IssueScopedToken(secret, RoleViewer, "viewer", runID, exp),
		OperatorToken:    IssueScopedToken(secret, RoleOperator, "operator", runID, exp),
		TokensExpireTime: pbtime.Timestamp(exp.UnixNano()),
	}
	if mine {
		go func() {
			defer h.drivers.Done()
			h.drive(r)
		}()
	}
	res.Run = h.summary(r)
	return res, nil
}

// refuse counts a refused admission by reason and returns its error.
func (h *Host) refuse(reason string, code connect.Code, msg string) error {
	h.countRefused(reason)
	return connect.NewError(code, msg)
}

// countRefused counts one refused admission under reason.
func (h *Host) countRefused(reason string) {
	h.mu.Lock()
	h.refused[reason]++
	h.unlock()
}

// freeRunIDLocked is base when no run in progress has it, otherwise base
// with a short random suffix that none has.
func (h *Host) freeRunIDLocked(base string) string {
	if r, ok := h.runs[base]; !ok || r.state == runFinished {
		return base
	}
	for {
		s, _ := randomHex(3)
		id := base + "-" + s
		if r, ok := h.runs[id]; !ok || r.state == runFinished {
			return id
		}
	}
}

// stagePlan writes the submitted files under a new directory of the state
// directory and returns it with the scenarios to compile.
func (h *Host) stagePlan(req *workerv1.CreateRunRequest) (string, []string, error) {
	files := req.GetFiles()
	if len(files) == 0 {
		return "", nil, h.refuse("plan", connect.CodeInvalidArgument, "no plan files")
	}
	if len(files) > hostMaxFiles {
		return "", nil, h.refuse("plan", connect.CodeInvalidArgument, fmt.Sprintf("%d files exceed %d", len(files), hostMaxFiles))
	}
	total := 0
	seen := make(map[string]bool, len(files))
	var yamls []string
	for _, f := range files {
		total += len(f.GetContent())
		p, ok := cleanPlanPath(f.GetPath())
		if !ok {
			return "", nil, h.refuse("plan", connect.CodeInvalidArgument, fmt.Sprintf("plan file path %q must be relative and stay inside the plan", f.GetPath()))
		}
		if seen[p] {
			return "", nil, h.refuse("plan", connect.CodeInvalidArgument, fmt.Sprintf("plan file %q given twice", p))
		}
		seen[p] = true
		if ext := path.Ext(p); ext == ".yaml" || ext == ".yml" {
			yamls = append(yamls, p)
		}
	}
	if total > h.opts.MaxPlanBytes {
		return "", nil, h.refuse("plan", connect.CodeInvalidArgument, fmt.Sprintf("plan files are %d bytes, over %d", total, h.opts.MaxPlanBytes))
	}
	scenarios := req.GetScenarioPaths()
	if len(scenarios) == 0 {
		sort.Strings(yamls)
		scenarios = yamls
	}
	if len(scenarios) == 0 {
		return "", nil, h.refuse("plan", connect.CodeInvalidArgument, "no scenario files")
	}
	var clean []string
	for _, s := range scenarios {
		p, ok := cleanPlanPath(s)
		if !ok || !seen[p] {
			return "", nil, h.refuse("plan", connect.CodeInvalidArgument, fmt.Sprintf("scenario %q is not among the files", s))
		}
		clean = append(clean, p)
	}
	suffix, err := randomHex(8)
	if err != nil {
		return "", nil, h.stageFailed(err)
	}
	dir := filepath.Join(h.opts.StateDir, "plans", suffix)
	if err := os.Mkdir(dir, 0o700); err != nil {
		return "", nil, h.stageFailed(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		_ = os.RemoveAll(dir)
		return "", nil, h.stageFailed(err)
	}
	defer root.Close()
	for _, f := range files {
		p, _ := cleanPlanPath(f.GetPath())
		if d := path.Dir(p); d != "." {
			if err := root.MkdirAll(d, 0o700); err != nil {
				_ = os.RemoveAll(dir)
				return "", nil, h.stageFailed(err)
			}
		}
		if err := root.WriteFile(p, f.GetContent(), 0o600); err != nil {
			_ = os.RemoveAll(dir)
			return "", nil, h.stageFailed(err)
		}
	}
	out := make([]string, len(clean))
	for i, p := range clean {
		out[i] = filepath.Join(dir, filepath.FromSlash(p))
	}
	return dir, out, nil
}

// stageFailed logs why a submitted plan could not be written and answers
// without the state directory's path, which is the controller's own.
func (h *Host) stageFailed(err error) error {
	logging.Event(h.log, slog.LevelError, "serve.stage_failed", "could not stage a submitted plan", slog.String("error", err.Error()))
	return connect.NewError(connect.CodeInternal, "could not stage the plan on the controller; see its log")
}

// cleanPlanPath is p cleaned, when it is a relative slash path that stays
// inside its root.
func cleanPlanPath(p string) (string, bool) {
	if p == "" || strings.Contains(p, `\`) || strings.ContainsRune(p, 0) {
		return "", false
	}
	c := path.Clean(p)
	if path.IsAbs(c) || c == "." || c == ".." || strings.HasPrefix(c, "../") || !filepath.IsLocal(filepath.FromSlash(c)) {
		return "", false
	}
	return c, true
}

func validTeam(s string) bool {
	if len(s) > 64 {
		return false
	}
	for _, c := range s {
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-'
		if !ok {
			return false
		}
	}
	return true
}

func randomHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("controller: random: %w", err)
	}
	return hex.EncodeToString(b), nil
}

func durOr(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

// drive runs r's lifecycle unattended, as `controller --auto` does.
func (h *Host) drive(r *hostedRun) {
	errMsg := h.lifecycle(r)
	h.mu.Lock()
	now := h.now()
	r.finished = now
	r.errMsg = errMsg
	r.state = runFinished
	h.memUsed -= r.memRes
	h.evUsed -= r.evRes
	// The run's capacity is free: the queue may move.
	launch := h.dispatchLocked(now)
	h.unlock()
	close(r.done)
	h.launch(launch)
	rep, ok := r.mgr.Report()
	attrs := []slog.Attr{slog.String(logging.KeyRunID, r.id), slog.String("evidence_id", r.evidenceID), slog.Bool("verdict", ok)}
	if ok {
		attrs = append(attrs, slog.Int("exit_code", rep.ExitCode))
	}
	if errMsg != "" {
		attrs = append(attrs, slog.String("error", errMsg))
	}
	logging.Event(h.log, slog.LevelInfo, "serve.run_finished", "run finished", attrs...)
}

// lifecycle waits for r's workers, starts it, waits for its uploads and
// finishes it. It returns why the run ended without a verdict, or "".
func (h *Host) lifecycle(r *hostedRun) string {
	mgr := r.mgr
	t := time.NewTicker(h.opts.Poll)
	defer t.Stop()
	wait := func() bool {
		select {
		case <-r.cancel:
			return false
		case <-t.C:
			return true
		}
	}
	regDeadline := h.now().Add(r.registerTimeout)
	var prepDeadline time.Time
	for {
		now := h.now()
		_ = mgr.Tick(now)
		p := mgr.Progress(now)
		if p.NeedsSeal && (p.Registered >= p.Slots || (now.After(regDeadline) && p.Registered >= r.minWorkers)) {
			// A strict quorum (ADR-031): seal the fleet, then wait for the
			// sealed workers to prepare.
			if err := mgr.Seal(hostOperator, r.id); err != nil {
				_ = mgr.Abort(hostOperator, r.id)
				return "seal: " + err.Error()
			}
			p = mgr.Progress(now)
			prepDeadline = now.Add(r.prepareTimeout)
			logging.Event(h.log, slog.LevelWarn, "serve.fleet_sealed", "fleet sealed", slog.String(logging.KeyRunID, r.id),
				slog.Int("sealed", p.Slots), slog.Int("planned", p.Planned), slog.Int("min_workers", r.minWorkers))
		}
		ready := p.Registered >= p.Slots
		if p.RequiresPrepare {
			ready = !p.NeedsSeal && p.Prepared >= p.Slots
		}
		if ready {
			break
		}
		if p.Sealed && now.After(prepDeadline) {
			_ = mgr.Abort(hostOperator, r.id)
			return fmt.Sprintf("%d of %d sealed workers prepared within %s", p.Prepared, p.Slots, r.prepareTimeout)
		}
		if !p.Sealed && now.After(regDeadline) {
			if r.minWorkers > 0 && !p.RequiresPrepare && p.Registered >= r.minWorkers {
				logging.Event(h.log, slog.LevelWarn, "serve.quorum_start", "quorum start", slog.String(logging.KeyRunID, r.id),
					slog.Int("registered", p.Registered), slog.Int("slots", p.Slots), slog.Int("min_workers", r.minWorkers))
				break
			}
			_ = mgr.Abort(hostOperator, r.id)
			if p.NeedsSeal {
				return fmt.Sprintf("%d of %d workers registered within %s, under min_worker_count %d; the fleet was not sealed", p.Registered, p.Slots, r.registerTimeout, r.minWorkers)
			}
			if p.RequiresPrepare {
				return fmt.Sprintf("%d of %d workers prepared within %s (%d registered)", p.Prepared, p.Slots, r.registerTimeout, p.Registered)
			}
			return fmt.Sprintf("%d of %d workers registered within %s", p.Registered, p.Slots, r.registerTimeout)
		}
		if !wait() {
			_ = mgr.Abort(hostOperator, r.id)
			return "cancelled before the start"
		}
	}
	if err := mgr.Start(hostOperator, r.id); err != nil {
		_ = mgr.Abort(hostOperator, r.id)
		return "start: " + err.Error()
	}
	p := mgr.Progress(h.now())
	deadline := p.Deadline.Add(r.finishGrace)
	for {
		now := h.now()
		_ = mgr.Tick(now)
		p = mgr.Progress(now)
		if p.Uploaded+p.Lost >= p.Slots {
			break
		}
		if now.After(deadline) {
			break
		}
		if !wait() {
			return h.cancelRunning(r, t.C)
		}
	}
	var err error
	if p.Uploaded >= p.Slots {
		err = mgr.Finish(hostOperator, r.id)
	} else {
		err = mgr.FinishPartial(hostOperator, r.id)
	}
	if err != nil {
		_ = mgr.Fail(hostOperator, r.id)
		return "finish: " + err.Error()
	}
	return ""
}

// cancelRunning interrupts a started run: its workers stop their load and
// upload what they measured, and the run is finished partially, so its
// verdict is invalid (run_interrupted).
func (h *Host) cancelRunning(r *hostedRun, tick <-chan time.Time) string {
	mgr := r.mgr
	if err := mgr.Interrupt(hostOperator, r.id); err != nil {
		_ = mgr.Abort(hostOperator, r.id)
		return "cancelled: " + err.Error()
	}
	// The grace is measured on the Host's clock, and the loop waits on
	// the poll ticker like the rest of the lifecycle, so a Host clock
	// (HostOptions.Now) and the poll interval agree on when it ends.
	deadline := h.now().Add(hostCancelGrace)
	for {
		now := h.now()
		_ = mgr.Tick(now)
		p := mgr.Progress(now)
		if p.Uploaded+p.Lost >= p.Slots || !now.Before(deadline) {
			break
		}
		<-tick
	}
	if err := mgr.FinishPartial(hostOperator, r.id); err != nil {
		_ = mgr.Fail(hostOperator, r.id)
		return "cancelled: " + err.Error()
	}
	return "cancelled"
}

// CancelRun asks r's driver to stop it. See RunAdminService.CancelRun.
func (h *Host) cancelRun(r *hostedRun) {
	r.cancelOnce.Do(func() { close(r.cancel) })
}

// sweep times out queued runs, dispatches the queue and drops finished
// runs past the retention limits, every second until Shutdown.
func (h *Host) sweep() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-h.janitor:
			return
		case <-t.C:
		}
		h.settle()
	}
}

// retainLocked drops finished runs older than RetainFor, then the oldest
// past RetainFinished.
func (h *Host) retainLocked(now time.Time) {
	var done []*hostedRun
	for _, r := range h.runs {
		if r.finished.IsZero() {
			continue
		}
		if now.Sub(r.finished) > h.opts.RetainFor {
			h.evictLocked(r)
			continue
		}
		done = append(done, r)
	}
	if len(done) <= h.opts.RetainFinished {
		return
	}
	sort.Slice(done, func(i, j int) bool { return done[i].finished.Before(done[j].finished) })
	for _, r := range done[:len(done)-h.opts.RetainFinished] {
		h.evictLocked(r)
	}
}

// evictLocked drops a finished run from memory: its sessions and watches
// end and its staged plan is removed. Its evidence stays on disk.
func (h *Host) evictLocked(r *hostedRun) {
	if h.runs[r.id] == r {
		delete(h.runs, r.id)
	}
	if r.mgr != nil {
		r.mgr.beginStop()
	}
	_ = os.RemoveAll(r.planDir)
}

// summary is r's RunSummary.
func (h *Host) summary(r *hostedRun) *workerv1.RunSummary {
	h.mu.Lock()
	finished, errMsg, state, mgr := r.finished, r.errMsg, r.state, r.mgr
	evidenceID, admitted, finalPhase := r.evidenceID, r.admittedAt, r.finalPhase
	reason, deadline := r.queueReason, r.queueDeadline
	position := 0
	if state == runQueued {
		position = h.queuePositionsLocked()[r]
	}
	h.mu.Unlock()
	s := &workerv1.RunSummary{
		RunId:        r.id,
		EvidenceId:   evidenceID,
		Team:         r.team,
		WorkerCount:  uint32(r.workers),
		CreateTime:   pbtime.Timestamp(r.created.UnixNano()),
		ErrorMessage: errMsg,
		ExecutionId:  r.execID,
	}
	if !admitted.IsZero() {
		s.AdmitTime = pbtime.Timestamp(admitted.UnixNano())
	}
	switch {
	case mgr != nil:
		p := mgr.Progress(h.now())
		s.Phase = p.Phase.proto()
		s.RegisteredCount = uint32(p.Registered)
		s.UploadedCount = uint32(p.Uploaded)
		if rep, ok := mgr.Report(); ok {
			s.ExitCode = new(int32(rep.ExitCode))
		}
	case state == runFinished:
		s.Phase = finalPhase.proto()
	default:
		// Queued, or leaving the queue while its Manager opens.
		s.Phase = PhaseQueued.proto()
		if state == runQueued {
			s.QueuePosition = uint32(position)
			s.QueueReason = reason
			s.QueueExpireTime = pbtime.Timestamp(deadline.UnixNano())
		}
	}
	switch {
	case !finished.IsZero():
		s.FinishTime = pbtime.Timestamp(finished.UnixNano())
	case state != runQueued:
		s.MemoryReservedBytes = r.memRes
		s.EvidenceReservedBytes = r.evRes
	}
	return s
}

// list is every run, in progress first, newest first.
func (h *Host) list() []*hostedRun {
	// finished is written under h.mu (drive), so it is read under it too:
	// the sort runs on copies taken with the lock held.
	type entry struct {
		r      *hostedRun
		active bool
	}
	h.mu.Lock()
	entries := make([]entry, 0, len(h.runs))
	for _, r := range h.runs {
		if r.listed {
			entries = append(entries, entry{r: r, active: r.state != runFinished})
		}
	}
	h.mu.Unlock()
	sort.Slice(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		if a.active != b.active {
			return a.active
		}
		if !a.r.created.Equal(b.r.created) {
			return a.r.created.After(b.r.created)
		}
		return a.r.id < b.r.id
	})
	out := make([]*hostedRun, len(entries))
	for i, e := range entries {
		out[i] = e.r
	}
	return out
}

// lookup is the listed run named id (queued, in progress or retained),
// or nil.
func (h *Host) lookup(id string) *hostedRun {
	h.mu.Lock()
	defer h.mu.Unlock()
	r := h.runs[id]
	if r == nil || !r.listed {
		return nil
	}
	return r
}

// Wait blocks until the run named id has finished (or is unknown).
func (h *Host) Wait(ctx context.Context, id string) error {
	r := h.lookup(id)
	if r == nil {
		return nil
	}
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Manager is the Manager of the run named id, for tests and the CLI; nil
// for an unknown run.
func (h *Host) Manager(id string) *Manager {
	if r := h.lookup(id); r != nil {
		mgr, _ := h.view(r)
		return mgr
	}
	return nil
}

// adminOK reports whether tok is the Host's admin token: an unscoped
// operator token signed with the Host's secret.
func (h *Host) adminOK(tok string) bool {
	id, err := ParseToken(h.opts.Secret, tok)
	return err == nil && id.Run == "" && id.Role == RoleOperator
}

// runTokenOK reports whether tok is a token of run r allowed action,
// checked against the run's own secret (see hostedRun.tokenOK).
func runTokenOK(r *hostedRun, tok, action string) bool {
	return r.tokenOK(tok, action)
}

func headerToken(h http.Header) string {
	tok, ok := strings.CutPrefix(h.Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}
	return strings.TrimSpace(tok)
}

// Handler serves, on one listener:
//
//	/typhon.worker.v1.RunAdminService/*       admission API (Connect, gRPC,
//	                                          gRPC-Web)
//	/typhon.worker.v1.WorkerControlService/*  each run's worker API, routed by
//	                                          the run the caller's token is
//	                                          scoped to
//	GET /api/runs                       every run as JSON (admin token)
//	GET /api/runs/{run}                 one run as JSON (admin or that run's token)
//	GET /api/status                     the status of the run the token names
//	GET /runs/{run}/                    the dashboard page (the same for any id)
//	/runs/{run}/*                       that run's /api/status, /metrics and API
//	                                    (that run's viewer token or above, or admin)
//	GET /metrics                        the Host's gauges and every listed run's
//	                                    controller gauges with a run label (admin
//	                                    token or MetricsToken)
//	GET /healthz                        200 while serving
//	GET /                               the dashboard (asks for a run token)
func (h *Host) Handler() http.Handler {
	mux := http.NewServeMux()
	// CreateRun counts every refusal by reason; one the validator makes
	// is an invalid request, as the handler would have counted it.
	srv := connect.NewServer(validateRequests(func(procedure string) {
		if procedure == workerv1connect.RunAdminServiceCreateRunProcedure {
			h.countRefused("invalid")
		}
	}))
	workerv1connect.RegisterRunAdminServiceHandler(srv, &runAdminService{h: h})
	admin := http.NewServeMux()
	connecthttp.Mount(admin, srv, connecthttp.WithReadMaxBytes(h.opts.MaxPlanBytes+(1<<20)))
	mux.Handle("/"+workerv1connect.RunAdminServiceName+"/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Authenticate before the body is read: a CreateRun body may be
		// large, and only an admin may send one.
		if !h.adminOK(headerToken(r.Header)) && r.URL.Path != workerv1connect.RunAdminServiceGetRunProcedure && r.URL.Path != workerv1connect.RunAdminServiceCancelRunProcedure {
			writeConnectError(w, http.StatusUnauthorized, "unauthenticated", "admin token required")
			return
		}
		limit := int64(smallRequestBytes)
		if r.URL.Path == workerv1connect.RunAdminServiceCreateRunProcedure {
			limit = int64(h.opts.MaxPlanBytes) + (1 << 20)
		}
		r.Body = http.MaxBytesReader(w, r.Body, limit)
		admin.ServeHTTP(w, r)
	}))
	reject := connect.NewServer()
	workerv1connect.RegisterWorkerControlServiceHandler(reject, rejectWorkerControl{})
	rejectMux := http.NewServeMux()
	connecthttp.Mount(rejectMux, reject)
	byToken := func(w http.ResponseWriter, req *http.Request) {
		r := h.lookup(TokenRun(headerToken(req.Header)))
		if r == nil {
			if strings.HasPrefix(req.URL.Path, "/"+workerv1connect.WorkerControlServiceName+"/") {
				req.Body = http.MaxBytesReader(w, req.Body, smallRequestBytes)
				rejectMux.ServeHTTP(w, req)
				return
			}
			http.Error(w, "unknown run or bad token", http.StatusUnauthorized)
			return
		}
		_, handler := h.view(r)
		if handler == nil {
			h.serveWithoutManager(w, req, r, "")
			return
		}
		handler.ServeHTTP(w, req)
	}
	mux.HandleFunc("/"+workerv1connect.WorkerControlServiceName+"/", byToken)
	mux.HandleFunc("GET /api/status", byToken)
	mux.HandleFunc("GET /api/runs", h.serveRuns)
	mux.HandleFunc("GET /api/runs/{run}", h.serveRun)
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, req *http.Request) {
		if !h.metricsOK(headerToken(req.Header)) {
			http.Error(w, "admin or metrics token required", http.StatusUnauthorized)
			return
		}
		h.serveMetrics(w, req)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok\n") })
	mux.HandleFunc("/runs/{run}/", func(w http.ResponseWriter, req *http.Request) {
		id := req.PathValue("run")
		// The dashboard page is the same for every run and asks for the
		// token in the browser, so it is served for any id: whether a run
		// exists is not told to a caller without its token.
		if req.Method == http.MethodGet && req.URL.Path == "/runs/"+id+"/" {
			serveDashboard(w)
			return
		}
		// Everything else (status, metrics, the run's API) needs a token
		// that may read this run, or the admin token. An unknown run and
		// a bad token get the same answer.
		r := h.lookup(id)
		tok := headerToken(req.Header)
		if r == nil || !h.adminOK(tok) && !runTokenOK(r, tok, ActionRead) {
			http.Error(w, "unknown run or bad token", http.StatusUnauthorized)
			return
		}
		_, handler := h.view(r)
		if handler == nil {
			h.serveWithoutManager(w, req, r, "/runs/"+id)
			return
		}
		http.StripPrefix("/runs/"+id, handler).ServeHTTP(w, req)
	})
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) { serveDashboard(w) })
	return mux
}

func serveDashboard(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'")
	_, _ = io.WriteString(w, dashboardHTML)
}

// metricsOK reports whether tok may scrape the Host's /metrics: the admin
// token, or --metrics-token when one is set.
func (h *Host) metricsOK(tok string) bool {
	if tok == "" {
		return false
	}
	if m := h.opts.MetricsToken; m != "" && subtle.ConstantTimeCompare([]byte(tok), []byte(m)) == 1 {
		return true
	}
	return h.adminOK(tok)
}

func writeConnectError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `{"code":%q,"message":%q}`, code, msg)
}

// rejectWorkerControl answers a WorkerControlService call whose token names no
// run of the Host: Unauthenticated, in the caller's protocol. A worker does
// not retry it.
type rejectWorkerControl struct {
	workerv1connect.UnimplementedWorkerControlServiceHandler
}

// errNoRun is word for word what a run's own Manager answers a forged
// token (Unauthenticated, ErrBadToken), so the answer does not tell a
// caller without credentials which run ids are active.
var errNoRun = connect.NewError(connect.CodeUnauthenticated, ErrBadToken.Error())

func (rejectWorkerControl) RegisterWorker(context.Context, *workerv1.RegisterWorkerRequest) (*workerv1.RegisterWorkerResponse, error) {
	return nil, errNoRun
}

func (rejectWorkerControl) OpenSession(context.Context, workerv1connect.WorkerControlServiceOpenSessionServerStream) error {
	return errNoRun
}

func (rejectWorkerControl) UploadEvidence(context.Context, workerv1connect.WorkerControlServiceUploadEvidenceServerStream) (*workerv1.UploadEvidenceResponse, error) {
	return nil, errNoRun
}

func (rejectWorkerControl) ImportEvidence(context.Context, *workerv1.ImportEvidenceRequest) (*workerv1.ImportEvidenceResponse, error) {
	return nil, errNoRun
}

func (rejectWorkerControl) WatchRun(context.Context, *workerv1.WatchRunRequest, workerv1connect.WorkerControlServiceWatchRunServerStream) error {
	return errNoRun
}

var hostJSON = protojson.MarshalOptions{EmitUnpopulated: true}

func (h *Host) serveRuns(w http.ResponseWriter, req *http.Request) {
	if !h.adminOK(headerToken(req.Header)) {
		http.Error(w, "admin token required", http.StatusUnauthorized)
		return
	}
	writeProtoJSON(w, h.listRuns())
}

func (h *Host) serveRun(w http.ResponseWriter, req *http.Request) {
	r := h.lookup(req.PathValue("run"))
	tok := headerToken(req.Header)
	if r == nil {
		if !h.adminOK(tok) {
			http.Error(w, "unknown run or bad token", http.StatusUnauthorized)
			return
		}
		http.NotFound(w, req)
		return
	}
	if !h.adminOK(tok) && !runTokenOK(r, tok, ActionRead) {
		http.Error(w, "unknown run or bad token", http.StatusUnauthorized)
		return
	}
	writeProtoJSON(w, h.summary(r))
}

func writeProtoJSON(w http.ResponseWriter, m proto.Message) {
	raw, err := hostJSON.Marshal(m)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(raw)
}

// listRuns is every run, in the Host's order, as GET /api/runs serves
// them.
func (h *Host) listRuns() *workerv1.ListRunsResponse {
	out := &workerv1.ListRunsResponse{}
	for _, r := range h.list() {
		out.Runs = append(out.Runs, h.summary(r))
	}
	return out
}

const (
	// defaultListRunsPageSize is the ListRuns page size when the request
	// sets none.
	defaultListRunsPageSize = 100
	// maxListRunsPageSize is the largest ListRuns page.
	maxListRunsPageSize = 1000
)

// listRunsPage is one ListRuns page (AIP-158). The runs are paged over a
// stable order, newest create_time first and then run id, and page_token
// carries the key of the previous page's last run, so a run that starts,
// finishes or is admitted between pages neither repeats nor shifts the
// rest: every run that existed for the whole listing is returned exactly
// once. A run created while paging is returned only if it sorts after the
// token's key; a run dropped from retention is not. page_size 0 takes
// 100; one above 1000 is coerced to 1000; a negative one, or a token this
// controller did not issue, is InvalidArgument.
func (h *Host) listRunsPage(req *workerv1.ListRunsRequest) (*workerv1.ListRunsResponse, error) {
	size := int(req.GetPageSize())
	switch {
	case size < 0:
		return nil, connect.NewError(connect.CodeInvalidArgument, "page_size must not be negative")
	case size == 0:
		size = defaultListRunsPageSize
	case size > maxListRunsPageSize:
		size = maxListRunsPageSize
	}
	var after *runKey
	if tok := req.GetPageToken(); tok != "" {
		k, err := decodeRunKey(tok)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid page_token")
		}
		after = &k
	}
	h.mu.Lock()
	runs := make([]*hostedRun, 0, len(h.runs))
	for _, r := range h.runs {
		if r.listed && (after == nil || after.before(keyOf(r))) {
			runs = append(runs, r)
		}
	}
	h.mu.Unlock()
	sort.Slice(runs, func(i, j int) bool { return keyOf(runs[i]).before(keyOf(runs[j])) })
	out := &workerv1.ListRunsResponse{}
	end := min(size, len(runs))
	for _, r := range runs[:end] {
		out.Runs = append(out.Runs, h.summary(r))
	}
	if end < len(runs) {
		out.NextPageToken = keyOf(runs[end-1]).encode()
	}
	return out, nil
}

// runKey is a run's place in the ListRuns order: newest created first,
// then by run id. A run's key never changes, and run ids are unique among
// the listed runs, so the order is total and stable.
type runKey struct {
	createdUnixNano int64
	id              string
}

func keyOf(r *hostedRun) runKey { return runKey{createdUnixNano: r.created.UnixNano(), id: r.id} }

// before reports whether k sorts before o.
func (k runKey) before(o runKey) bool {
	if k.createdUnixNano != o.createdUnixNano {
		return k.createdUnixNano > o.createdUnixNano
	}
	return k.id < o.id
}

// runKeyTokenPrefix marks a ListRuns page token of this format.
const runKeyTokenPrefix = "r1."

// encode is k as an opaque page token: base64url of
// "r1.<created unix nano>.<run id>".
func (k runKey) encode() string {
	return base64.RawURLEncoding.EncodeToString([]byte(runKeyTokenPrefix + strconv.FormatInt(k.createdUnixNano, 10) + "." + k.id))
}

// decodeRunKey is the inverse of runKey.encode.
func decodeRunKey(tok string) (runKey, error) {
	raw, err := base64.RawURLEncoding.DecodeString(tok)
	if err != nil {
		return runKey{}, err
	}
	rest, ok := strings.CutPrefix(string(raw), runKeyTokenPrefix)
	if !ok {
		return runKey{}, errors.New("unknown page token format")
	}
	nano, id, ok := strings.Cut(rest, ".")
	if !ok || id == "" {
		return runKey{}, errors.New("page token has no run id")
	}
	n, err := strconv.ParseInt(nano, 10, 64)
	if err != nil {
		return runKey{}, err
	}
	return runKey{createdUnixNano: n, id: id}, nil
}

// runAdminService serves RunAdminService.
type runAdminService struct {
	workerv1connect.UnimplementedRunAdminServiceHandler
	h *Host
}

func (s *runAdminService) CreateRun(ctx context.Context, req *workerv1.CreateRunRequest) (*workerv1.CreateRunResponse, error) {
	if !s.h.adminOK(callToken(ctx)) {
		return nil, connect.NewError(connect.CodeUnauthenticated, ("admin token required"))
	}
	return s.h.CreateRun(req)
}

func (s *runAdminService) ListRuns(ctx context.Context, req *workerv1.ListRunsRequest) (*workerv1.ListRunsResponse, error) {
	if !s.h.adminOK(callToken(ctx)) {
		return nil, connect.NewError(connect.CodeUnauthenticated, ("admin token required"))
	}
	return s.h.listRunsPage(req)
}

func (s *runAdminService) GetRun(ctx context.Context, req *workerv1.GetRunRequest) (*workerv1.GetRunResponse, error) {
	r, err := s.h.authorizedRun(callToken(ctx), req.GetRunId(), ActionRead)
	if err != nil {
		return nil, err
	}
	return &workerv1.GetRunResponse{Run: s.h.summary(r)}, nil
}

func (s *runAdminService) CancelRun(ctx context.Context, req *workerv1.CancelRunRequest) (*workerv1.CancelRunResponse, error) {
	r, err := s.h.authorizedRun(callToken(ctx), req.GetRunId(), ActionAbort)
	if err != nil {
		return nil, err
	}
	queued := s.h.cancelQueued(r)
	if !queued {
		s.h.cancelRun(r)
	}
	logging.Event(s.h.log, slog.LevelWarn, "serve.run_cancel", "run cancel requested", slog.String(logging.KeyRunID, r.id), slog.Bool("queued", queued))
	return &workerv1.CancelRunResponse{Run: s.h.summary(r)}, nil
}

// authorizedRun is the run named id when tok is the admin token or a
// token of that run allowed action. An unknown run and a token that may
// not see it read the same to a caller without the admin token.
func (h *Host) authorizedRun(tok, id, action string) (*hostedRun, error) {
	r := h.lookup(id)
	admin := h.adminOK(tok)
	switch {
	case r == nil && admin:
		return nil, connect.NewError(connect.CodeNotFound, fmt.Sprintf("unknown run %q", id))
	case r == nil:
		return nil, connect.NewError(connect.CodeUnauthenticated, ("unknown run or bad token"))
	case admin || runTokenOK(r, tok, action):
		return r, nil
	}
	return nil, connect.NewError(connect.CodeUnauthenticated, ("unknown run or bad token"))
}

func callToken(ctx context.Context) string {
	info, ok := connect.CallInfoForServerContext(ctx)
	if !ok {
		return ""
	}
	tok, ok := strings.CutPrefix(info.RequestHeader().Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}
	return strings.TrimSpace(tok)
}

// Serve answers on lis until Shutdown, with TLS when HostOptions.TLS is set.
func (h *Host) Serve(lis net.Listener) error {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	srv := &http.Server{
		Handler:           h.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		Protocols:         protocols,
		HTTP2: &http.HTTP2Config{
			SendPingTimeout: 10 * time.Second,
			PingTimeout:     5 * time.Second,
		},
	}
	if h.opts.TLS != nil {
		protocols.SetHTTP2(true)
		srv.TLSConfig = h.opts.TLS.Clone()
	} else {
		protocols.SetUnencryptedHTTP2(true)
	}
	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		return nil
	}
	h.servers[srv] = struct{}{}
	h.mu.Unlock()
	var err error
	if h.opts.TLS != nil {
		err = srv.ServeTLS(lis, "", "")
	} else {
		err = srv.Serve(lis)
	}
	h.mu.Lock()
	delete(h.servers, srv)
	h.mu.Unlock()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown refuses new runs, ends every queued run (aborted, "cancelled
// while queued"), cancels every run in progress (a started run
// stops its load and is finished partially with what its workers upload
// within 30 seconds, so its verdict is invalid), waits for the runs'
// drivers, ends every session and stops serving. When ctx ends first the
// remaining connections are closed at once.
func (h *Host) Shutdown(ctx context.Context) error {
	h.mu.Lock()
	if !h.stopped {
		h.stopped = true
		close(h.janitor)
	}
	// Queued runs end here; a run being opened sees stopped when its
	// Manager is open and ends too.
	now := h.now()
	for _, r := range append([]*hostedRun(nil), h.queue...) {
		h.finishQueuedLocked(r, now, "cancelled while queued: the controller is shutting down")
		h.queueCancelled++
	}
	runs := make([]*hostedRun, 0, len(h.runs))
	for _, r := range h.runs {
		runs = append(runs, r)
	}
	h.unlock()
	h.janitorWG.Wait()
	for _, r := range runs {
		h.cancelRun(r)
	}
	waited := make(chan struct{})
	go func() {
		h.drivers.Wait()
		close(waited)
	}()
	select {
	case <-waited:
	case <-ctx.Done():
	}
	for _, r := range runs {
		if mgr, _ := h.view(r); mgr != nil {
			mgr.beginStop()
		}
	}
	h.mu.Lock()
	servers := make([]*http.Server, 0, len(h.servers))
	for s := range h.servers {
		servers = append(servers, s)
	}
	h.mu.Unlock()
	var errs []error
	for _, s := range servers {
		if err := s.Shutdown(ctx); err != nil {
			_ = s.Close()
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// runIDs returns the listed run ids, sorted, for metrics.
func (h *Host) runIDs() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	ids := make([]string, 0, len(h.runs))
	for id, r := range h.runs {
		if r.listed && r.mgr != nil {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}
