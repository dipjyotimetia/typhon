package cli

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/controller"
	"github.com/dipjyotimetia/typhon/internal/engine/data"
	"github.com/dipjyotimetia/typhon/internal/engine/report"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/envvar"
	"github.com/dipjyotimetia/typhon/internal/logging"
	"github.com/spf13/cobra"
)

func newController() *cobra.Command {
	var listen, secret, evidenceDir string
	var workers, maxWorkers int
	var tlsCert, tlsKey, tlsClientCA string
	var maxVU, maxArrivals uint64
	var maxSkew time.Duration
	var allowHigh bool
	var maxDur, registerTimeout, finishGrace, apdexT time.Duration
	var linger, prepareTimeout time.Duration
	var auto bool
	var leaseTTL time.Duration
	var joinNonce, htmlPath, outDir string
	var executionID, image string
	var gates []string
	var allowPause, force bool
	var maxUploads, maxUploadMiB, maxBundleMiB, maxBundleSeries int
	var maxLost float64
	var minWorkers, liveSteps int
	var resume bool
	var sharedUploads, evidenceID string
	cmd := &cobra.Command{
		Use:   "controller <scenario...>",
		Short: "Serve the worker control API for one run",
		Long: `Serve the worker control API for one run.

Interactive mode reads commands from stdin: seal (strict quorum only),
start, pause, resume, abort, finish, finish partial, phase.

--auto runs the lifecycle unattended (for CI and Kubernetes): wait for every
worker slot to register, start, wait for the hard end and all uploads, finish,
and exit with the fleet verdict code (0 pass, 1 objective fail, 2 invalid,
3 tool error). If uploads are still missing after --finish-grace, the run is
finished partially and judged invalid.

SIGINT or SIGTERM stops the load, merges the evidence the workers upload
within the grace (at most 30s) and exits 2: an interrupted run is invalid.
A second signal quits at once. Interactive input that ends (EOF) while the
run could still send load aborts it.

Each run keeps its evidence under <evidence-dir>/<plan>-<UTC time>-<suffix>/
(workers/ and merged/): a second run of the same plan never overwrites the
first, and the merged run.json carries that id as run_id and the plan name as
run_name. The run id workers and join tokens use is still the plan name.

--out copies the merged evidence to a directory that, as in ` + "`run`" + `, must be
empty or new unless --force replaces an earlier run's evidence there; it is
checked before the run starts.

By default a worker lost after the start (its slot failed over to a
replacement, or never uploaded) makes the fleet invalid. --max-lost-share F
(0 < F < 1) tolerates it: the verdict then computes the share of the plan's
load the lost slots owned over the windows that have no evidence
(lost_load_share, the worst scenario's) and is invalid only when it exceeds
F. The share is stated in the verdict and in fleet.json; nothing measured is
scaled up to stand for the lost load. A strict run with a tolerance keeps
the rest of the fleet running when a worker is lost.

--min-workers N starts a quorum: with --auto, when --register-timeout
passes and at least N of the --workers slots are registered, the run starts
with those workers. The controller re-shards the whole plan over them (each
worker gets its new binding with the start), so the target still sees the
plan's load from fewer generators; the verdict records workers_started and
fleet.json planned_workers and started_workers. Workers of a build that
cannot take a binding at start are refused while a quorum start is possible.

With --execution-id, --min-workers K seals the fleet first (ADR-031):
workers register but do not prepare; when every slot is held, or when
--register-timeout passes with at least K, the controller writes
fleet-seal.json (the started slot count and roster, with new fencing tokens)
and only then tells each sealed worker its share. The sealed workers prepare
once, for that share, within --prepare-timeout, and the start intent must
name exactly the sealed roster. Fewer than K workers, or a sealed worker
that does not prepare in time, aborts the run before any load (exit 3).
In interactive mode, seal before start.

Workers upload their evidence in 4 MiB chunks, each with its SHA-256 and
the bundle's on the last. With
--shared-upload-dir, workers that mount the same volume at the same path
(worker --shared-upload-dir) write their bundle there and send only its
file:// reference and SHA-256; the controller reads it only from inside
that directory. Either way a bundle is held to --max-upload-mib.

A pause skips arrivals, so a paused run is invalid (paused_arrival_rate)
unless --allow-pause is set.

Join tokens (typhon token --role join) carry an expiry and a nonce;
--join-nonce (or TYPHON_JOIN_NONCE) makes the controller accept only
join tokens minted with that nonce, so a token for an earlier run of the
same name cannot join this one.

--execution-id (or TYPHON_EXECUTION_ID) selects the strict profile: the
execution id, not the scenario name, is the run id, and the controller claims
<evidence-dir>/<execution id> once and for all. It refuses an execution that
was already admitted there, writes a start intent before any worker may
start, commits each worker slot's first bundle with a receipt, and publishes
final.json last. ` + "`typhon collect`" + ` reads the result back from that
directory even after this process is gone. Workers must run this build and
the same data files. See docs/strict-execution.md.

Controller state lives in memory. Without --resume a controller that
restarts loses the run (workers' leases lapse and they stop). --resume
makes the run survive a restart. In the strict profile, started again with
the same --execution-id, --evidence-dir, plan and data, the controller
rehydrates the run from the execution's journal (roster, fencing tokens,
start, uploads already committed) and finishes it; without --resume the
execution is never run again: collect it. Without --execution-id, --resume
needs --evidence-id: the run keeps a journal under
<evidence-dir>/<evidence id>/journal/ (options, start instant, roster and
fencing tokens, run state, upload receipts), and a controller started again
with the same --evidence-id, --evidence-dir, --secret, plan and options
resumes it; one with other options, plan or secret is refused (exit 3), as
is a run that never started or already finished. Either way workers are
told they may keep their load until the hard end through a controller
outage and keep retrying their upload for 10 minutes after it; each outage
is journaled (resume-NNN.json) and recorded in the verdict
(controller_outage_seconds). A resumable run never hands a started slot to
another worker: a worker lost after the start is not failed over, its slot
is missing (missing_worker_evidence, lost_load_share stated), and workers
that register after the start, spares included, are turned away (a spare
exits 0). A worker cut off from a controller that stayed up keeps its load
and, once it reaches the controller again, renews its lease at its own
fencing token and uploads. Since a slot that never uploads may have sent
its whole share, it makes the run invalid (autonomous_slot_unaccounted)
whatever --max-lost-share says. A resumed --auto controller waits for
uploads at least the lease TTL plus 10s after it is back, even past
--finish-grace. A binary that does not report its build cannot resume a
run. ` + "`typhon local`" + ` and
` + "`controller serve`" + ` do not resume runs.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			secret = resolveSecret(secret)
			if secret == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --secret or %s is required", secretEnv)}
			}
			if err := controller.CheckSecret(secret); err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: %w", err)}
			}
			if workers < 1 {
				// Without an expected count every worker would run the whole
				// plan as shard 0 of 1.
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --workers must be at least 1 (got %d); it sets how the plan is sharded", workers)}
			}
			if finishGrace == 0 {
				finishGrace = controller.DefaultFinishGrace(2*time.Minute, workers)
			}
			if maxUploads < 0 || maxUploadMiB < 1 || maxUploadMiB > 2047 || maxBundleMiB < 1 || maxBundleSeries < 1 {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --max-concurrent-uploads must be 0 or more, --max-upload-mib 1 to 2047, --max-bundle-mib and --max-bundle-series at least 1")}
			}
			if err := checkLeaseTTL(leaseTTL); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if outDir != "" {
				if err := checkFleetOutDir(outDir, force); err != nil {
					return err
				}
			}
			if joinNonce == "" {
				joinNonce = envvar.Get(joinNonceEnv)
			}
			if joinNonce != "" && !validNonce(joinNonce) {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --join-nonce must be 16-128 characters of [A-Za-z0-9._-]")}
			}
			parsedGates, err := parseGates(gates)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if err := checkMaxLostShare(maxLost); err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: %w", err)}
			}
			if minWorkers < 0 || minWorkers > workers {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --min-workers must be between 0 and --workers (%d)", workers)}
			}
			if maxArrivals > run.SafetyCap && !allowHigh {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --max-arrivals %d exceeds %d; pass --allow-high-load", maxArrivals, run.SafetyCap)}
			}
			plan, diags, err := compiler.Compile(args, compiler.Options{})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			warnHooks(cmd.ErrOrStderr(), plan, "typhon controller")
			if err := warnProfileCuts(cmd.ErrOrStderr(), plan, false); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			executionID, err = resolveExecution(executionID)
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: %w", err)}
			}
			if err := controller.CheckSharedUploadDir(sharedUploads); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if evidenceID != "" && executionID != "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --evidence-id is for a standard (non-strict) run; a strict execution's directory is its --execution-id")}
			}
			if resume && executionID == "" && evidenceID == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --resume without --execution-id needs --evidence-id, so a restarted controller finds the run's journal (see docs/adr/ADR-032.md)")}
			}
			if resume && evidenceDir == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --resume needs --evidence-dir")}
			}
			runID := controller.PlanRunID(plan)
			var dataDigest []byte
			if executionID != "" {
				if evidenceDir == "" {
					return &ExitError{Code: 3, Err: fmt.Errorf("controller: --execution-id needs --evidence-dir")}
				}
				runID = executionID
				// The submitted data, read as the workers read it (next to
				// the first scenario): workers must match it, not only
				// each other.
				dataDigest, err = data.Digest(plan, filepath.Dir(args[0]))
				if err != nil {
					return &ExitError{Code: 3, Err: fmt.Errorf("controller: %w", err)}
				}
			}
			logIDs(cmd, runID, "")
			var tlsCfg *tls.Config
			if tlsCert != "" || tlsKey != "" || tlsClientCA != "" {
				tlsCfg, err = controller.ServerTLS(tlsCert, tlsKey, tlsClientCA)
				if err != nil {
					return &ExitError{Code: 3, Err: err}
				}
			}
			lis, err := listenTCP("tcp", listen)
			if err != nil {
				return err
			}
			if tlsCfg == nil && !isLoopback(listen) {
				warnPlaintext(cmd.ErrOrStderr(), "the controller", listen)
			}
			mgr := controller.New(controller.Options{
				EngineVersion:        engineVersion(),
				PrepareTimeout:       prepareTimeout,
				TLS:                  tlsCfg,
				Dir:                  evidenceDir,
				Secret:               secret,
				ExpectedWorkers:      workers,
				MaxArrivals:          maxArrivals,
				MaxClockSkew:         maxSkew,
				LeaseTTL:             leaseTTL,
				JoinNonce:            joinNonce,
				ExecutionID:          executionID,
				Image:                image,
				DataDigest:           dataDigest,
				AllowPausedLoad:      allowPause,
				Gates:                parsedGates,
				MaxLostShare:         maxLost,
				MinWorkers:           minWorkers,
				LiveSteps:            liveStepsOption(liveSteps),
				Resume:               resume,
				EvidenceID:           evidenceID,
				SharedUploadDir:      sharedUploads,
				Logger:               logging.FromContext(cmd.Context()),
				MaxConcurrentUploads: maxUploads,
				MaxUploadBytes:       maxUploadMiB << 20,
				MaxBundleBytes:       uint64(maxBundleMiB) << 20,
				MaxBundleSeries:      maxBundleSeries,
				Limits: controller.Limits{
					MaxWorkers:      maxWorkers,
					MaxVirtualUsers: maxVU,
					MaxDuration:     maxDur,
				},
			})
			op := controller.Identity{Role: controller.RoleOperator, Subject: "cli"}
			if err := mgr.Open(op, plan); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			fmt.Fprintf(cmd.OutOrStdout(), "listening %s run %s (dashboard and /metrics on the same address)\n", lis.Addr(), runID)
			// The server and the lifecycle share one cancel scope: a server
			// that fails ends the run at once, instead of leaving it waiting
			// for workers that can no longer reach it.
			ctx, serveFailed := context.WithCancelCause(cmd.Context())
			defer serveFailed(nil)
			errCh := make(chan error, 1)
			go func() {
				err := mgr.Serve(lis)
				if err != nil && !serverClosed(err) {
					serveFailed(&ExitError{Code: 3, Err: fmt.Errorf("controller: serve: %w", err)})
				}
				errCh <- err
			}()
			tickCtx, tickStop := context.WithCancel(ctx)
			var ticker sync.WaitGroup
			ticker.Go(func() { tickManager(tickCtx, mgr, managerTickEvery) })
			defer func() {
				tickStop()
				ticker.Wait()
			}()
			var runErr error
			var endPhase controller.Phase
			if auto {
				runErr = runAuto(ctx, cmd.Context(), cmd, mgr, op, runID, registerTimeout, finishGrace, nil, minWorkers, prepareTimeout)
			} else {
				endPhase = runInteractive(ctx, cmd.Context(), cmd, mgr, op, runID, finishGrace)
			}
			// The server keeps serving while lingering, so probes, the
			// dashboard and /metrics stay up.
			lingerAfterVerdict(ctx, cmd.ErrOrStderr(), linger)
			// Shutdown lets every worker read what is still queued for it
			// (StopWorker) and lets requests under way finish.
			shutdownServer(cmd.ErrOrStderr(), mgr)
			_ = lis.Close()
			err = <-errCh
			if err != nil && !serverClosed(err) {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: serve: %w", err)}
			}
			if runErr != nil {
				return runErr
			}
			rep, ok := mgr.Report()
			if !ok {
				// A run that never started sent no load, so quitting is fine.
				// Aborted, or stdin ended mid-run: there is no verdict to
				// vouch for the load that was sent, so do not report success.
				ph, _ := mgr.Phase(runID, op)
				if ph == controller.PhaseValidated || ph == controller.PhaseCreated ||
					endPhase == controller.PhaseValidated || endPhase == controller.PhaseCreated {
					return nil
				}
				return &ExitError{Code: 2, Err: fmt.Errorf("controller: run ended in phase %s without a verdict", ph)}
			}
			if sum, ok := fleetSummary(mgr, runID); ok {
				if err := fleetOutputs(cmd.ErrOrStderr(), mgr, plan, sum, outDir, force, htmlPath, "", apdexT); err != nil {
					fmt.Fprintf(cmd.ErrOrStderr(), "controller: %v\n", err)
					// As local: a missing --html or --out fails a passing
					// run; a worse verdict keeps its own exit code.
					if rep.ExitCode == 0 {
						return &ExitError{Code: 3, Err: err}
					}
				}
			}
			if rep.ExitCode != 0 {
				return &ExitError{Code: rep.ExitCode}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&listen, "listen", "127.0.0.1:9090", "worker gRPC listen address")
	cmd.Flags().StringVar(&secret, "secret", "", "auth secret used to check bearer tokens (or set "+secretEnv+")")
	cmd.Flags().StringVar(&evidenceDir, "evidence-dir", "evidence", "directory for worker uploads and merged evidence; each run gets its own <plan>-<UTC time>-<suffix> directory under it")
	cmd.Flags().IntVar(&workers, "workers", 1, "expected worker count for shard assignment (at least 1)")
	cmd.Flags().IntVar(&maxWorkers, "max-workers", 0, "cap on active workers (0 is unset)")
	cmd.Flags().Uint64Var(&maxVU, "max-vu", 0, "cap on summed in-flight ceilings")
	cmd.Flags().DurationVar(&maxDur, "max-duration", 0, "cap on hard-end duration")
	cmd.Flags().Uint64Var(&maxArrivals, "max-arrivals", 0, "cap arrivals per scenario for the whole fleet (0 schedules what the profile needs)")
	cmd.Flags().BoolVar(&allowHigh, "allow-high-load", false, "allow --max-arrivals above 100,000,000")
	cmd.Flags().DurationVar(&leaseTTL, "lease-ttl", 0, leaseTTLHelp)
	cmd.Flags().StringVar(&joinNonce, "join-nonce", "", "accept only join tokens minted with this nonce (or set "+joinNonceEnv+")")
	cmd.Flags().BoolVar(&allowPause, "allow-pause", false, "let a run that was paused pass (by default skipped paused arrivals make it invalid)")
	cmd.Flags().StringSliceVar(&gates, "gate", nil, "override one validity gate of the fleet verdict: signal=lte:LIMIT, or signal=off; --gate ci loosens the timing gates for shared CI runners. no_load_offered and the fleet records (workers, failovers) are not gates")
	cmd.Flags().StringVar(&htmlPath, "html", "", "write an HTML report of the merged evidence")
	cmd.Flags().DurationVar(&apdexT, "apdex-t", report.DefaultApdexT, "APDEX satisfied threshold T for the --html report")
	cmd.Flags().StringVar(&outDir, "out", "", "also copy the merged evidence to this directory (must be empty or new, unless --force)")
	cmd.Flags().BoolVar(&force, "force", false, "replace an earlier run's evidence in --out")
	cmd.Flags().DurationVar(&maxSkew, "max-clock-skew", 0, "mark the fleet verdict invalid when a worker's clock offset is uncertain by more than this (0 only records it in fleet.json)")
	cmd.Flags().StringVar(&tlsCert, "tls-cert", "", "serve TLS with this PEM certificate")
	cmd.Flags().StringVar(&tlsKey, "tls-key", "", "PEM private key for --tls-cert")
	cmd.Flags().StringVar(&tlsClientCA, "tls-client-ca", "", "require worker certificates signed by this PEM CA (mutual TLS)")
	cmd.Flags().BoolVar(&auto, "auto", false, "run the lifecycle unattended and exit with the verdict code")
	cmd.Flags().DurationVar(&registerTimeout, "register-timeout", 5*time.Minute, "--auto: how long to wait for registration and strict worker preparation")
	cmd.Flags().DurationVar(&finishGrace, "finish-grace", 0, "--auto: how long after the hard end to wait for uploads (0 or unset: 2m plus 250ms per worker)")
	cmd.Flags().IntVar(&maxUploads, "max-concurrent-uploads", 0, "evidence uploads read and stored at once; "+uploadQueueHelp+" (0 is one per CPU, 4 to 16)")
	cmd.Flags().IntVar(&maxUploadMiB, "max-upload-mib", controller.DefaultMaxUploadBytes>>20, "largest worker evidence upload accepted, in MiB (workers are told the limit)")
	cmd.Flags().IntVar(&maxBundleMiB, "max-bundle-mib", controller.DefaultMaxBundleBytes>>20, "largest decompressed size of one worker bundle, in MiB")
	cmd.Flags().IntVar(&maxBundleSeries, "max-bundle-series", controller.DefaultMaxBundleSeries, "most run-total histogram series one worker bundle may carry")
	cmd.Flags().DurationVar(&linger, "linger", 0, "stay up this long after the verdict (evidence can be copied; SIGTERM ends it early)")
	cmd.Flags().StringVar(&executionID, "execution-id", "", "strict profile: run as this execution (or set "+executionEnv+"); see docs/strict-execution.md")
	cmd.Flags().StringVar(&image, "image", "", "strict profile: the container image, recorded in the admission record")
	cmd.Flags().Float64Var(&maxLost, "max-lost-share", 0, maxLostShareHelp)
	cmd.Flags().StringVar(&sharedUploads, "shared-upload-dir", "", "absolute path of a directory on a volume the workers mount at the same path: workers started with the same --shared-upload-dir write their bundles there and upload a file:// reference (checked for containment and SHA-256) instead of the bytes")
	cmd.Flags().BoolVar(&resume, "resume", false, "resume this run after a controller restart from its journal under --evidence-dir (strict: --execution-id; otherwise needs --evidence-id), let workers keep their load through a controller outage, and never hand a started slot to another worker (see above)")
	cmd.Flags().StringVar(&evidenceID, "evidence-id", "", "name this run's directory under --evidence-dir instead of a generated one; required with --resume so a restarted controller finds the run")
	cmd.Flags().IntVar(&minWorkers, "min-workers", 0, "--auto: when --register-timeout passes with at least this many of --workers registered, start with them and re-shard the plan over them (0: wait for every worker); a strict execution seals the fleet first (see above)")
	cmd.Flags().DurationVar(&prepareTimeout, "prepare-timeout", controller.DefaultPrepareTimeout, "--auto, strict with --min-workers: how long the sealed workers may take to prepare after the fleet is sealed (the sealed workers wait this long, plus the start lead and a minute, for their start)")
	cmd.Flags().IntVar(&liveSteps, "live-steps", controller.DefaultLiveSteps, liveStepsHelp)
	// A multi-run controller and its client commands (ADR-030).
	cmd.AddCommand(withLogging(newControllerServe(), "controller"), newControllerSubmit(), newControllerRuns(), newControllerCancel())
	return cmd
}

// liveStepsHelp is the --live-steps help on controller, local and serve.
const liveStepsHelp = "live per-step fleet p50/p95/p99 (dashboard, /api/status, /metrics) for this many steps, those with the most operations since the start (0 turns it off; at most 100)"

// liveStepsOption maps the --live-steps flag (0 is off) onto
// controller.Options.LiveSteps (0 is the default, negative is off).
func liveStepsOption(n int) int {
	if n <= 0 {
		return -1
	}
	return n
}

// leaseTTLHelp is the --lease-ttl help shared by controller, local and
// controller serve, which all size the default with
// controller.FleetLeaseTTL.
const leaseTTLHelp = "how long a worker's lease outlives its last heartbeat before its slot fails over (0 is 3 heartbeats, at least 5s, plus 1s per 100 workers past 100, at most 15s)"

// uploadQueueHelp is the shared end of the --max-concurrent-uploads help.
const uploadQueueHelp = "the rest queue and keep their place"

// maxLostShareHelp is the --max-lost-share help on controller and local.
const maxLostShareHelp = "tolerate lost workers: the fleet is invalid only when the share of the plan's load lost workers owned over windows with no evidence exceeds this fraction (0, the default, makes any lost worker invalid)"

// checkMaxLostShare accepts 0 (no tolerance) up to, not including, 1.
func checkMaxLostShare(f float64) error {
	if !(f >= 0 && f < 1) {
		return fmt.Errorf("--max-lost-share must be at least 0 and under 1 (got %g)", f)
	}
	return nil
}

// shutdownGrace bounds how long the controller waits, as it exits, for
// workers to read their last frames and for requests under way to end.
const shutdownGrace = 10 * time.Second

// shutdownServer stops mgr's server gracefully, within shutdownGrace.
func shutdownServer(errOut io.Writer, mgr *controller.Manager) {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	if err := mgr.Shutdown(ctx); err != nil {
		fmt.Fprintf(errOut, "controller: shutdown: %v\n", err)
	}
}

// abandonRun ends a run nobody can drive any more: one that could still
// send load is aborted, one waiting to finish is failed, so no worker is
// left running unattended.
func abandonRun(errOut io.Writer, mgr *controller.Manager, op controller.Identity, runID string, ph controller.Phase, why string) {
	switch ph {
	case controller.PhaseValidated, controller.PhaseRunning, controller.PhasePaused:
		fmt.Fprintf(errOut, "controller: %s in phase %s; aborting the run\n", why, ph)
		if err := mgr.Abort(op, runID); err != nil {
			fmt.Fprintln(errOut, err.Error())
		}
	case controller.PhaseFinalizing:
		fmt.Fprintf(errOut, "controller: %s before finish; failing the run\n", why)
		_ = mgr.Fail(op, runID)
	}
}

// runInteractive reads operator commands from stdin until EOF, a signal
// (sig ends) or the end of ctx (the server failed). It returns the phase
// the run was in when input ended, before anything was done about it.
// Input that ends (EOF), or a server that fails, while workers could still
// be sending load aborts the run, so no worker is left running unattended;
// a signal interrupts it the way --auto does (stop load, collect evidence,
// finish partially, invalid).
func runInteractive(ctx, sig context.Context, cmd *cobra.Command, mgr *controller.Manager, op controller.Identity, runID string, grace time.Duration) controller.Phase {
	lines := make(chan string)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(cmd.InOrStdin())
		for sc.Scan() {
			select {
			case lines <- sc.Text():
			case <-ctx.Done():
				return
			}
		}
	}()
	errOut := cmd.ErrOrStderr()
	for {
		var line string
		var ok bool
		select {
		case <-ctx.Done():
			ph, _ := mgr.Phase(runID, op)
			if sig != nil && sig.Err() == nil {
				// The server failed: no worker can upload what an
				// interrupt would wait for.
				abandonRun(errOut, mgr, op, runID, ph, "the server failed")
				return ph
			}
			interruptRun(cmd, mgr, op, runID, grace, nil)
			return ph
		case line, ok = <-lines:
		}
		if !ok {
			ph, _ := mgr.Phase(runID, op)
			abandonRun(errOut, mgr, op, runID, ph, "input ended")
			return ph
		}
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		var call error
		switch fields[0] {
		case "seal":
			call = mgr.Seal(op, runID)
			if call == nil {
				p := mgr.Progress(time.Now())
				fmt.Fprintf(errOut, "sealed the fleet with %d of %d workers; start once every sealed worker has prepared\n", p.Slots, p.Planned)
			}
		case "start":
			call = mgr.Start(op, runID)
		case "pause":
			call = mgr.Pause(op, runID)
			if call == nil {
				fmt.Fprintln(errOut, "paused: arrivals skipped while paused make the verdict invalid unless the controller runs with --allow-pause")
			}
		case "resume":
			call = mgr.Resume(op, runID)
		case "abort":
			call = mgr.Abort(op, runID)
		case "finish":
			if len(fields) > 1 && fields[1] == "partial" {
				call = mgr.FinishPartial(op, runID)
			} else {
				call = mgr.Finish(op, runID)
			}
			if call == nil {
				printVerdict(cmd, mgr)
			}
		case "phase":
			ph, err := mgr.Phase(runID, op)
			if err != nil {
				call = err
				break
			}
			fmt.Fprintln(cmd.OutOrStdout(), ph)
		default:
			fmt.Fprintf(errOut, "unknown command %s\n", fields[0])
		}
		if call != nil {
			fmt.Fprintln(errOut, call.Error())
		}
	}
}

// interruptGraceCap bounds how long an interrupted run waits for uploads.
const interruptGraceCap = 30 * time.Second

// interruptRun handles SIGINT/SIGTERM. A run that has started stops its
// load (every worker gets AbortScenario and uploads what it measured), the
// uploads that arrive within the grace are merged, and the run is
// finished partially with an invalid verdict (run_interrupted). A run
// that has not started is aborted. A second signal kills the process.
func interruptRun(cmd *cobra.Command, mgr *controller.Manager, op controller.Identity, runID string, grace time.Duration, lost func() int) {
	errOut := cmd.ErrOrStderr()
	if lost == nil {
		lost = func() int { return 0 }
	}
	ph, _ := mgr.Phase(runID, op)
	switch ph {
	case controller.PhaseRunning, controller.PhasePaused, controller.PhaseFinalizing:
	default:
		fmt.Fprintf(errOut, "controller: interrupted in phase %s; aborting\n", ph)
		_ = mgr.Abort(op, runID)
		return
	}
	if grace <= 0 || grace > interruptGraceCap {
		grace = interruptGraceCap
	}
	fmt.Fprintf(errOut, "controller: interrupted; stopping load and collecting evidence for up to %s (signal again to quit at once)\n", grace)
	if err := mgr.Interrupt(op, runID); err != nil {
		fmt.Fprintln(errOut, err.Error())
	}
	deadline := time.Now().Add(grace)
	for time.Now().Before(deadline) {
		p := mgr.Progress(time.Now())
		if p.Slots > 0 && p.Uploaded+p.Lost+lost() >= p.Slots {
			break
		}
		if p.Slots == 0 && p.Uploaded > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := mgr.FinishPartial(op, runID); err != nil {
		fmt.Fprintln(errOut, err.Error())
		return
	}
	printVerdict(cmd, mgr)
}

// runAuto drives one run to completion without an operator.
// lost, when not nil, counts worker slots known to be gone for good after
// the start (a local worker process that died): runAuto stops waiting for
// their uploads and finishes partially, so the verdict is invalid.
// When sig ends (SIGINT/SIGTERM) the run is interrupted: see interruptRun.
// It then returns nil, and the verdict (invalid) says how the run ended.
//
// minWorkers > 0 allows a quorum start: when the register timeout passes
// with at least that many workers registered, the run starts with them
// (the controller re-shards the plan over them). A strict quorum seals its
// fleet then (or as soon as every slot is held) and waits up to
// prepareTimeout for the sealed workers to prepare (ADR-031).
func runAuto(ctx, sig context.Context, cmd *cobra.Command, mgr *controller.Manager, op controller.Identity, runID string, registerTimeout, finishGrace time.Duration, lost func() int, minWorkers int, prepareTimeout time.Duration) error {
	if lost == nil {
		lost = func() int { return 0 }
	}
	if prepareTimeout <= 0 {
		prepareTimeout = controller.DefaultPrepareTimeout
	}
	out := cmd.OutOrStdout()
	poll := func(until time.Time, done func(controller.Progress) bool) (controller.Progress, bool, error) {
		t := time.NewTicker(200 * time.Millisecond)
		defer t.Stop()
		for {
			p := mgr.Progress(time.Now())
			if done(p) {
				return p, true, nil
			}
			if !until.IsZero() && time.Now().After(until) {
				return p, false, nil
			}
			select {
			case <-ctx.Done():
				return p, false, context.Cause(ctx)
			case <-t.C:
			}
		}
	}
	abort := func(err error) error {
		if sig != nil && sig.Err() != nil {
			interruptRun(cmd, mgr, op, runID, finishGrace, lost)
			if _, ok := mgr.Report(); ok {
				return nil
			}
			return &ExitError{Code: 2, Err: fmt.Errorf("controller: interrupted before the run produced a verdict")}
		}
		_ = mgr.Abort(op, runID)
		if ee, ok := errors.AsType[*ExitError](err); ok {
			return ee
		}
		return &ExitError{Code: 3, Err: err}
	}

	if p := mgr.Progress(time.Now()); p.Phase == controller.PhaseRunning || p.Phase == controller.PhasePaused || p.Phase == controller.PhaseFinalizing {
		// A resumed execution: it started under an earlier controller.
		fmt.Fprintf(out, "resumed %d workers; hard end %s\n", p.Slots, p.Deadline.Format(time.RFC3339))
		return awaitUploads(ctx, cmd, mgr, op, runID, p, finishGrace, lost, poll, abort)
	}
	p, ok, err := poll(time.Now().Add(registerTimeout), func(p controller.Progress) bool {
		if p.NeedsSeal {
			// A strict quorum: nobody prepares before the seal.
			return p.Registered >= p.Slots
		}
		if p.RequiresPrepare {
			return p.Prepared >= p.Slots
		}
		return p.Registered >= p.Slots
	})
	if err != nil {
		return abort(err)
	}
	if p.NeedsSeal {
		if !ok && p.Registered < minWorkers {
			return abort(fmt.Errorf("controller: %d of %d workers registered within %s, under --min-workers %d; the fleet was not sealed", p.Registered, p.Slots, registerTimeout, minWorkers))
		}
		if err := mgr.Seal(op, runID); err != nil {
			return abort(err)
		}
		p = mgr.Progress(time.Now())
		fmt.Fprintf(cmd.ErrOrStderr(), "controller: sealed the fleet with %d of %d workers (--min-workers %d); waiting up to %s for them to prepare\n", p.Slots, p.Planned, minWorkers, prepareTimeout)
		p, ok, err = poll(time.Now().Add(prepareTimeout), func(p controller.Progress) bool { return p.Prepared >= p.Slots })
		if err != nil {
			return abort(err)
		}
		if !ok {
			return abort(fmt.Errorf("controller: %d of %d sealed workers prepared within %s (--prepare-timeout)", p.Prepared, p.Slots, prepareTimeout))
		}
	}
	if !ok && minWorkers > 0 && !p.RequiresPrepare && p.Registered >= minWorkers {
		fmt.Fprintf(cmd.ErrOrStderr(), "controller: %d of %d workers registered within %s; starting with them (--min-workers %d)\n", p.Registered, p.Slots, registerTimeout, minWorkers)
		ok = true
	}
	if !ok {
		if p.RequiresPrepare {
			return abort(fmt.Errorf("controller: %d of %d workers prepared within %s (%d registered)", p.Prepared, p.Slots, registerTimeout, p.Registered))
		}
		return abort(fmt.Errorf("controller: %d of %d workers registered within %s", p.Registered, p.Slots, registerTimeout))
	}
	if err := mgr.Start(op, runID); err != nil {
		return abort(err)
	}
	p = mgr.Progress(time.Now())
	fmt.Fprintf(out, "started %d workers; hard end %s\n", p.Slots, p.Deadline.Format(time.RFC3339))
	return awaitUploads(ctx, cmd, mgr, op, runID, p, finishGrace, lost, poll, abort)
}

// uploadWaitUntil is how long a driver waits for a started run's
// uploads: the deadline plus the finish grace, and for a resumed
// controller at least until its workers, which kept their load through
// the outage, could reconnect and upload (Progress.ReconnectBy), even
// when it came back after the finish grace.
func uploadWaitUntil(p controller.Progress, finishGrace time.Duration) time.Time {
	until := p.Deadline.Add(finishGrace)
	if p.ReconnectBy.After(until) {
		until = p.ReconnectBy
	}
	return until
}

// awaitUploads waits for a started run's uploads, finishes it (partially
// when some never came) and prints the verdict.
func awaitUploads(_ context.Context, cmd *cobra.Command, mgr *controller.Manager, op controller.Identity, runID string, p controller.Progress, finishGrace time.Duration, lost func() int,
	poll func(time.Time, func(controller.Progress) bool) (controller.Progress, bool, error), abort func(error) error) error {
	// A strict run that lost a worker stops at once: the lost slots'
	// uploads never come, so stop waiting when the rest are in.
	p, ok, err := poll(uploadWaitUntil(p, finishGrace), func(p controller.Progress) bool { return p.Uploaded+p.Lost+lost() >= p.Slots })
	if err != nil {
		return abort(err)
	}
	if ok && p.Uploaded < p.Slots {
		fmt.Fprintf(cmd.ErrOrStderr(), "controller: %d of %d workers were lost; finishing partially\n", p.Slots-p.Uploaded, p.Slots)
		err = mgr.FinishPartial(op, runID)
	} else if ok {
		err = mgr.Finish(op, runID)
	} else {
		fmt.Fprintf(cmd.ErrOrStderr(), "controller: %d of %d uploads after the grace period; finishing partially\n", p.Uploaded, p.Slots)
		err = mgr.FinishPartial(op, runID)
	}
	if err != nil {
		return &ExitError{Code: 3, Err: err}
	}
	printVerdict(cmd, mgr)
	return nil
}

func printVerdict(cmd *cobra.Command, mgr *controller.Manager) {
	rep, ok := mgr.Report()
	if !ok {
		return
	}
	out := cmd.OutOrStdout()
	fmt.Fprintf(out, "verdict exit=%d invalid=%t objective_fail=%t journey_fail=%t\n", rep.ExitCode, rep.Invalid, rep.ObjectiveFail, rep.JourneyFail)
	for i := range rep.Validity {
		v := &rep.Validity[i]
		switch {
		case !v.Passed:
			fmt.Fprintf(out, "  invalid: %s observed=%g limit=%g\n", v.Signal, v.Observed, v.Limit)
		case v.Signal == controller.LostLoadShare:
			// A tolerated loss is still stated: the verdict covers less
			// than the plan's load.
			fmt.Fprintf(out, "  tolerated: %s observed=%g limit=%g\n", v.Signal, v.Observed, v.Limit)
		}
	}
	for i := range rep.Objectives {
		o := &rep.Objectives[i]
		if !o.Passed {
			fmt.Fprintf(out, "  objective failed: %s %s observed=%g limit=%g\n", o.MetricKey, o.Statistic, o.Observed, o.Limit)
		}
	}
}

// managerTickEvery is how often the CLI drives Manager.Tick, which expires
// leases and moves a run past its hard end to finalizing.
const managerTickEvery = time.Second

// tickManager calls mgr.Tick every interval until ctx ends.
func tickManager(ctx context.Context, mgr *controller.Manager, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			_ = mgr.Tick(now)
		}
	}
}

// serverClosed reports whether err from Manager.Serve only says that the
// listener or server was shut down on purpose (Stop, or the listener
// closed first), which is how every controller run ends.
func serverClosed(err error) bool {
	return errors.Is(err, net.ErrClosed) || errors.Is(err, http.ErrServerClosed)
}

// isLoopback reports whether a listen address only accepts local clients.
func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
