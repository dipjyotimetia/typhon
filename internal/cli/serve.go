package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"connectrpc.com/connect/v2"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/controller"
	"github.com/dipjyotimetia/typhon/internal/engine/data"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/envvar"
	"github.com/dipjyotimetia/typhon/internal/logging"
	"github.com/dipjyotimetia/typhon/internal/pbtime"
	"github.com/dipjyotimetia/typhon/internal/plantoken"
	"github.com/spf13/cobra"
)

// adminTokenEnv names the admin token for submit, runs and cancel.
const adminTokenEnv = "TYPHON_ADMIN_TOKEN"

// newControllerServe is `typhon controller serve`: a multi-run controller.
func newControllerServe() *cobra.Command {
	var listen, secret, evidenceDir, stateDir string
	var tlsCert, tlsKey, tlsClientCA string
	var liveSteps int
	var maxRuns, maxWorkers, maxUploads, maxUploadMiB, maxBundleMiB, maxBundleSeries, retain, maxPlanMiB int
	var memMiB, evMiB uint64
	var retainFor, leaseTTL, maxSkew, maxDur time.Duration
	var maxVU uint64
	var sharedUploads, metricsToken string
	var maxQueued int
	var queueTimeout time.Duration
	var quotaFile string
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Host many runs, for many teams, behind one controller",
		Long: `Serve a multi-run controller: one listener in front of many concurrent runs,
each with its own plan, run id, credentials, evidence directory and worker
fleet (ADR-030). One controller per run (typhon controller <scenario>) is
still the simplest model; serve is for a team or platform that runs many
tests and wants one place to admit, list and cancel them.

The admin token is an operator token signed with --secret (or ` + secretEnv + `):
  typhon token --role operator --subject admin
It admits runs (typhon controller submit, or the RunAdmin Connect/gRPC
service), lists them (typhon controller runs, GET /api/runs) and cancels
them (typhon controller cancel). It is good on no run's worker API.

Each admitted run gets a random secret of its own and three tokens scoped
to it: a join token for its workers (typhon worker --token), a viewer token
(WatchRun, /api/status, /runs/<run>/ dashboard) and an operator token (also
cancels the run). The controller routes every worker call by the run its
token names and checks the token against that run's secret, so a token of
one run can never register, upload or read on another. The run id is the
plan name (or a suffixed one when a run of that plan is already in
progress; workers take it from their join token), or the execution id for
a strict run. A plan's data sources must be among its submitted files: a
location that is absolute or leaves them is refused.

Each run is driven as controller --auto drives one: it waits for its
workers (or --min-workers of them), starts, waits for the hard end and the
uploads, and is finished with the same verdict a single-run controller
gives; serve adds no tolerance. Evidence goes to <evidence-dir>/<evidence
id>/ (strict: <evidence-dir>/<execution id>/) and stays there.

Admission is fail-closed: a run that does not fit is refused, or with
--max-queued it waits in the queue. A run does not fit when --max-runs are
in progress, when its reservation does not fit the budgets, or when its
team's quota (--quota-file) is used up; one that asks for more workers
than --max-workers-per-run, or that could never fit a budget or its
team's quota, is refused at once. Each run in progress reserves memory for
its upload buffers (--max-concurrent-uploads per run times
--max-upload-mib), 64 MiB for its merge and 256 KiB per worker, from
--memory-budget-mib; and, with --evidence-budget-mib, workers times
--max-upload-mib of evidence. A finished run releases both.

Queue (ADR-033, off unless --max-queued is above 0): a queued run has its
plan compiled and its run id, evidence id and tokens, but no evidence
directory, claim or reservation until it leaves the queue; its register
timeout counts from then. Each team's runs leave in submission order;
between teams, the team with the fewest runs in progress for its weight
goes first. A run that the memory or evidence budget keeps out when its
turn comes is never overtaken: no run submitted after it is admitted
first. A run held by --max-runs waits like any other, and the fair order
picks the next when a run ends. A run that only its team's quota keeps out
holds up only its team. A run leaves the queue unadmitted (aborted, no
verdict) after --queue-timeout or a submit's shorter --queue-timeout, when
it is cancelled, or when the controller stops; a strict execution that
ended in the queue may be submitted again. Workers started for a
queued run keep retrying their registration until it is admitted. The
queue is in memory: a controller that restarts loses it.

Quotas (--quota-file, YAML, reloaded on SIGHUP; a file that does not
parse, holds more than one document, or sets no default and lists no
team, such as an empty one, is refused at start and ignored with an error
logged on reload, so a file caught half rewritten never lifts a quota):
  default: {max_runs: 2, max_workers: 200, memory_mib: 2048, evidence_mib: 20480, max_queued: 5}
  teams:
    payments: {max_runs: 4, max_workers: 1000, weight: 2}
    search: {max_runs: 0}
An omitted limit is unlimited and 0 allows none; weight (default 1) is the
team's fair share. default applies to each unlisted team separately and
to runs with no team. Unknown keys are errors. The team is the label the
submitter sets (submit --team): quotas share capacity between callers who
all hold the admin token, and are not a security boundary. Lowering a
quota never touches runs in progress; a queued run it could never admit is
aborted.

Finished runs stay listed for --retain-for, at most --retain-finished of
them; older ones are dropped from memory (their evidence stays on disk).

/metrics has the controller's own gauges (typhon_serve_*) and every listed
run's controller gauges with a run label, so the label's cardinality is
bounded by --max-runs plus --retain-finished. It names every team's runs,
so it needs the admin token or --metrics-token (or ` + metricsTokenEnv + `) as a
bearer token. /runs/<run>/metrics and /runs/<run>/api/status need that
run's viewer or operator token (or the admin token); an unknown run and a
bad token get the same 401.

SIGINT or SIGTERM ends every queued run, cancels every run in progress (a
started run stops its load and is finished partially, invalid) and exits.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			secret = resolveSecret(secret)
			if secret == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller serve: --secret or %s is required", secretEnv)}
			}
			if metricsToken == "" {
				metricsToken = os.Getenv(metricsTokenEnv)
			}
			if maxUploads < 0 || maxUploadMiB < 1 || maxUploadMiB > 2047 || maxBundleMiB < 1 || maxBundleSeries < 1 {
				return &ExitError{Code: 3, Err: errors.New("controller serve: --max-concurrent-uploads must be 0 or more, --max-upload-mib 1 to 2047, --max-bundle-mib and --max-bundle-series at least 1")}
			}
			if maxRuns < 1 || maxWorkers < 1 || retain < 1 || memMiB < 1 || maxPlanMiB < 1 {
				return &ExitError{Code: 3, Err: errors.New("controller serve: --max-runs, --max-workers-per-run, --retain-finished, --memory-budget-mib and --max-plan-mib must be at least 1")}
			}
			if err := checkLeaseTTL(leaseTTL); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if maxQueued < 0 || queueTimeout <= 0 {
				return &ExitError{Code: 3, Err: errors.New("controller serve: --max-queued must be 0 or more and --queue-timeout above 0")}
			}
			var quotas *controller.Quotas
			if quotaFile != "" {
				q, err := controller.LoadQuotas(quotaFile)
				if err != nil {
					return &ExitError{Code: 3, Err: fmt.Errorf("controller serve: %w", err)}
				}
				quotas = q
			}
			if err := controller.CheckSharedUploadDir(sharedUploads); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			tlsCfg, err := serverTLS(controller.ServerTLSFiles{Cert: tlsCert, Key: tlsKey, ClientCA: tlsClientCA})
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			host, err := controller.NewHost(controller.HostOptions{
				Secret:               secret,
				MetricsToken:         metricsToken,
				Dir:                  evidenceDir,
				StateDir:             stateDir,
				MaxRuns:              maxRuns,
				MaxWorkersPerRun:     maxWorkers,
				MemoryBudgetBytes:    memMiB << 20,
				EvidenceBudgetBytes:  evMiB << 20,
				RetainFinished:       retain,
				RetainFor:            retainFor,
				MaxPlanBytes:         maxPlanMiB << 20,
				TLS:                  tlsCfg,
				EngineVersion:        engineVersion(),
				MaxUploadBytes:       maxUploadMiB << 20,
				MaxConcurrentUploads: maxUploads,
				MaxBundleBytes:       uint64(maxBundleMiB) << 20,
				MaxBundleSeries:      maxBundleSeries,
				LeaseTTL:             leaseTTL,
				MaxClockSkew:         maxSkew,
				SharedUploadDir:      sharedUploads,
				LiveSteps:            liveStepsOption(liveSteps),
				Limits:               controller.Limits{MaxVirtualUsers: maxVU, MaxDuration: maxDur},
				Compile:              compileHostedPlan,
				ParseGates:           parseGates,
				Logger:               logging.FromContext(cmd.Context()),
				MaxQueued:            maxQueued,
				QueueTimeout:         queueTimeout,
				Quotas:               quotas,
			})
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if quotaFile != "" {
				stopReload := reloadQuotasOnHangup(cmd.Context(), host, quotaFile, cmd.ErrOrStderr())
				defer stopReload()
			}
			lis, err := listenTCP("tcp", listen)
			if err != nil {
				_ = host.Shutdown(context.Background())
				return err
			}
			if tlsCfg == nil && !isLoopback(listen) {
				warnPlaintext(cmd.ErrOrStderr(), "the controller", listen)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "serving runs on %s (admin API, worker API, /api/runs, /metrics)\n", lis.Addr())
			ctx, stop := signalContext(cmd.Context())
			defer stop()
			errCh := make(chan error, 1)
			go func() { errCh <- host.Serve(lis) }()
			var serveErr error
			select {
			case <-ctx.Done():
			case serveErr = <-errCh:
			}
			fmt.Fprintln(cmd.ErrOrStderr(), "controller serve: stopping; cancelling runs in progress")
			sctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			if err := host.Shutdown(sctx); err != nil {
				fmt.Fprintf(cmd.ErrOrStderr(), "controller serve: shutdown: %v\n", err)
			}
			_ = lis.Close()
			if serveErr == nil {
				serveErr = <-errCh
			}
			if serveErr != nil && !serverClosed(serveErr) {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller serve: %w", serveErr)}
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&listen, "listen", "127.0.0.1:9090", "listen address for the admin API, every run's worker API, status and /metrics")
	f.StringVar(&secret, "secret", "", "admin secret, at least 32 bytes, that signs the admin token (or set "+secretEnv+"); each run gets its own random secret")
	f.StringVar(&evidenceDir, "evidence-dir", "evidence", "evidence root: each run writes <evidence-dir>/<evidence id>/ (strict: <execution id>/)")
	f.StringVar(&stateDir, "state-dir", "", "where submitted plans are kept while their run is listed (default <evidence-dir>/.typhon-serve)")
	f.IntVar(&maxRuns, "max-runs", controller.DefaultHostMaxRuns, "most runs in progress at once; more are refused, or queued with --max-queued")
	f.IntVar(&maxQueued, "max-queued", 0, "runs that may wait for capacity; 0 refuses a run that does not fit now")
	f.DurationVar(&queueTimeout, "queue-timeout", controller.DefaultHostQueueTimeout, "longest a run waits in the queue; a submit may ask for less")
	f.StringVar(&quotaFile, "quota-file", "", "per-team quotas (YAML, see above); reloaded on SIGHUP")
	f.IntVar(&maxWorkers, "max-workers-per-run", controller.DefaultHostMaxWorkersPerRun, "most worker slots one run may ask for")
	f.Uint64Var(&memMiB, "memory-budget-mib", controller.DefaultHostMemoryBudget>>20, "memory the runs in progress reserve from, in MiB; a run that does not fit is refused or queued")
	f.Uint64Var(&evMiB, "evidence-budget-mib", 0, "evidence the runs in progress may write, counted as workers times --max-upload-mib, in MiB (0 does not cap it)")
	f.IntVar(&retain, "retain-finished", controller.DefaultHostRetainFinished, "finished runs kept listed (evidence stays on disk regardless)")
	f.DurationVar(&retainFor, "retain-for", controller.DefaultHostRetainFor, "how long a finished run stays listed")
	f.IntVar(&maxPlanMiB, "max-plan-mib", controller.DefaultHostMaxPlanBytes>>20, "largest submitted plan (scenarios and data files), in MiB")
	f.StringVar(&tlsCert, "tls-cert", "", "serve TLS with this PEM certificate")
	f.StringVar(&tlsKey, "tls-key", "", "PEM private key for --tls-cert")
	f.StringVar(&tlsClientCA, "tls-client-ca", "", "require client certificates signed by this PEM CA (mutual TLS)")
	f.IntVar(&maxUploads, "max-concurrent-uploads", controller.DefaultHostUploadsPerRun, "evidence uploads each run reads and stores at once; "+uploadQueueHelp)
	f.IntVar(&maxUploadMiB, "max-upload-mib", controller.DefaultMaxUploadBytes>>20, "largest worker evidence upload accepted, in MiB")
	f.IntVar(&maxBundleMiB, "max-bundle-mib", controller.DefaultMaxBundleBytes>>20, "largest decompressed size of one worker bundle, in MiB")
	f.IntVar(&maxBundleSeries, "max-bundle-series", controller.DefaultMaxBundleSeries, "most run-total histogram series one worker bundle may carry")
	f.DurationVar(&leaseTTL, "lease-ttl", 0, "for every run: "+leaseTTLHelp)
	f.DurationVar(&maxSkew, "max-clock-skew", 0, "mark a run invalid when a worker's clock offset is uncertain by more than this (0 only records it)")
	f.Uint64Var(&maxVU, "max-vu", 0, "cap on one run's summed in-flight ceilings (0 is unset)")
	f.DurationVar(&maxDur, "max-duration", 0, "cap on one run's hard-end duration (0 is unset)")
	f.IntVar(&liveSteps, "live-steps", controller.DefaultLiveSteps, liveStepsHelp)
	f.StringVar(&metricsToken, "metrics-token", "", "bearer token that may scrape /metrics besides the admin token (or set "+metricsTokenEnv+")")
	f.StringVar(&sharedUploads, "shared-upload-dir", "", "absolute path of a volume the workers mount at the same path (as controller --shared-upload-dir)")
	return cmd
}

// metricsTokenEnv holds controller serve's --metrics-token.
const metricsTokenEnv = "TYPHON_METRICS_TOKEN"

// compileHostedPlan compiles a submitted plan for serve, and for a strict
// run digests its data as the workers will read it (next to the first
// scenario). The plan's data files must be among its own files under dir:
// a location that is absolute or leaves dir is refused, and data is read
// only through an os.Root on dir, so a submitted plan cannot make the
// controller read its host's files.
func compileHostedPlan(dir string, scenarios []string, strict bool) (*planv1.Plan, []byte, error) {
	plan, _, err := compiler.Compile(scenarios, compiler.Options{DataRoot: dir})
	if err != nil {
		return nil, nil, err
	}
	if err := warnProfileCuts(io.Discard, plan, false); err != nil {
		return nil, nil, err
	}
	if !strict {
		return plan, nil, nil
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	base, err := filepath.Rel(dir, filepath.Dir(scenarios[0]))
	if err != nil {
		return nil, nil, err
	}
	sum, err := data.DigestIn(plan, root, base)
	if err != nil {
		return nil, nil, err
	}
	return plan, sum, nil
}

// adminClientFlags are the connection flags of submit, runs and cancel.
type adminClientFlags struct {
	addr, token                  string
	tlsCA, tlsCert, tlsKey, name string
	tlsOn                        bool
}

func (f *adminClientFlags) register(cmd *cobra.Command) {
	cmd.Flags().StringVar(&f.addr, "controller", "127.0.0.1:9090", "address of the multi-run controller (host:port or URL)")
	cmd.Flags().StringVar(&f.token, "token", "", "admin token, or for runs/cancel of one run its operator token (or set "+adminTokenEnv+")")
	cmd.Flags().BoolVar(&f.tlsOn, "tls", false, "dial over TLS")
	cmd.Flags().StringVar(&f.tlsCA, "tls-ca", "", "PEM CA that signs the controller's certificate")
	cmd.Flags().StringVar(&f.tlsCert, "tls-cert", "", "client certificate for mutual TLS")
	cmd.Flags().StringVar(&f.tlsKey, "tls-key", "", "client key for --tls-cert")
	cmd.Flags().StringVar(&f.name, "tls-server-name", "", "expected controller certificate name")
}

// runAdminClient is the RunAdminService calls submit, runs and cancel make.
type runAdminClient interface {
	CreateRun(context.Context, *workerv1.CreateRunRequest) (*workerv1.CreateRunResponse, error)
	ListRuns(context.Context, *workerv1.ListRunsRequest) (*workerv1.ListRunsResponse, error)
	GetRun(context.Context, *workerv1.GetRunRequest) (*workerv1.GetRunResponse, error)
	CancelRun(context.Context, *workerv1.CancelRunRequest) (*workerv1.CancelRunResponse, error)
}

func (f *adminClientFlags) client(ctx context.Context) (context.Context, runAdminClient, func(), error) {
	tok := f.token
	if tok == "" {
		tok = envvar.Get(adminTokenEnv)
	}
	if tok == "" {
		return nil, nil, nil, fmt.Errorf("--token or %s is required", adminTokenEnv)
	}
	tlsCfg, err := clientTLS(f.tlsOn, controller.ClientTLSFiles{CA: f.tlsCA, Cert: f.tlsCert, Key: f.tlsKey, ServerName: f.name})
	if err != nil {
		return nil, nil, nil, err
	}
	c, closeIdle, err := controller.NewRunAdminClient(f.addr, tlsCfg)
	if err != nil {
		return nil, nil, nil, err
	}
	return controller.WithBearer(ctx, tok), c, closeIdle, nil
}

// newControllerSubmit is `typhon controller submit`.
func newControllerSubmit() *cobra.Command {
	var cf adminClientFlags
	var workers, minWorkers int
	var executionID, team string
	var maxLost float64
	var maxArrivals uint64
	var allowHigh, allowPause, wait, noQueue, waitAdmitted bool
	var registerTimeout, finishGrace, prepareTimeout, queueTimeout time.Duration
	var gates []string
	cmd := &cobra.Command{
		Use:   "submit <scenario.yaml> [file...]",
		Short: "Submit a run to a multi-run controller (typhon controller serve)",
		Long: `Submit a run to a multi-run controller and print its run id and tokens.

Every argument is uploaded: the scenario files (.yaml, .yml) and the files
they read (data files), at their paths relative to the first scenario's
directory, which they must stay inside. The controller compiles the plan,
admits the run (or refuses it: exit 3) and prints:

  run_id        the run id the workers register for
  evidence_id   the run's directory under the controller's evidence root
  join_token    for the run's workers: typhon worker --token <join_token>
  viewer_token  for WatchRun, /api/status and /runs/<run_id>/
  operator_token  also cancels the run (typhon controller cancel)

The tokens are good for this run only. Start --workers workers with the
same scenario files and the join token. --wait then waits for the verdict
and exits with its code (0 pass, 1 objectives failed, 2 invalid, 3 no
verdict).

When the controller queues runs (serve --max-queued) and this one does not
fit now, it is queued: submit says so on stderr with its place and what it
waits for, and the tokens are good for the queue wait too. Workers started
now keep retrying until the run leaves the queue; --wait-admitted instead
blocks until it does (exit 0, or 3 if it left the queue unadmitted), so
the workers can be started after. --no-queue refuses the run when it does
not fit now; --queue-timeout shortens the controller's queue timeout.

With --execution-id, --min-workers K makes a strict quorum: the controller
seals the fleet when every worker is registered, or when the register
timeout passes with at least K, and the sealed workers then prepare within
--prepare-timeout (ADR-031).`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if workers < 1 || minWorkers < 0 || minWorkers > workers {
				return &ExitError{Code: 3, Err: errors.New("controller submit: --workers must be at least 1 and --min-workers between 0 and --workers")}
			}
			if queueTimeout < 0 {
				return &ExitError{Code: 3, Err: errors.New("controller submit: --queue-timeout must not be negative")}
			}
			if noQueue && waitAdmitted {
				return &ExitError{Code: 3, Err: errors.New("controller submit: --wait-admitted waits for a queued run, and --no-queue never queues one")}
			}
			if err := checkMaxLostShare(maxLost); err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: %w", err)}
			}
			if maxArrivals > run.SafetyCap && !allowHigh {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: --max-arrivals %d exceeds %d; pass --allow-high-load", maxArrivals, run.SafetyCap)}
			}
			files, scenarios, err := planFiles(args)
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: %w", err)}
			}
			executionID, err = resolveExecution(executionID)
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: %w", err)}
			}
			ctx, client, closeIdle, err := cf.client(cmd.Context())
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: %w", err)}
			}
			defer closeIdle()
			res, err := client.CreateRun(ctx, &workerv1.CreateRunRequest{
				Files:           files,
				ScenarioPaths:   scenarios,
				WorkerCount:     uint32(workers),
				MinWorkerCount:  uint32(minWorkers),
				ExecutionId:     executionID,
				MaxLostShare:    maxLost,
				MaxArrivals:     maxArrivals,
				RegisterTimeout: pbtime.Duration(registerTimeout),
				FinishGrace:     pbtime.Duration(finishGrace),
				PrepareTimeout:  pbtime.Duration(prepareTimeout),
				AllowPause:      allowPause,
				Gates:           gates,
				Team:            team,
				NoQueue:         noQueue,
				QueueTimeout:    pbtime.Duration(queueTimeout),
			})
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: %w", err)}
			}
			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "run_id %s\nevidence_id %s\njoin_token %s\nviewer_token %s\noperator_token %s\n",
				res.GetRunId(), res.GetEvidenceId(), res.GetJoinToken(), res.GetViewerToken(), res.GetOperatorToken())
			if s := res.GetRun(); s.GetPhase() == workerv1.RunPhase_RUN_PHASE_QUEUED {
				fmt.Fprintf(cmd.ErrOrStderr(), "controller submit: run %s is queued (%s)\n", res.GetRunId(), queueText(s))
			}
			octx := controller.WithBearer(cmd.Context(), res.GetOperatorToken())
			if waitAdmitted {
				if err := waitForAdmission(octx, cmd, client, res.GetRunId(), res.GetRun().GetPhase() == workerv1.RunPhase_RUN_PHASE_QUEUED); err != nil {
					return err
				}
			}
			if !wait {
				return nil
			}
			return waitForRun(octx, cmd, client, res.GetRunId())
		},
	}
	cf.register(cmd)
	f := cmd.Flags()
	f.IntVar(&workers, "workers", 1, "worker slots the plan is sharded over")
	f.IntVar(&minWorkers, "min-workers", 0, "start with at least this many workers when the register timeout passes (0: wait for every worker); with --execution-id the controller seals the fleet first")
	f.StringVar(&executionID, "execution-id", "", "strict profile: run as this execution (or set "+executionEnv+")")
	f.StringVar(&team, "team", "", "label for the team that owns the run, shown in listings")
	f.Float64Var(&maxLost, "max-lost-share", 0, maxLostShareHelp)
	f.Uint64Var(&maxArrivals, "max-arrivals", 0, "cap arrivals per scenario for the whole fleet (0 schedules what the profile needs)")
	f.BoolVar(&allowHigh, "allow-high-load", false, "allow --max-arrivals above 100,000,000")
	f.BoolVar(&allowPause, "allow-pause", false, "let a run that was paused pass")
	f.StringSliceVar(&gates, "gate", nil, "override one validity gate of the run's verdict, as controller --gate")
	f.DurationVar(&registerTimeout, "register-timeout", 5*time.Minute, "how long the run waits for its workers")
	f.DurationVar(&prepareTimeout, "prepare-timeout", 0, "strict with --min-workers: how long the sealed workers may take to prepare after the fleet is sealed (0: 5m)")
	f.DurationVar(&finishGrace, "finish-grace", 0, "how long after the hard end the run waits for uploads (0: 2m plus 250ms per worker)")
	f.BoolVar(&wait, "wait", false, "wait for the verdict and exit with its code")
	f.BoolVar(&noQueue, "no-queue", false, "refuse the run if it does not fit now, even when the controller queues runs")
	f.DurationVar(&queueTimeout, "queue-timeout", 0, "longest the run may wait in the queue, if shorter than the controller's --queue-timeout (0: the controller's)")
	f.BoolVar(&waitAdmitted, "wait-admitted", false, "block until the run leaves the queue: exit 0 once it is admitted (or with --wait go on to the verdict), 3 if it left unadmitted")
	return cmd
}

// planFiles reads args as a plan's files, relative to the first one's
// directory, and names the scenarios among them.
func planFiles(args []string) ([]*workerv1.PlanFile, []string, error) {
	base, err := filepath.Abs(filepath.Dir(args[0]))
	if err != nil {
		return nil, nil, err
	}
	var files []*workerv1.PlanFile
	var scenarios []string
	for _, a := range args {
		abs, err := filepath.Abs(a)
		if err != nil {
			return nil, nil, err
		}
		rel, err := filepath.Rel(base, abs)
		if err != nil || !filepath.IsLocal(rel) {
			return nil, nil, fmt.Errorf("%s is outside %s, the first scenario's directory", a, base)
		}
		b, err := os.ReadFile(abs)
		if err != nil {
			return nil, nil, err
		}
		p := filepath.ToSlash(rel)
		files = append(files, &workerv1.PlanFile{Path: p, Content: b})
		if ext := filepath.Ext(p); ext == ".yaml" || ext == ".yml" {
			scenarios = append(scenarios, p)
		}
	}
	if len(scenarios) == 0 {
		return nil, nil, errors.New("no scenario (.yaml or .yml) among the files")
	}
	return files, scenarios, nil
}

// waitForRun polls a run until it has finished and returns its verdict
// code as the exit code.
func waitForRun(ctx context.Context, cmd *cobra.Command, client interface {
	GetRun(context.Context, *workerv1.GetRunRequest) (*workerv1.GetRunResponse, error)
}, runID string) error {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		res, err := client.GetRun(ctx, &workerv1.GetRunRequest{RunId: runID})
		if err != nil {
			return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: %w", err)}
		}
		s := res.GetRun()
		if s.GetFinishTime() != nil {
			printHostedRun(cmd.OutOrStdout(), s)
			if s.ExitCode == nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("run %s ended in phase %s without a verdict: %s", runID, phaseToken(s), s.GetErrorMessage())}
			}
			if s.GetExitCode() != 0 {
				return &ExitError{Code: int(s.GetExitCode())}
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return &ExitError{Code: 3, Err: ctx.Err()}
		case <-t.C:
		}
	}
}

// waitForAdmission polls a run until it has left the queue. It prints the
// run once admitted and returns nil, or an exit-3 error when the run left
// the queue without being admitted (timed out, cancelled, the controller
// stopped). queued says whether the submission answered phase queued.
// A run that was never seen queued was admitted when it was submitted.
func waitForAdmission(ctx context.Context, cmd *cobra.Command, client interface {
	GetRun(context.Context, *workerv1.GetRunRequest) (*workerv1.GetRunResponse, error)
}, runID string, queued bool) error {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		res, err := client.GetRun(ctx, &workerv1.GetRunRequest{RunId: runID})
		if err != nil {
			return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: %w", err)}
		}
		s := res.GetRun()
		if s.GetPhase() == workerv1.RunPhase_RUN_PHASE_QUEUED {
			queued = true
		} else {
			printHostedRun(cmd.OutOrStdout(), s)
			if s.GetAdmitTime() == nil && queued {
				return &ExitError{Code: 3, Err: fmt.Errorf("run %s left the queue without being admitted (phase %s): %s", runID, phaseToken(s), s.GetErrorMessage())}
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return &ExitError{Code: 3, Err: ctx.Err()}
		case <-t.C:
		}
	}
}

// queueText describes a queued run's place: its position, what it waits
// for and when it leaves the queue unadmitted.
func queueText(s *workerv1.RunSummary) string {
	parts := []string{}
	if p := s.GetQueuePosition(); p > 0 {
		parts = append(parts, fmt.Sprintf("position %d", p))
	}
	if r := s.GetQueueReason(); r != "" {
		parts = append(parts, "waiting for "+r)
	}
	if d := pbtime.UnixNano(s.GetQueueExpireTime()); d > 0 {
		parts = append(parts, "times out "+time.Unix(0, d).UTC().Format(time.RFC3339))
	}
	if len(parts) == 0 {
		return "leaving the queue"
	}
	return strings.Join(parts, ", ")
}

// phaseToken is s's phase as the CLI prints it: the controller's
// lowercase phase name.
func phaseToken(s *workerv1.RunSummary) string {
	return plantoken.RunPhaseToken(s.GetPhase())
}

func printHostedRun(w io.Writer, s *workerv1.RunSummary) {
	verdict := "-"
	if s.ExitCode != nil {
		verdict = fmt.Sprintf("exit=%d", s.GetExitCode())
	}
	team := s.GetTeam()
	if team == "" {
		team = "-"
	}
	line := fmt.Sprintf("%s\t%s\t%s\tworkers=%d registered=%d uploaded=%d\tverdict %s\t%s", s.GetRunId(), team, phaseToken(s), s.GetWorkerCount(), s.GetRegisteredCount(), s.GetUploadedCount(), verdict, s.GetEvidenceId())
	if s.GetPhase() == workerv1.RunPhase_RUN_PHASE_QUEUED {
		line += "\tqueued: " + queueText(s)
	}
	if e := s.GetErrorMessage(); e != "" {
		line += "\t" + e
	}
	fmt.Fprintln(w, line)
}

// sortRunSummaries orders runs as `controller runs` lists them: in
// progress (no finish_time) first, then newest create_time first, then by
// run id.
func sortRunSummaries(runs []*workerv1.RunSummary) {
	slices.SortStableFunc(runs, func(a, b *workerv1.RunSummary) int {
		if aActive, bActive := a.GetFinishTime() == nil, b.GetFinishTime() == nil; aActive != bActive {
			if aActive {
				return -1
			}
			return 1
		}
		// Newest first.
		if c := b.GetCreateTime().AsTime().Compare(a.GetCreateTime().AsTime()); c != 0 {
			return c
		}
		return cmp.Compare(a.GetRunId(), b.GetRunId())
	})
}

// runsPageSize is the ListRuns page size `controller runs` asks for; 0
// takes the controller's default. A variable so a test can page.
var runsPageSize int32

// newControllerRuns is `typhon controller runs`.
func newControllerRuns() *cobra.Command {
	var cf adminClientFlags
	cmd := &cobra.Command{
		Use:   "runs [run-id]",
		Short: "List the runs of a multi-run controller, or show one",
		Long: `List the runs a multi-run controller (typhon controller serve) holds, in
progress first and newest first, one per line: run id, team, phase, worker
counts, verdict and evidence id. Queued runs (phase queued) are in progress
and also show their expected place in the queue, what they wait for and
when they time out. With a run id, show that run only (the run's own
viewer or operator token is then enough).`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, client, closeIdle, err := cf.client(cmd.Context())
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller runs: %w", err)}
			}
			defer closeIdle()
			if len(args) == 1 {
				res, err := client.GetRun(ctx, &workerv1.GetRunRequest{RunId: args[0]})
				if err != nil {
					return &ExitError{Code: 3, Err: fmt.Errorf("controller runs: %w", err)}
				}
				printHostedRun(cmd.OutOrStdout(), res.GetRun())
				return nil
			}
			// Follow the pages to the end: the listing is every run. The
			// controller pages newest first; runs in progress are shown
			// first, so the whole listing is sorted here.
			var runs []*workerv1.RunSummary
			var token string
			for {
				res, err := client.ListRuns(ctx, &workerv1.ListRunsRequest{PageSize: runsPageSize, PageToken: token})
				if err != nil {
					return &ExitError{Code: 3, Err: fmt.Errorf("controller runs: %w", err)}
				}
				runs = append(runs, res.GetRuns()...)
				if token = res.GetNextPageToken(); token == "" {
					break
				}
			}
			sortRunSummaries(runs)
			for _, s := range runs {
				printHostedRun(cmd.OutOrStdout(), s)
			}
			return nil
		},
	}
	cf.register(cmd)
	return cmd
}

// newControllerCancel is `typhon controller cancel`.
func newControllerCancel() *cobra.Command {
	var cf adminClientFlags
	cmd := &cobra.Command{
		Use:   "cancel <run-id>",
		Short: "Cancel a run on a multi-run controller",
		Long: `Cancel a run on a multi-run controller (admin token or the run's operator
token). A queued run leaves the queue (aborted, "cancelled while queued").
A run that has not started is aborted. A started run stops its
load, merges what its workers upload within 30 seconds and is finished
partially, so its verdict is invalid.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, client, closeIdle, err := cf.client(cmd.Context())
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller cancel: %w", err)}
			}
			defer closeIdle()
			s, err := client.CancelRun(ctx, &workerv1.CancelRunRequest{RunId: args[0]})
			if err != nil {
				if connect.CodeOf(err) == connect.CodeNotFound {
					return &ExitError{Code: 3, Err: fmt.Errorf("controller cancel: no run %q", args[0])}
				}
				return &ExitError{Code: 3, Err: fmt.Errorf("controller cancel: %w", err)}
			}
			fmt.Fprintf(cmd.OutOrStdout(), "cancel requested: %s\n", strings.TrimSpace(s.GetRun().GetRunId()))
			return nil
		},
	}
	cf.register(cmd)
	return cmd
}

// reloadQuotasOnHangup reloads the quota file into host on every SIGHUP
// until the returned func is called. A file that does not load keeps the
// quotas in force; the error is logged (serve.quotas_reload_failed) and
// written to errOut.
func reloadQuotasOnHangup(ctx context.Context, host *controller.Host, path string, errOut io.Writer) func() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGHUP)
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ch:
			}
			q, err := controller.LoadQuotas(path)
			if err != nil {
				logging.Event(logging.FromContext(ctx), slog.LevelError, "serve.quotas_reload_failed", "the quota file did not load; the quotas in force stay", slog.String("error", err.Error()))
				fmt.Fprintf(errOut, "controller serve: quotas not reloaded: %v\n", err)
				continue
			}
			host.SetQuotas(q)
		}
	}()
	return func() {
		signal.Stop(ch)
		close(done)
	}
}
