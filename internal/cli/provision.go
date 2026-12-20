package cli

import (
	"cmp"
	"fmt"
	"os"
	"time"

	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/controller"
	"github.com/dipjyotimetia/typhon/internal/execid"
	"github.com/dipjyotimetia/typhon/internal/provisioner"
	"github.com/spf13/cobra"
)

// joinTTLSlack is how long a minted join token outlives the run's hard end:
// time for the Jobs to be applied and the pods scheduled first.
const joinTTLSlack = 2 * time.Hour

func newProvision() *cobra.Command {
	var image, namespace, out, secretName, joinSecretName, secret, evidenceClaim, tlsSecret, corrSecret string
	var workers, minWorkers, spareWorkers int
	var provMaxLost float64
	var provPrepareTimeout time.Duration
	var correlatorOn, mintJoin, strict, ctrlResume bool
	var executionID string
	var hard provisionHardening
	cmd := &cobra.Command{
		Use:   "provision <scenario...>",
		Short: "Render Kubernetes manifests for a distributed run",
		Long: `Render Kubernetes manifests for a distributed run: a ConfigMap with the
scenario files, a controller Service and Job (typhon controller --auto),
and a worker Job. Only the controller holds the auth secret. Workers hold a
join token that can only register workers of this run; each worker gets a
token of its own back. Create both Secrets first, for example:

  export TYPHON_SECRET=$(openssl rand -hex 32)
  kubectl create secret generic typhon-auth --from-literal=secret=$TYPHON_SECRET
  kubectl create secret generic typhon-<run id>-join \
    --from-literal=token=$(typhon token --role join --subject <run id>)

The run id is the scenario's name: field. A join token expires (24h by
default; a token from --mint-join-token lasts the run's hardEnd plus 2h when
that is longer, so a replacement pod can still join a long soak run). Or pass --mint-join-token to render the join Secret into the
manifests with a fresh per-run nonce that the controller Job also gets, so
only this render's token can join; a file written with --out is then
created readable by its owner only (also when it replaces an existing
file).

Object names carry the run id (typhon-<run id>-controller and so on), so
runs can share a namespace. By default a throwaway CA and controller
certificate are generated into a per-run Secret (the manifest then holds a
private key; --insecure-plaintext opts out). With --tls-secret, the
certificate must name typhon-<run id>-controller.<namespace>.svc.
NetworkPolicies admit only the run's workers (and --metrics-namespace /
--metrics-pod-labels for scraping). Every object carries the
typhon/run-id label; the cleanup command is printed. Pods run as the image's
nonroot user under the "restricted" Pod Security Standard, a
PodDisruptionBudget holds off node drains during the run, and finished Jobs
are removed after a day (controller) or an hour (workers).

The scenario files, the files they include and their csv and jsonl data
sources ship in the ConfigMap with their relative layout kept (1 MB in all).
The controller Job exits with the fleet verdict code.

--strict renders a strict execution (docs/strict-execution.md): a fresh
opaque execution id (or --execution-id) names and labels every object
instead of the scenario name, and is printed before anything is submitted.
The controller claims the execution on a PersistentVolumeClaim of its own
(--evidence-size is required) and commits its result there; read it back
with ` + "`typhon collect`" + `, not from the Job's status. The image must be
pinned by digest. Submit with ` + "`kubectl create -f`" + ` (create-only); the printed
cleanup spares the claim, and the printed purge deletes it after export. A
join token's subject is the execution id.

--resume lets the run survive a controller restart: the controller runs
with --resume, its Job may start a new pod up to three times (the new pod
resumes the run from the journal on the claim), and the workers keep their
load through the outage until the hard end. Without --strict it needs an
evidence claim (--evidence-claim or --evidence-size): a fresh evidence id is
generated, printed, and passed to the controller as --evidence-id, and
every worker pod runs with --spare, since a resumable run grants no slot
after its start (a pod started again then exits 0). A worker lost after the
start is not failed over; its slot is missing (ADR-032).

--min-workers K passes a quorum start to the controller (controller
--min-workers): when its register timeout passes with at least K of the
--workers pods registered, the run starts with them and re-shards the plan
over them. Worker pods are then sized for a K-way share, since each of K
workers may carry the whole plan's N/K. --spare-workers k runs k more
worker pods than slots, all with worker --spare: the pods that do not get
a slot wait and take over a failed slot as soon as its lease lapses (a
failover in the verdict as before), and exit 0 when the run ends.

With --strict, --min-workers K makes the controller seal the fleet before
the workers prepare (controller --min-workers with --execution-id, ADR-031),
and --spare-workers k pods only fill a slot before the start (before the
seal). --max-lost-share F is passed to the controller (ADR-024). A strict
render with spares, a quorum or --max-lost-share runs every worker pod with
--spare and lets the worker Job outlive a failed pod (backoff per slot,
node disruptions not counted): otherwise one failed pod would fail the Job
and stop the rest of the fleet. A pod started again after the start is
refused a slot and exits 0.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var visited []string
			plan, diags, err := compiler.Compile(args, compiler.Options{Visit: func(p string) { visited = append(visited, p) }})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			support, err := provisioner.SupportFiles(args, visited, plan)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if executionID != "" {
				strict = true
			}
			if strict && executionID == "" {
				if executionID, err = execid.New(); err != nil {
					return &ExitError{Code: 3, Err: err}
				}
			}
			if strict {
				if err := execid.Check(executionID); err != nil {
					return &ExitError{Code: 3, Err: fmt.Errorf("provision: %w", err)}
				}
				// Printed before anything is submitted, so the execution
				// can be collected by id whatever happens to the CI job.
				fmt.Fprintf(cmd.ErrOrStderr(), "execution id: %s\n", executionID)
			}
			// A join token is scoped to the run id the workers register:
			// the execution id in the strict profile.
			runID := cmp.Or(executionID, controller.PlanRunID(plan))
			var evidenceID string
			if ctrlResume && !strict {
				// A resumable legacy run: every controller pod must find
				// the same journal, so the evidence id is fixed now.
				evidenceID = controller.NewEvidenceID(runID, time.Now())
				fmt.Fprintf(cmd.ErrOrStderr(), "evidence id: %s\n", evidenceID)
			}
			var joinToken, joinNonce string
			if mintJoin {
				secret = resolveSecret(secret)
				if secret == "" {
					return &ExitError{Code: 3, Err: fmt.Errorf("provision: --mint-join-token needs --secret or %s", secretEnv)}
				}
				if err := controller.CheckSecret(secret); err != nil {
					return &ExitError{Code: 3, Err: fmt.Errorf("provision: %w", err)}
				}
				// The nonce binds the token to this render: the controller
				// Job gets it as TYPHON_JOIN_NONCE, so a join token from
				// an earlier run of the same name cannot join.
				n, err := controller.NewJoinNonce()
				if err != nil {
					return &ExitError{Code: 3, Err: err}
				}
				joinNonce = n
				// A replacement pod registers with this token whenever a
				// worker is evicted, so it must outlive the run: a fixed
				// 24h stopped failover half way through a 48h soak run.
				ttl := max(controller.DefaultJoinTTL, provisioner.HardEnd(plan)+joinTTLSlack)
				joinToken = controller.IssueJoinToken(secret, runID, joinNonce, time.Now().Add(ttl))
			}
			files := make([]provisioner.ScenarioFile, 0, len(args))
			for _, path := range args {
				body, err := os.ReadFile(path)
				if err != nil {
					return &ExitError{Code: 3, Err: err}
				}
				files = append(files, provisioner.ScenarioFile{Name: path, Content: body})
			}
			in := provisioner.RenderInput{
				Image:            image,
				Namespace:        namespace,
				RunID:            plan.GetHeader().GetName(),
				ExecutionID:      executionID,
				ControllerResume: ctrlResume,
				EvidenceID:       evidenceID,
				Workers:          workers,
				MinWorkers:       minWorkers,
				SpareWorkers:     spareWorkers,
				MaxLostShare:     provMaxLost,
				PrepareTimeout:   provPrepareTimeout,
				Plan:             plan,
				Scenarios:        files,
				Files:            support,
				SecretName:       secretName,
				JoinSecretName:   joinSecretName,
				JoinToken:        joinToken,
				JoinNonce:        joinNonce,
				EvidenceClaim:    evidenceClaim,
				Correlator:       correlatorOn,
				TLSSecret:        tlsSecret,
				CorrelatorSecret: corrSecret,
			}
			if err := hard.apply(&in); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			manifest, err := provisioner.RenderManifest(in)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			reportManifest(cmd.ErrOrStderr(), manifest)
			raw := manifest.YAML
			if out == "" || out == "-" {
				_, err = cmd.OutOrStdout().Write(raw)
				return err
			}
			mode := os.FileMode(0o644)
			if manifest.Sensitive {
				// The manifest holds a credential (join token or TLS key).
				mode = 0o600
			}
			// A temporary file renamed into place: writing over an existing
			// file would keep its old, perhaps world-readable, mode.
			return writeFileAtomic(out, raw, mode)
		},
	}
	cmd.Flags().StringVar(&image, "image", "", "container image (required)")
	cmd.Flags().StringVar(&namespace, "namespace", "", "Kubernetes namespace")
	cmd.Flags().StringVar(&out, "out", "-", "manifest path or - for stdout")
	cmd.Flags().IntVar(&workers, "workers", 1, "worker replicas")
	cmd.Flags().IntVar(&minWorkers, "min-workers", 0, "controller --min-workers: start with at least this many workers when the register timeout passes (pods are sized for it); with --strict the controller seals the fleet first")
	cmd.Flags().IntVar(&spareWorkers, "spare-workers", 0, "extra standby worker pods (worker --spare) that take over a failed slot; with --strict only before the start")
	cmd.Flags().Float64Var(&provMaxLost, "max-lost-share", 0, "controller --max-lost-share: "+maxLostShareHelp)
	cmd.Flags().DurationVar(&provPrepareTimeout, "prepare-timeout", 0, "controller --prepare-timeout: how long a strict quorum's sealed workers may take to prepare (0: the controller's default, 5m)")
	cmd.Flags().StringVar(&secretName, "secret-name", "typhon-auth", "existing Secret whose key \"secret\" holds the auth secret")
	cmd.Flags().StringVar(&joinSecretName, "join-secret-name", "", "Secret whose key \"token\" holds the workers' join token (default typhon-<run id>-join)")
	cmd.Flags().BoolVar(&mintJoin, "mint-join-token", false, "mint the join token with the auth secret and render its Secret (the manifest then holds the token)")
	cmd.Flags().StringVar(&secret, "secret", "", "auth secret for --mint-join-token (or set "+secretEnv+"); it is never rendered")
	cmd.Flags().StringVar(&evidenceClaim, "evidence-claim", "", "PersistentVolumeClaim for controller evidence (default emptyDir)")
	cmd.Flags().BoolVar(&correlatorOn, "correlator", false, "also render the standalone correlator Service and Job. Workers do not use it yet: each worker keeps its own local correlator, so callbacks sent to this one never reach a waiting journey")
	cmd.Flags().StringVar(&corrSecret, "correlator-secret", "typhon-correlator", "existing Secret whose key \"token\" the correlator requires as a bearer token")
	cmd.Flags().StringVar(&tlsSecret, "tls-secret", "", "existing Secret with tls.crt, tls.key and ca.crt: the controller serves TLS and workers verify it")
	cmd.Flags().BoolVar(&ctrlResume, "resume", false, "let a restarted controller pod resume the run from its journal (controller --resume, Job backoff 3); without --strict needs an evidence claim, and a fresh --evidence-id is printed")
	cmd.Flags().BoolVar(&strict, "strict", false, "experimental: render a strict execution with a fresh execution id (see docs/strict-execution.md)")
	cmd.Flags().StringVar(&executionID, "execution-id", "", "render a strict execution with this id instead of a fresh one")
	hard.register(cmd)
	return cmd
}
