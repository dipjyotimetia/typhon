package cli

import (
	"cmp"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/controller"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/envvar"
	"github.com/spf13/cobra"
)

func newWorker() *cobra.Command {
	var addr, secret, subject, token string
	var tlsOn bool
	var tlsCA, tlsCert, tlsKey, tlsServerName, metricsAt string
	var otelEP string
	var otelInsecure bool
	var obsFlags observeFlags
	var executors int
	// --shard and --shard-count are still accepted so old scripts keep
	// working; the controller's binding decides the shard.
	var shard, count uint32
	var allows []string
	var duration time.Duration
	var allowHigh, allowLowFD, lab bool
	var executionID string
	var sharedUploads string
	var spare bool
	cmd := &cobra.Command{
		Use:   "worker <scenario...>",
		Short: "Register with a controller and execute the assigned shard",
		Long: `Register with a controller and execute the shard it assigns.

A worker retries RegisterWorker for two minutes while the controller is not up
or every slot is held. --spare makes it a standby (N+k): it keeps retrying
about every second until the run reaches its hard end, takes over the
first slot that fails over (its holder's lease lapsed), and exits 0 if the
run ends without needing it. A takeover is judged as any failover: the
verdict is invalid unless --max-lost-share on the controller tolerates the
share of the load the lost worker owned (ADR-024). In a strict execution
(--execution-id) or a resumable run (controller --resume) a spare only fills
a slot before the start: a free slot, or one whose holder's lease lapsed,
and in a strict quorum (controller --min-workers) only before the fleet is
sealed. Such a run never hands a started slot on, so once it starts the
spare exits 0.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if token == "" {
				token = envvar.Get(tokenEnv)
			}
			if subject == "" {
				subject = envvar.Get("TYPHON_SUBJECT")
			}
			joining := strings.HasPrefix(token, controller.RoleJoin+":")
			if joining && subject == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("worker: a join token needs --subject (or TYPHON_SUBJECT) to name this worker")}
			}
			if token == "" {
				secret = resolveSecret(secret)
				if secret == "" || subject == "" {
					return &ExitError{Code: 3, Err: fmt.Errorf("worker: pass --token (or %s), or --secret (or %s) with --subject (or TYPHON_SUBJECT)", tokenEnv, secretEnv)}
				}
				if err := controller.CheckSecret(secret); err != nil {
					return &ExitError{Code: 3, Err: fmt.Errorf("worker: %w", err)}
				}
				token = controller.IssueToken(secret, controller.RoleWorker, subject)
			}
			plan, diags, err := compiler.Compile(args, compiler.Options{})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			// The controller's plan digest covers the hard end, so a
			// --duration override must match the controller's.
			applyDuration(plan, duration)
			executionID, err = resolveExecution(executionID)
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("worker: %w", err)}
			}
			logIDs(cmd, cmp.Or(executionID, controller.PlanRunID(plan)), workerLogID(token, subject, joining))
			wcfg := controller.WorkerConfig{
				Addr:            addr,
				Plan:            plan,
				Token:           token,
				EngineVersion:   engineVersion(),
				ExecutionID:     executionID,
				SharedUploadDir: sharedUploads,
				Spare:           spare,
			}
			if joining {
				wcfg.InstanceID = subject
			}
			if tlsOn || tlsCA != "" || tlsCert != "" || tlsKey != "" || tlsServerName != "" {
				cfg, terr := controller.ClientTLS(tlsCA, tlsCert, tlsKey, tlsServerName)
				if terr != nil {
					return &ExitError{Code: 3, Err: terr}
				}
				wcfg.TLS = cfg
			}
			// Data files resolve next to the first scenario, as in `run`.
			base := filepath.Dir(args[0])
			fileAllows := readAllowFile(allowFilePath(base))
			observe, oerr := obsFlags.observe(otelEP)
			if oerr != nil {
				return &ExitError{Code: 3, Err: oerr}
			}
			wcfg.Tune = func(c *run.Config) {
				// The worker already set Observe.Registry and WorkerID.
				c.Observe.MetricsLinger = observe.MetricsLinger
				c.Observe.RemoteWrite = observe.RemoteWrite
				c.Observe.OutRequests = observe.OutRequests
				c.Observe.SampleRate = observe.SampleRate
				// Tracing: spans per journey and request, traceparent on
				// requests, and trace_id exemplars on this worker's
				// /metrics, as in `run`.
				c.OTELEndpoint = otelEP
				c.OTELInsecure = otelInsecure
				c.Observe.Tracing = observe.Tracing
				c.Observe.OTELInterval = observe.OTELInterval
				c.Observe.OTELNoMetrics = observe.OTELNoMetrics
				if observe.RemoteWrite != nil || observe.OutRequests != "" {
					c.Status = cmd.ErrOrStderr()
				}
				c.BaseDir = base
				c.MetricsListen = metricsAt
				c.Executors = executors
				c.AllowHosts = append(append([]string(nil), fileAllows...), allows...)
				if allowHigh {
					c.AllowHighLoad = true
				}
				c.AllowLowFDLimit = allowLowFD
				c.Lab = lab
				if metricsAt != "" || executors > 0 {
					c.Status = cmd.ErrOrStderr()
				}
			}
			err = controller.RunWorker(cmd.Context(), wcfg)
			if errors.Is(err, controller.ErrSpareUnused) {
				fmt.Fprintln(cmd.ErrOrStderr(), "worker: spare not needed; the run ended")
				return nil
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&addr, "controller", "127.0.0.1:9090", "controller address: host:port or an http(s):// URL")
	cmd.Flags().StringVar(&secret, "secret", "", "auth secret (or set "+secretEnv+"); prefer --token so workers never hold the secret")
	cmd.Flags().StringVar(&subject, "subject", "", "worker identity subject, unique per worker (or set TYPHON_SUBJECT)")
	cmd.Flags().StringVar(&token, "token", "", "pre-issued worker or join token from the typhon token command (or set "+tokenEnv+"); a join token also needs --subject")
	cmd.Flags().StringVar(&metricsAt, "metrics-listen", "", "serve live Prometheus metrics at http://ADDR/metrics while the shard runs")
	obsFlags.register(cmd, 15*time.Second, false)
	cmd.Flags().StringVar(&otelEP, "otel-endpoint", "", "OTLP HTTP endpoint (host:port) for this worker's spans and metrics")
	cmd.Flags().BoolVar(&otelInsecure, "otel-insecure", false, "send OTLP without TLS")
	cmd.Flags().IntVar(&executors, "executors", 0, "a fixed number of journeys that may run at once (0: an elastic pool up to the scenarios' inFlight ceilings or a memory-derived limit)")
	cmd.Flags().StringSliceVar(&allows, "allow", nil, "extra allowlisted host (repeatable), on top of the plan's allowHosts and .typhon/allow")
	cmd.Flags().DurationVar(&duration, "duration", 0, "override the plan's hardEnd (must match the controller's --duration)")
	cmd.Flags().BoolVar(&allowHigh, "allow-high-load", false, "allow a run that schedules more than 100,000,000 arrivals in all (the fleet total; a controller --max-arrivals also lifts it)")
	cmd.Flags().BoolVar(&allowLowFD, "allow-low-fd-limit", false, allowLowFDHelp+"; checked on this worker's share as soon as it registers, so a refusal comes before the fleet starts")
	cmd.Flags().BoolVar(&lab, "lab", false, "as run --lab: "+labHelp)
	cmd.Flags().BoolVar(&tlsOn, "tls", false, "dial the controller over TLS using the system roots")
	cmd.Flags().StringVar(&tlsCA, "tls-ca", "", "dial over TLS and trust this PEM CA for the controller")
	cmd.Flags().StringVar(&tlsCert, "tls-cert", "", "PEM client certificate for mutual TLS")
	cmd.Flags().StringVar(&tlsKey, "tls-key", "", "PEM private key for --tls-cert")
	cmd.Flags().StringVar(&tlsServerName, "tls-server-name", "", "name to verify on the controller certificate")
	cmd.Flags().StringVar(&sharedUploads, "shared-upload-dir", "", "where this worker mounts the controller's --shared-upload-dir volume; when the paths match the bundle is written there and uploaded as a file:// reference")
	cmd.Flags().StringVar(&executionID, "execution-id", "", "strict profile: the execution to join (or set "+executionEnv+"); must match the controller's")
	cmd.Flags().BoolVar(&spare, "spare", false, "standby worker: keep retrying RegisterWorker until a slot fails over or the run ends (then exit 0); in a strict execution only until the start; see above")
	cmd.Flags().Uint32Var(&shard, "shard", 0, "ignored; the controller binding sets the shard id")
	cmd.Flags().Uint32Var(&count, "shard-count", 1, "ignored; the controller binding sets the shard count")
	return cmd
}
