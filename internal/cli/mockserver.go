package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/dipjyotimetia/typhon/internal/mockserver"
	"github.com/spf13/cobra"
)

func newMockServer() *cobra.Command {
	var (
		configPath string
		tlsDir     string
		printCfg   bool
		listen     mockserver.Listen
	)
	cmd := &cobra.Command{
		Use:   "mock-server",
		Short: "Serve a multi-protocol system under test (HTTP, WebSocket, gRPC, Pub/Sub, Temporal) with configured latency",
		Long: `Serve mock services with seeded, configured service times and error rates,
for demos and for checking what Typhon reports against the truth:

  HTTP (--http, default :8080)
    POST /api/login           {"user":"u1"} -> {"token":"tok_..."}
    POST /api/refresh         with auth: {"refresh_token":"rt_..."} -> a new token pair
    GET  /api/products        a page of products (?page=N&per_page=M&q=category)
    GET  /api/products/{id}   one product (any positive id, else 404)
    POST /api/cart            Bearer token; {"sku":"...","qty":1} -> 201 {"cart_id":...}
    POST /api/checkout        Bearer token; {"cart_id":"..."} -> {"order_id":...} (1% 503 by default)
    GET  /ws/chat             WebSocket: "join" -> {"type":"joined"}, else {"type":"ack","echo":...}
    GET  /mock/stats          server-side count, errors, rejected, cancelled, bytes and
                              p50/p90/p95/p99 per endpoint: service time (requests served),
                              plus queue and total (entry to reply, every request),
                              errorsByKind, stalled, utilisation, contention and
                              compressed; pause and burst events, connections,
                              ws sessions, Pub/Sub subscriptions, auth, feeds
                              and workflows
    POST /mock/reset          clear the stats and restart the pause, burst and warm-up clock
    GET  /mock/config         the effective configuration
    GET  /metrics             the same as Prometheus metrics (typhon_mock_*)
  HTTPS (--https, off by default): the same routes over TLS with HTTP/2
    and http/1.1 (wss:// for the chat); without tls.certFile a CA and a
    server certificate are generated into --tls-dir (ca.pem, server.pem,
    server-key.pem, mode 0600; default a temporary directory, printed at
    start and removed on exit).
    A tls section or --tls-dir with nothing listening over TLS (--https, or
    tls.grpc with --grpc) is an error, as are dir and hosts with certFile
    and maxConcurrentStreams with http2: false
  gRPC (--grpc, default :50051): typhon.refserver.v1.EchoService/Echo (unary,
    with server reflection) and typhon.stream.v1.EchoService/Talk (bidi, the
    grpcstream adapter's default method) and typhon.stream.v1.EchoService/Feed
    (server-streaming: a grpcstream step with mode: server)
  Pub/Sub REST (--pubsub, default :8085): the typhon-pubsub sidecar's
    emulator option
  Temporal HTTP API (--temporal, default :7243): the typhon-temporal
    sidecar's http option

--config reads a YAML or JSON file over the defaults (see --print-config):
per-endpoint latency (fixed, uniform, lognormal by median and p99, or a
weighted mixture of those for a multi-modal service), errorRate and
errorStatus, an optional capacity (workers, queue, overflowStatus,
queueTimeout: requests past the workers wait, past the queue get 503;
contention: service time x (1 + factor x busy share^exponent), factor at
most 1000), Pub/Sub subscriptions, and the seed. Each endpoint draws from its own stream of the
seed. An empty listen address turns a protocol off.

To behave like a production service (all off unless set): per endpoint,
errors (a mix of kinds at their own rates: status with retryAfter or
after, reset, hang, truncate, gRPC codes, WebSocket close codes) and
burst (error rates x factor in recurring windows); and the top-level
sections pauses (process-wide stalls), warmup (slow start), payload
(long-tailed description sizes), http (idleTimeout, maxRequestsPerConn,
maxConns, gzip: minBytes, level), grpc (maxConcurrentStreams, maxConnectionAge,
maxConnectionAgeGrace, keepaliveMinTime, feed: frames, size and every
of the Feed stream), ws (pingInterval,
idleTimeout, maxSession, push, maxConns) and tls (certFile, keyFile,
dir, hosts, http2, maxConcurrentStreams, grpc: gRPC over TLS too) and
auth (tokenTTL, refreshTTL: tokens expire, 401 token_expired) and
pubsub (ackDeadline, duplicateRate, maxDeliveryAttempts: at-least-once
delivery) and temporal (runTime, failRate: workflows finish). examples/mocks has a config
that saturates, one that turns all of this on (realistic.yaml) and
the same over TLS with every section above (realistic-tls.yaml).`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := mockserver.LoadConfig(configPath, func(cfg *mockserver.Config) {
				for flag, dst := range map[string]*string{"http": &cfg.Listen.HTTP, "https": &cfg.Listen.HTTPS, "grpc": &cfg.Listen.GRPC, "pubsub": &cfg.Listen.PubSub, "temporal": &cfg.Listen.Temporal} {
					if cmd.Flags().Changed(flag) {
						v, _ := cmd.Flags().GetString(flag)
						*dst = v
					}
				}
				if cmd.Flags().Changed("tls-dir") {
					if cfg.TLS == nil {
						cfg.TLS = &mockserver.TLSConf{}
					}
					cfg.TLS.Dir = tlsDir
				}
			})
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if printCfg {
				fmt.Fprintln(cmd.OutOrStdout(), string(cfg.JSON()))
				return nil
			}
			srv, err := mockserver.New(cfg)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			if err := srv.Start(ctx); err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("mock-server: %w", err)}
			}
			out := cmd.OutOrStdout()
			httpsProtos := "h2 and http/1.1"
			if t := cfg.TLS; t != nil && t.HTTP2 != nil && !*t.HTTP2 {
				httpsProtos = "http/1.1 only"
			}
			for _, l := range []struct{ name, addr string }{
				{"http (shop API, /ws/chat, /mock/stats, /metrics)", srv.HTTPAddr},
				{"https (the same over TLS, " + httpsProtos + ")", srv.HTTPSAddr},
				{"grpc", srv.GRPCAddr},
				{"pubsub", srv.PubSubAddr},
				{"temporal", srv.TemporalAddr},
			} {
				if l.addr != "" {
					fmt.Fprintf(out, "mock %s on %s\n", l.name, l.addr)
				}
			}
			if srv.TLSDir != "" {
				fmt.Fprintf(out, "mock tls CA %s (server.pem, server-key.pem beside it)\n", filepath.Join(srv.TLSDir, "ca.pem"))
			}
			<-ctx.Done()
			return srv.Close()
		},
	}
	f := cmd.Flags()
	f.StringVar(&configPath, "config", "", "YAML or JSON file of endpoint behaviour over the defaults")
	f.BoolVar(&printCfg, "print-config", false, "print the effective configuration as JSON and exit")
	f.StringVar(&listen.HTTP, "http", "", "HTTP listen address (default :8080; empty turns it off)")
	f.StringVar(&listen.HTTPS, "https", "", "HTTPS (TLS, HTTP/2) listen address for the shop API and /ws/chat (default off)")
	f.StringVar(&tlsDir, "tls-dir", "", "directory for the generated ca.pem, server.pem and server-key.pem (created 0700; default a new temporary directory, removed on exit)")
	f.StringVar(&listen.GRPC, "grpc", "", "gRPC listen address (default :50051)")
	f.StringVar(&listen.PubSub, "pubsub", "", "Pub/Sub REST listen address (default :8085)")
	f.StringVar(&listen.Temporal, "temporal", "", "Temporal HTTP API listen address (default :7243)")
	cmd.AddCommand(newMockVerify())
	return cmd
}

// statsFetchTimeout bounds `mock-server verify`'s read of /mock/stats, so a
// URL that never answers does not hang the check.
const statsFetchTimeout = 30 * time.Second

func newMockVerify() *cobra.Command {
	var summaryPath, statsURL, mapPath string
	tol := mockserver.DefaultTolerance
	cmd := &cobra.Command{
		Use:   "verify",
		Short: "Check a run's reported counts and latencies against the mock server's own record",
		Long: `Compare a run's summary.json with the mock server's /mock/stats: for each
endpoint in --map, the requests and errors the run reported must equal what
the server handled, and each client p50, p95, p99 and mean must be no more
than --overhead above the server's service time (the network and both HTTP
or gRPC stacks) and no more than --under below it (histogram rounding).
An endpoint that several steps call is compared on the steps' merged
latency histograms, read from the evidence directory beside summary.json;
without them only its mean is checked. An endpoint whose capacity made
requests wait for a worker, or rejected them, is compared with the server's
total time (queue and service, rejected requests included), since the
client timed the wait too. On one with hung requests (errors kind hang),
which the client times to its own timeout and the server to its hold,
latency is compared without them: the server's times without the hung
requests (except_hung in /mock/stats) against the client's histogram
without its slowest that many; without that histogram only counts and
errors are compared, and the row says "counts only" instead of "ok". The same goes for a WebSocket error frame that a
ws_receive without failOn did not know for an answer: the server answered at
once, and the client waited on to its timeout. Those are left out of both
sides (except_error_frames in /mock/stats): of the client's latencies
exactly the ones the run recorded for failed receives that had dropped
messages (messages.<step>.unrecognised), at most as many as the server sent
error frames; the row says how many. Without the evidence directory only the
mean is compared, and if that cannot be done either the row fails. Give the step failOn to end it on the
frame. Typhon sends a request again only when it never
reached the server, so the server's request and error counts must equal
the run's: a client that resent a request after a reset or hang fails.

A message written to a gRPC stream or WebSocket session just as the server
ends it is dropped before the server reads it. The run counts the messages
of a stream that failed with no reply to them
(messages.<step>.unconfirmed); the server counts the ones it read and did
not answer (unanswered in /mock/stats, on grpc.talk and ws.message; without
it nothing is allowed for). The server may have fewer messages
by up to the difference, never more, and fewer errors by up to the messages
it is missing; a row that needed this says so.

The other exception is a request the run's end cut off, which may or may not
have reached the server. Those the run left out of its counts let the
server have that many more, and those it counted as cut_off errors that
many fewer, per step (cut_off.<step>.uncounted and .counted in
summary.json); a row that needed this says so. With perOp, a step's own
message count (messages.<step>.sent) is used when the run has one, since a
stream that ended early sent fewer. An endpoint with no requests on either
side is reported as not exercised, not as a mismatch; if that is every
endpoint, the check fails.

A status the steps accept (expectStatus: [201, 401]) is an error to the
server but not to the run: list its errorsByKind key under the entry's
expected (expected: [status_401]) to leave it out of the server's errors.
Only 4xx keys are allowed, and the row says how many errors were left out.
A 401 for a missing or invalid token always counts: only an expired token
is expected, so a plan whose token capture is broken fails.

Reset the server's record before the run (POST /mock/reset) so it holds
only that run. Exits 1 when anything differs.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			maps, err := mockserver.LoadMappings(mapPath)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			f, err := os.Open(summaryPath)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			defer f.Close()
			sum, err := mockserver.ReadClientSummary(f)
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("%s: %w", summaryPath, err)}
			}
			if err := sum.LoadHistograms(filepath.Dir(summaryPath), maps); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			fetchCtx, cancel := context.WithTimeout(cmd.Context(), statsFetchTimeout)
			snap, err := mockserver.FetchSnapshot(fetchCtx, statsURL)
			cancel()
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			rows := mockserver.Compare(sum, snap, maps, tol)
			out := cmd.OutOrStdout()
			if bad := mockserver.WriteRows(out, rows); bad > 0 {
				fmt.Fprintf(out, "\n%d mismatches\n", bad)
				return &ExitError{Code: 1, Err: errors.New("the run's report differs from the server's record")}
			}
			idle := 0
			for _, r := range rows {
				if r.Idle {
					idle++
				}
			}
			if idle == len(rows) {
				fmt.Fprintf(out, "\nnothing to compare: no mapped endpoint had a request on either side\n")
				return &ExitError{Code: 1, Err: errors.New("nothing was compared: check the step names in --map, and that --stats is the server the run used and was not reset after it")}
			}
			if idle > 0 {
				fmt.Fprintf(out, "\n%d endpoints match the server's record, %d not exercised\n", len(rows)-idle, idle)
				return nil
			}
			fmt.Fprintf(out, "\nall %d endpoints match the server's record\n", len(rows))
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&summaryPath, "summary", "evidence/summary.json", "the run's summary.json")
	f.StringVar(&statsURL, "stats", "http://localhost:8080/mock/stats", "the mock server's /mock/stats URL")
	f.StringVar(&mapPath, "map", "truth-map.yaml", "YAML list of {endpoint, steps, perOp, latency, expected}")
	f.Float64Var(&tol.OverheadMS, "overhead", tol.OverheadMS, "most a client figure may exceed the server's, in ms")
	f.Float64Var(&tol.UnderMS, "under", tol.UnderMS, "most a client figure may fall below the server's, in ms")
	return cmd
}
