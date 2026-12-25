# Changelog

All notable changes to Typhon are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[semantic versioning](https://semver.org/) as described in
[STABILITY.md](STABILITY.md).

## Unreleased

### Upgrade notes

- **`interrupted_journey_rate` no longer counts journeys cut in think time
  or a pause after an answered request**, only those cut with a request in
  flight, waiting for a reply, or after a last request that got no answer
  (a timeout, a connection refused or reset) ([ADR-038](docs/adr/ADR-038.md)). A closed-loop run with long
  think times that was INVALID (exit 2) on this gate can now pass. For the
  old rule, bound the rest as well with
  `--gate interrupted.between_requests=lte:N`.

### Changed

- The reason given for `generator_resource_faults` no longer says the target
  did not fail: a target that hangs can hold connections open until the
  generator has none left. When the generator's own timing was healthy, the
  reason points at the target's latency. Verdicts and exit codes are unchanged.
- The reason given for a failed `interrupted_journey_rate` says how many
  journeys were cut with a request in flight, and blames the target only
  for requests it left unanswered through the whole graceful stop.
  Journeys cut between requests are reported apart (new counter
  `interrupted.between_requests`).
- **`typhon mock-server verify`** allows for the requests the run's end cut
  off, per step, up to their number and only in the direction they can
  cause, and says so in the row; compares `perOp` steps on the messages
  the run counted; and lists endpoints with no requests on either side as
  not exercised instead of as mismatches (it fails when that is all of
  them).
- **`typhon mock-server verify`** accounts for messages written to a gRPC
  stream or WebSocket session as the server was ending it, which the server
  drops unread. The run counts those that got no reply
  (`messages.<scenario>.<step>.unconfirmed`, new in `summary.json`), the
  mock those it read and did not answer (`unanswered`, new in
  `/mock/stats`), and the server may have fewer by at most the difference,
  and fewer errors by at most the messages it is missing; the row says so. A
  larger difference, or the server having more, is still
  a mismatch.
- **`typhon mock-server verify`** no longer fails `ws.message` on its mean
  when a `ws_receive` without `failOn` waited its timeout out on an error
  frame the server had sent in milliseconds. Those requests are left out of
  both sides (`except_error_frames`, new in `/mock/stats`): exactly the
  requests the run recorded as such (new counters
  `messages.<scenario>.<step>.unrecognised` and `.unrecognised_nano`, and the
  evidence histogram `unrecognised_nano:<scenario>.<step>`), and at most as
  many as the server sent error frames. Without the evidence directory only
  the mean is compared, and a row whose latency cannot be compared at all is a
  mismatch. The row says how many and suggests `failOn`. The tolerances are unchanged.
- **`typhon mock-server verify`** marks an endpoint with hung requests whose
  latency it could not compare (no evidence directory beside `summary.json`)
  as `counts only`, not `ok`.
- **New TLS connections cost less CPU** in the HTTP adapter: a server's
  certificate chain is verified in full once and then recognised, byte for
  byte, for the same name, roots and validity period. Every handshake still
  proves that the server holds the certificate's key.
- **Arrivals are sent more punctually when every CPU is busy** (Linux 6.12
  and later): the timing thread asks the kernel for short turns, so it no
  longer waits for another thread's. Together with the change above, 1,000
  new TLS connections/s on two cores, which mostly ended INVALID, are valid.
- **The HTTP adapter paces TLS dials**: a load starting at full rate on an
  empty pool opened a connection per arrival (6,300 at 6,000 requests/s,
  where a few dozen do) and could stall the generator into an INVALID run.
  Dials in progress per host now start at one per CPU and grow while that
  does not get requests a connection, or while connections are not reused
  (a target without keep-alive), up to what keeps a quarter of the CPUs busy
  with handshakes. So a distant target, whose dials take several round
  trips, does not get one per arrival either. This holds through a proxy
  too. Requests that all need a connection of their own (a target that takes
  long to answer) dial at once while that leaves a quarter of the CPUs free.
  The target sees a gentler cold start; `maxPendingDials: 0` restores
  the old one. `connectionMode: perUser` and cleartext HTTP are unchanged.
- **New connections of the shared HTTP pools and of gRPC resume TLS
  sessions**, as one client's do, so their `tls` phase is shorter and the
  target does fewer full handshakes. `sessionResumption: off` restores
  full handshakes. A new `perUser` user still makes a full one.

### Fixed

- **A run no longer ends with exit 3 and no evidence** because a connection
  opened as its evidence was being written ("bundle: counter
  http.connections_opened interval sum 1 != total 2"). Adapters finish some
  work in the background after the last request: a dial, a TLS handshake, a
  Kafka throttle. The verdict, the last interval and the run totals now all
  describe the moment the run ended, and what finishes later is not counted.
- The HTML report's text above the request phases said their means were over
  every request. They are over the requests each phase happened in, as the
  table's Requests column shows; it now says so.
- **`adapters.http.proxy: secret://env/NAME` is used**: the value was
  dropped, so the run went direct or through the environment's proxy
  without saying so. Use this form for a proxy with a password; `run` warns
  about one written into the scenario, which the evidence keeps. An empty
  or malformed secret stops the run (exit 3), and a `secret://` reference
  for an option that does not take one (all but `http.proxy` and
  `kafka.sasl.password`) is refused instead of being dropped.
- **HTTP/2 on a target with a low stream limit**: requests waiting for a new
  connection were all sent on it before its SETTINGS arrived. Some failed
  with `PROTOCOL_ERROR`, reported as the target's errors, and others waited
  1 s or more in Go's back-off, reported as latency. All but the first now
  wait (`blocked`) until the limit is known. `http.retried_unsent` no longer
  counts requests that changed connection before anything was sent, and the
  phases of a request that did no longer add up to more than its latency.
- **HTTPS targets through a proxy**: the fix above holds there too; `connect`
  includes the time the proxy takes to open the tunnel and, behind an HTTPS
  proxy, `tls` includes the target's handshake (both were missing); an HTTPS
  proxy that speaks HTTP/2 no longer breaks the run; a proxy that refuses a
  tunnel is named in the error; and an unknown proxy scheme fails at the
  start.
- `typhon mock-server` with `auth`: a token's `tokenTTL` (and
  `refreshTTL`) runs from the answer, not from before the login's or
  refresh's service time, so a slow login no longer hands out a token that
  has already expired.
- `typhon mock-server` with `pubsub`: a message due for redelivery (its ack
  deadline passed, or its ack was lost) now wakes a waiting pull, which
  used to wait its full second and answer with nothing.
- `typhon mock-server`: a very large `warmup.factor` overflowed and made
  every service time zero; it now saturates.
- `typhon mock-server`: a WebSocket session the client closed could be
  counted in `closesByCode` as `ping_timeout`, `1001` or `1012` when a ping
  or a server close came up while the client's close was being answered. It
  counts as `client`. The close that came first decides, not its code: a
  server close that the client answers with another code (some libraries
  always answer 1000) keeps its own key, and a client's own 1001 is not taken
  for an idle or ping close of the server's.
- `typhon mock-server`: a WebSocket connection lost while a ping was waiting
  for its pong counts in `closesByCode` as `dropped`, no longer as
  `ping_timeout`, which now means only that the pong was overdue. A check on
  the `ping_timeout` count may need `dropped` added.
- `typhon mock-server`: a `grpc.talk` frame whose client went away while its
  answer was being sent is counted (as `cancelled`).
- Streams and requests cut off at the end of a run lost the messages and
  bytes they had exchanged: `messages.*` and `bytes.*` now include them up
  to the cut.
- An op whose only deadline was the end of the run could be recorded as a
  `timeout`, and its journey as failed, instead of as cut off, when a gRPC
  server answered the deadline just before the run ended.
- A journey that had failed an assertion and was waiting for its forked
  branches when the run ended counted as interrupted; it counts as failed.
- The evidence conformance validator rejected every bundle with a non-zero
  `interrupted_journey_rate` or `generator_resource_faults`: it now
  recomputes both.

### Added

- Counters `cut_off.<scenario>.<step>.counted` and `.uncounted`: the
  requests of each step that the run's end cut off.
- **`typhon mock-server` serves HTTPS, HTTP/2 and gRPC over TLS**:
  `listen.https` (`--https`) serves the shop API and `/ws/chat` over TLS
  with h2 and http/1.1 in ALPN; the `tls` section names a certificate or
  has one generated with its CA in `--tls-dir`, sets h2's
  `maxConcurrentStreams`, and turns TLS on for gRPC. Scripted `reset`,
  `hang` and `truncate` reset the stream on h2. `/mock/stats` reports
  `connections.https` with handshakes, failures, resumptions and requests
  by protocol. TLS settings that nothing would use (such as `--tls-dir`
  without `--https`) are refused. The generated key is always written with
  mode 0600 and a new `--tls-dir` with 0700, and a temporary directory is
  removed on exit.
- **`typhon mock-server` capacity `contention`**: the service time grows
  with the share of workers busy (`1 + factor x u^exponent`), so latency
  bends before the knee. `factor` is at most 1000. `/mock/stats` adds per endpoint `utilisation`
  (with any capacity) and `contention`.
- **`typhon mock-server` `auth` section**: tokens expire after `tokenTTL`
  (401 `token_expired`), `POST /api/refresh` (endpoint `http.refresh`)
  exchanges a refresh token for a new pair, and `/mock/stats` reports
  `auth` (`issued`, `refreshed`, `expired`, `invalid`).
- **`typhon mock-server` gRPC server-streaming `Feed`**: a target for
  grpcstream `mode: server`, sending a drawn number of frames of drawn
  sizes a drawn gap apart (`grpc.feed` section), each with the service
  time and errors of endpoint `grpc.feed`; `/mock/stats` reports `feeds`.
- **`typhon mock-server` `http.gzip`**: answers of at least `minBytes` are
  gzip-compressed for clients that accept it (product pages from a
  cache); `/mock/stats` adds `compressed` and `outUncompressed` per
  endpoint, `bytes_out` stays wire bytes.
- **`typhon mock-server` `pubsub` section**: at-least-once delivery with an
  ack deadline, redelivery, lost acks (`duplicateRate`) and
  `maxDeliveryAttempts`; subscriptions in `/mock/stats` add
  `redelivered`, `duplicates`, `expired`, `deadLettered` and
  `outstanding`.
- **`typhon mock-server` `temporal` section**: workflows complete (or
  fail, `failRate`) after a drawn `runTime`, can then be started again,
  and refuse signals once finished; `/mock/stats` reports `workflows`.
- **`typhon mock-server verify` truth-map `expected`**: errorsByKind keys
  the steps accept (such as `status_401` with `expectStatus: [201, 401]`)
  are left out of the server's error count, and the row says how many.
  Only 4xx keys are accepted, each counted once, and a 401 for a missing
  or invalid token (`tokenInvalid` in `/mock/stats`) is never left out.
- **Connection counters**: `<adapter>.connections_opened`,
  `.tls_started`, `.tls_handshakes`, `.tls_resumed`, `.tls_failed` and
  `.dials_abandoned` (started but not done is shown as `unfinished`)
  for `http`, `grpc`, `grpcstream` and `websocket`, in the text summary
  (`connections`), the HTML report and `summary.json`. "tls in N requests"
  still counts the requests that waited for a handshake of their own.
- **`adapters.http.maxPendingDials`**: a fixed bound on dials in progress
  per host, or `0` for none.
- **`tls.sessionResumption`** (`perClient`, `shared`, `off`) for every
  adapter's `tls` block and per host.
- **`tls.keyExchange`** for every adapter's `tls` block and per host: the
  key exchanges a handshake offers. The default is unchanged (Go's); a
  browser's `[X25519MLKEM768, X25519]` or `X25519` alone costs less CPU.
- An INVALID run whose CPU went to new TLS connections says so in the
  reason, with the number of handshakes, the CPU time they were measured to
  take and what to change that the scenario does not do already. Where
  there is no measurement (gRPC, WebSocket) it gives an estimate as one.
- **The `paced` phase**: how long requests waited because the HTTP adapter
  paces its TLS dials, run-wide and per step, in the summary, the report and
  `summary.json`. From 5% (and 1 ms) of a step's p99 or mean latency on, the run gets a
  warning (reason `paced_dials`) that names `maxPendingDials`.
- **`http.tls_cpu_nanos`**: the CPU time spent in TLS handshakes (Linux), in
  `summary.json`, the summary's `connections` line and the HTML report.

## [0.1.0] - 2026-12-21

First public release.

### Upgrade notes

Behaviour changes that can change a verdict or a script that reads one:

- **`typhon version` drops the leading "v"**, and a release names itself
  by its version alone in the fleet check: a controller and workers of
  one release agree whether they came from a release archive, the image
  (which said `v0.1.0+abc1234`) or `go install` (which said `v0.1.0`).
  A build that is not a release (a clone, a snapshot, `go install` of a
  commit) is still named with its commit, now read from the toolchain when
  no ldflags set it, with `.dirty` for local changes, so it does not join
  a fleet of another build. A build with no version and no git
  information (`go run`, a `docker build` without build arguments) is
  still just `dev`. Scripts that parse the version should use
  `typhon version --short` or `--json`.

- **Go API (`pkg/`, pre-1.0) uses functional options and typed tokens**:
  `adaptersdk.Serve` and `NewServer` take `...ServeOption`
  (`WithGRPCServerOptions`, `WithShutdownGrace`); `adapterkit.Run` takes
  `...Option` (`WithPrepareConfig`, `WithPrepareSecrets`). Both stay
  source-compatible. In `pkg/plan`, `Threshold`, `WindowThreshold`,
  `ChecksThreshold`, `DataSource`, `Overload` and `Capture` take typed
  tokens (`Statistic`, `Comparison`, `DataFormat`, `Selection`,
  `OverloadPolicy`, `CaptureKind`); untyped literals still compile, but a
  `string` variable needs a conversion. `plan.New` and `Builder` are
  deprecated in favour of `NewPlan`. Error strings from `adaptersdk` and
  `adapterkit` now carry their package prefix. Plan YAML and digests are
  unchanged.

- **HTTP requests are no longer resent after a reset or a hang**: when a
  reused connection failed before the response, Go's HTTP client sent the
  request again on a new connection, and because every request carries the
  run's `Idempotency-Key` that included POSTs. The target counted the
  request twice and the run reported one success, with no trace of the
  reset (campaign R1: 23 resets and 5 hangs missing from the report). The
  op now fails with error class `transport`, so error counts can rise
  where they were hidden before, and the server's request count matches
  the run's. Over HTTP/1.1 the `Idempotency-Key` and `X-Idempotency-Key`
  headers are sent with lower-case names. A request that provably never
  reached the server (nothing of it written, or the server closed the
  connection without acknowledging any of it, as when its keep-alive
  timeout races the reuse) is still sent again, and counted in the new
  `http.retried_unsent` counter (`resent unsent` in the summary). If the
  target closes idle connections sooner than the adapter's
  `idleConnTimeout` (default 10 s), set it lower: a request written just
  before such a close can still fail with a reset.

- **WebSocket, gRPC stream, Pub/Sub and Temporal failures get the classes
  and codes HTTP and unary gRPC use** instead of the catch-all `error`: a
  refused WebSocket upgrade is `http_status` with its status (503 counts
  under `ops.status.503`); a refused or reset connection is `transport`
  (so it now counts towards `socket_errors`); a server's close frame is
  `closed` with the close code as the native code, also when the next
  `ws_send` finds the connection closed (a close 1012 used to read
  `error`); a gRPC stream's `UNAVAILABLE` and `RESOURCE_EXHAUSTED` are
  `unavailable` and `resource_exhausted`; a Pub/Sub or Temporal HTTP
  error is `http_status` with its status. A gate on `ops.failed.error`
  for these adapters counts fewer failures; gate on the specific class.
- **A run whose generator was short of CPU is now INVALID (exit 2)**:
  `p99_wake_delay` is a default validity gate (5 ms; 10 ms with `--gate
  ci`; [ADR-037](docs/adr/ADR-037.md)). A run that passed before, with
  every other gate green, fails it when the generator's goroutines ran
  more than 5 ms late at p99, which puts up to that much of the
  generator's own delay into the reported latency tail (a saturated
  generator reads 37 ms and more). Give the generator spare cores, run
  fewer processes beside it, or spread the load over more workers;
  `--gate p99_wake_delay=off` restores the old verdict. Runs on other
  platforms than Linux, which cannot measure it, are not affected: the
  gate reads "not measured" and passes. `validity.json` and
  `summary.json` gain a `p99_wake_delay` record on every run.
- **`typhon mock-server verify` compares an endpoint whose capacity made
  requests wait, or rejected them, with the server's total time** (queue
  and service, `total` in `/mock/stats`) instead of its service time, or
  instead of skipping latency after rejections: the client times the wait
  for a worker too. Endpoints without a capacity are compared as before.
- **The demo's mock server has finite capacity** (`capacity` on every
  endpoint in deploy/demo/mock-config.yaml, sized to be at most 30% busy
  at the demo plan's load), so latency rises with load and a ramp finds a
  knee (about 43 checkouts a second, 3.3 times the demo's); at the demo's
  own load checkout queues for about 1 ms on average. Drop the
  `capacity` lines for the old, unlimited behaviour.
- **`summary.json` phases `dns`, `connect` and `tls` cover only the
  requests that opened a connection.** Their `count`, `avg_ms`, `min_ms`,
  `med_ms` and percentiles were over every request, with each reused
  connection recorded at the histogram's 1 µs floor (0.001 ms) instead of
  not at all: fake samples, so the percentiles read 0.001 ms and the mean
  was diluted by them. That data was wrong, not a meaning worth keeping,
  so these keys now describe the new connections (the time a connection
  takes to open) rather than gaining a parallel set. To keep reading the
  old quantities: the count over every request is the new `requests`,
  and the phase's part of the mean request time is the new
  `per_request_ms`. Other phases are unchanged. Bundles written before
  this still summarize with the old samples.
- **`ops.completed` and `ops.errors` count journeys, not requests**, as
  they always have; the names were misleading (a run of 130,001 requests
  showed `ops.completed` 30,000). They keep that meaning in `summary/v1`
  and are deprecated: read `completed` and the new `journey.failed` for
  journeys, and `ops.total`, the new `ops.ok` and `ops.failed` for
  requests.
- **The protobuf contracts are v1** ([ADR-034](docs/adr/ADR-034.md)):
  `typhon.worker.v1`, `typhon.adapter.v1`, `typhon.plan.v1`,
  `typhon.evidence.v1` and `typhon.refserver.v1`, under
  `proto/typhon/<name>/v1` with generated Go in `gen/go/typhon/<name>/v1`
  (contract version 1.0.0). The v0 packages under `contracts/*/v0` are
  gone. They now follow Buf's STANDARD lint with no exceptions and Google's
  API guidance: `...Service` names, one request and response per RPC,
  `_UNSPECIFIED` enum zeros, 0-based `*_index` fields, `optional` instead
  of sentinels, Timestamp and Duration in the worker contract. Until 1.0 a
  breaking change is declared with the `buf skip breaking` label and a note
  here. contracts/README.md lists the conventions and the deliberate
  deviations.
- **Sidecar adapters must be regenerated and rebuilt** against
  `typhon.adapter.v1`; a v0 sidecar is refused at Describe ("sidecar does
  not implement typhon.adapter.v1; rebuild it against contract 1.x"). See
  the migration table in [docs/adapters.md](docs/adapters.md). In short:
  `AdapterService`, `ManageSessions`, `DescribeResponse`,
  `ExecuteRequest`/`ExecuteResponse`, `SubscribeResponse`; enums for
  status, interaction shape and capture source;
  `*_unix_nano` time fields; `Cancel.target`; `ValidateResponse.problems`;
  no `limits` and no credit echo. An outcome must set its status:
  `OUTCOME_STATUS_UNSPECIFIED` counts as `adapter_fault` with error class
  `status_unspecified` (`pkg/adaptersdk` sets OK when a handler returns no
  error). `Prepare` refuses with a `FAILED_PRECONDITION` status instead of
  `ready: false`; the run still reports `prepare: <message>`. Go adapters on
  `pkg/adaptersdk` and `pkg/adapterkit` change imports and enum names; the
  Python echo sidecar's stubs are regenerated.
- **Workers and the controller must be the same release**, as before;
  a v0 worker cannot reach a v1 controller at all (the RPC paths changed:
  `WorkerControlService` with `RegisterWorker`, `OpenSession`,
  `UploadEvidence`, `ImportEvidence`, `WatchRun`; `RunAdminService` with
  `CreateRun`, `ListRuns`, `GetRun`, `CancelRun`). The compatibility
  switches for older peers are gone (`accepts_start_binding`,
  `accepts_sealed_prepare`, `upload_stream`): evidence is always uploaded in
  chunks (`UploadEvidence`), and a `--shared-upload-dir` reference uses
  `ImportEvidence`.
- **`RunAdminService` (was `RunAdmin`) changed shape** for `controller
  serve` clients: `GetRun` and `CancelRun` answer `GetRunResponse` and
  `CancelRunResponse` with the summary under `run` (were a bare
  `RunSummary`); `CreateRunRequest` renames `scenarios` to
  `scenario_paths`, `workers` to `worker_count` and `min_workers` to
  `min_worker_count`, and its `register_timeout`, `finish_grace`,
  `token_ttl`, `queue_timeout` and `prepare_timeout` are Durations (JSON
  `"90s"`, were `*_nano` integers); `CreateRunResponse.tokens_expire_time`
  is a Timestamp. `RunSummary` (also `GET /api/runs` and
  `GET /api/runs/{run}`) renames `workers`, `registered` and `uploaded` to
  `workerCount`, `registeredCount` and `uploadedCount`, `error` to
  `errorMessage`, and the `*UnixNano` times to RFC 3339 `createTime`,
  `finishTime`, `admitTime` and `queueExpireTime` (`null` when unset);
  `phase` is a `RUN_PHASE_*` enum name (was `queued`, `running`, ...);
  `verdictReady` is gone and `exitCode` is absent until the verdict exists.
  `GET /api/runs` is `{"runs": [...], "nextPageToken": ""}` and still lists
  every run, in progress first.
- **`ListRuns` paginates** (AIP-158): `page_size` 0 takes 100, a larger
  value than 1000 is coerced to 1000, a negative one is `InvalidArgument`;
  `page_token` and `next_page_token` are opaque. Pages follow a stable
  order, newest `create_time` first and then run id, and a token carries
  the last run's key, so runs that start or finish while you page are
  neither repeated nor skipped. `controller runs` follows the pages and
  still prints runs in progress first. A few `RunAdminService` fields
  carry protovalidate rules that restate refusals the controller already
  made (`worker_count` above 0, `max_lost_share` in [0, 1), `team`,
  `page_size` not negative); a request that breaks one is answered
  `InvalidArgument` and, for `CreateRun`, still counts in
  `typhon_serve_runs_refused_total{reason="invalid"}`. A request the
  controller answers in-band (an evidence receipt) is never refused by
  the schema.
- **`WatchRun` streams `WatchRunResponse`** with the status under
  `status`, and its request `interval` is a Duration (JSON `"1s"`, was
  `interval_nano`).
- **Worker contract fields were renamed** for Google's API guidance (a
  fleet runs one release, so this only matters to clients of
  `/api/status`, `WatchRun` and the generated Go): counts end in `_count`
  (`RunStatus.slot_count`, `uploaded_slot_count`, `prepared_slot_count`,
  `failover_count`; `FleetProgress.request_count`, `error_count`,
  `in_flight_count`, `vu_count`, `missed_count`, `reporting_worker_count`,
  `latency_sample_count`; `FleetStepLatency.sample_count`,
  `total_sample_count`; `ProgressUpdate.scheduled_op_count`,
  `completed_op_count`, `error_count`, `missed_count`, `in_flight_count`,
  `vu_count`, `window_op_count`, `window_error_count`,
  `omitted_step_count`; `in_flight_op_count` on heartbeats and worker
  status; `WorkerResources.cpu_core_count`); 0-based positions end in
  `_index` (`shard_index`, `vu_shard_index`, `data_shard_index`, were
  `*_shard_id`); `RunBinding.scenario_indices` is `scenario_indexes`, as
  `Step.capture_indexes` is; `RunBinding.scenario_index` and
  `WorkerStatus.scenario_index` are gone (`scenario_indexes` says which
  scenarios a worker runs); `RunBinding.max_upload_bytes` is unsigned.
  The dashboard reads the new keys.
- **Adapter contract cleanup**: `AdapterDescriptor.session_model` and the
  `SessionModel` enum are gone (the host never read them; it calls
  `ManageSessions` when a journey needs a session), `Credit.window_ops` is
  `op_count`, and `AdapterStats.in_flight` and `errors` are
  `in_flight_count` and `error_count`. Remove `session_model` from your
  `Describe` and regenerate.
- **`pkg/adaptersdk`: an unset status with an error is now `ERROR`.** A
  handler that leaves `Outcome.status` unset and returns an error other
  than a context cancellation or deadline now reports
  `OUTCOME_STATUS_ERROR`; in v0 the zero status was `OK`, so such
  outcomes counted as successes. Set the status yourself when the error is
  not a failure. An outcome with no status at all is classed
  `status_unspecified` whatever `error_class` the adapter set, in process
  and out.
- **Plan files must be recompiled; every plan digest changed.** The plan
  loader refuses any contract but 1.x, an empty one included ("plan
  contract X is not supported (want 1.x); recompile the scenario"). Hooks
  and allowed hosts are `Plan.hooks` and `Plan.allowed_hosts`; the hard end
  is `hard_end_offset_nano` (compiled) or an absolute `hard_end_unix_nano`
  (used when positive). The loader refuses an enum field the engine
  cannot read: an unknown number anywhere, and UNSPECIFIED for a step's
  opcode, a scenario's overload policy, a capture's source, a metric's
  measure, a data source's format, a hook's phase and a threshold's
  comparison and statistic (an SLO threshold carries its statistic in
  `slo`).
  SLO thresholds keep their encoded statistic in `Threshold.slo`. A
  differential test over 17 example and test plans showed the v1 compiler
  emits exactly the v1 image of every v0 plan. `pkg/plan` returns
  `*planv1.Plan`.
- **Evidence bundles written before this release need the release that
  wrote them**: readers refuse a manifest whose contract is not 1.x ("bundle
  was written with contract X; read it with the Typhon release that wrote
  it"). Binary members are byte-identical; only `manifest.json`'s
  `contract_version` changed. Re-record comparison and history baselines.
  `objectives.json` may show `lte` where it showed `<=` (the canonical
  comparison token; no verdict changes).
- **`/api/status` and `WatchRun` JSON changed** (v1 protojson): `phase` is
  `RUN_PHASE_*`; `startUnixNano`, `hardEndUnixNano`, `fleet.updatedUnixNano`
  and each worker's `leaseExpiryUnixNano` and `lastHeartbeatUnixNano` are
  RFC 3339 `startTime`, `hardEndTime`, `fleet.updateTime`,
  `leaseExpireTime` and `lastHeartbeatTime`, and an unset time is `null`;
  a worker's `lease` is `leaseState` (`LEASE_STATE_*`, and
  `LEASE_STATE_UNSPECIFIED` when it has no lease); `slot` is absent when a
  worker holds none (was -1); `verdictReady` is gone and `exitCode` is
  absent until the verdict exists. Counts and positions were renamed (see
  the worker contract note above). A worker's `progress.stepLatency[].metricIndex` is
  0-based (was 1-based `metricId`). The dashboard reads the new keys.
- The mock server's bidi echo method and the grpcstream adapter's default
  method are `/typhon.stream.v1.EchoService/Talk` (were
  `/typhon.stream.v0.Echo/Talk`); the unary echo is
  `/typhon.refserver.v1.EchoService/Echo`. Scenarios that name a method
  path must use the new one.
- `controller serve` refusals change reason for a run that could never fit
  a whole budget: `never_fits` instead of `memory` or `evidence` (the
  message says so). Without `--max-queued` or `--quota-file` admission is
  otherwise unchanged.
- A run with `controller --resume` (strict or not) no longer hands a
  started slot to another worker: a worker lost mid-run is a missing slot,
  not a failover, and a spare only fills a slot before the start
  (ADR-032). A strict `admission.json` gains `secret_check`; older readers
  ignore it.
- With `controller --resume` (strict or not) a started slot that never
  uploads makes the run invalid (`autonomous_slot_unaccounted`) whatever
  `--max-lost-share` says: its worker keeps its load through an outage or
  a partition, so the slot may have sent its whole share. fleet.json gains
  `autonomous_unaccounted_slots`; a strict `admission.json` gains
  `"resumable": true` (older readers ignore it) and `collect` refuses a
  pass or fail of such an execution with a missing slot. A resume by a
  binary that does not report its build is refused.
- `controller serve --quota-file`: a file that sets no `default` and lists
  no team (an empty or comment-only file, a bare `---`), a file of more
  than one YAML document and a quoted `weight` are now errors (refused at
  start, ignored with an error on SIGHUP) instead of lifting quotas.

- `typhon collect` of an earlier release calls a strict quorum that started
  with fewer slots than planned invalid (exit 2): its `final.json` covers
  the sealed slot count. Collect such executions with this release.
- In a strict execution, a worker that registers after the start is now
  told `run is started: ...` (FailedPrecondition, as before), which a
  `worker --spare` takes as the end of its wait (exit 0).

- Two new default validity gates can make a run invalid (exit 2) that
  passed before: `p99_queue_wait` (p99 wait for a free executor, at most
  5 ms; 20 ms with `--gate ci`) and `generator_resource_faults` (any
  request that failed because the generator ran out of open files or
  local ports). A run whose pool could not keep up used to pass while the
  target saw less than the plan; a run that ran out of file descriptors
  used to fail the target for the generator's own limit. Either can be
  changed or dropped like any gate (`--gate p99_queue_wait=lte:20000000`,
  `--gate generator_resource_faults=off`).
- A run that offered no load at all (setup took the whole run, say) is
  invalid as `no_load_offered`. It is not a gate, and `--gate` cannot turn
  it off.
- A latency threshold (p50 to p999, min, max, mean) on a step where every
  request failed now fails: it timed failures only. With at least one
  success it reads every sample, as before.
- Requests the target left unanswered through the whole graceful stop
  count as failed requests of the new error class `cut_off` (in
  `ops.failed`, `error_rate` and `errors` thresholds). Other requests cut
  by the run's end (no graceful stop, sent late in it, or the run stopped
  early) count only in the new counter `ops.cut_off`, outside the request
  totals.
- `objective_fail` in the JSON verdict is now true only when an objective
  failed. Failed journeys that no SLO covers set the new `journey_fail`
  instead. Scripts that read `objective_fail` to catch failed journeys
  should read `exit_code == 1` or `journey_fail`.
- Rates in the summary, report, history and `compare` are over the send
  window (start to the hard end), not the collection window with the
  graceful drain. Throughput reads higher, and correct, for runs with a
  drain.
- A fleet worker is judged on its own against the generator-health gates
  (`worker:<id>:<signal>`): one saturated worker makes the fleet invalid
  even when the merged numbers pass.
- Each `controller` and `local` run writes its evidence to a directory of
  its own, `<evidence-dir>/<plan>-<UTC time>-<suffix>/` (with `workers/`
  and `merged/`), and never removes an earlier one. Scripts that read
  `<evidence-dir>/<plan>/merged` must read the new path (printed as
  "merged evidence: ..."), or use `--out`. `run_id` in merged `run.json`
  and `fleet.json` is that id; the plan name is in `run_name`.
- `typhon compare` also flags an error rate that more than doubles
  (`--error-relative-tolerance 1`) once it rose by at least 0.1 point
  with 5 or more errors, and compares error rates per step.
- The arrival safety cap is 100,000,000 arrivals.
- The open-files refusal is lifted with `--allow-low-fd-limit`, no longer
  with `--allow-high-load`.
- A distributed Poisson scenario draws one random stream per worker, so a
  seed no longer gives the same per-arrival times as a standalone run (or
  an earlier release), and `arrival_index` is unique but may have gaps.
- More connections per target: HTTP spreads over more connection pools
  as concurrency grows, and `grpcstream` uses four connections per target.
  Set `transportShards: 1` or `connsPerTarget: 1` for the old behaviour.

### Added

- **TypeScript SDK** ([sdk/typescript](sdk/typescript), npm `typhon-sdk`):
  write sidecar adapters in TypeScript (`typhon-sdk/adapter`), drive runs
  on `typhon controller serve` (`typhon-sdk/client`), and use the
  generated code of every v1 contract (`typhon-sdk/proto`).
- **Python SDK** ([sdk/python](sdk/python), PyPI `typhon-sdk`): the same in
  Python 3.10+ (`typhon_sdk.adapter`, `typhon_sdk.client` with blocking and
  asyncio clients, `typhon_sdk.proto`).
- Both SDKs follow `pkg/adaptersdk` for credits, cancellation, deadlines
  and outcome statuses; their echo adapters pass the conformance host and
  `pkg/adapterkit` (new `TestExternalEchoAdapter`, run against a socket
  named by `TYPHON_CONFORMANCE_SOCKET`) and a `typhon run` in CI
  (`.github/workflows/sdk.yml`, `make sdk-test sdk-e2e`). They release
  from `sdk-ts-v*` and `sdk-py-v*` tags through npm and PyPI trusted
  publishing, with provenance, after a maintainer approves
  (`.github/workflows/sdk-release.yml`, [sdk/RELEASING.md](sdk/RELEASING.md)).
- **Releases for every platform and package manager**: archives for
  Linux, macOS and Windows on amd64 and arm64 (windows/arm64 is new), each
  with man pages and bash, zsh, fish and PowerShell completions; deb, rpm
  and apk packages; a Homebrew cask (`brew install --cask
  dipjyotimetia/tap/typhon`) and a Scoop manifest; and
  `typhon-adapters` archives with the `typhon-kafka`, `typhon-pubsub` and
  `typhon-temporal` sidecars. Builds are reproducible (commit timestamps,
  `-trimpath`), and the release notes are this file's section for the tag.
- **`scripts/install.sh`** installs a release after checking its SHA-256
  against `checksums.txt` and, when cosign is installed, the keyless
  signature (`--require-signature` makes that mandatory).
- **`typhon version --json` and `--short`**. A build without release
  ldflags reports the commit and commit time the Go toolchain recorded.
- **The GitHub Action downloads the release binary** and checks it against
  `checksums.txt` instead of building with Go; a version with no release
  is still built with `go install`.
- A redesigned docs site and README, and a new page,
  [How Typhon is built](docs/how-typhon-is-built.md), on how Claude Fable
  plans and reviews, Claude Opus implements and a person merges.
- Kafka producer and consumer options: `adapters.kafka.compression`
  (none, gzip, snappy, lz4, zstd), `linger`, `batchMaxBytes`,
  `maxBufferedRecords`, `acks` (all, leader, none), `idempotent` and
  `startOffset` (earliest or latest, for a new consumer group). Unset, they
  keep franz-go's defaults (snappy, 10 ms, 1,000,012 bytes, 50,000 records,
  all, idempotent, earliest), now documented. Values are checked when the
  scenario compiles. A produce payload's `acks` must be empty or match
  `adapters.kafka.acks` (it had to be empty or `all`).

- `grpcstream` takes `pause` (a duration or a range such as
  `200ms-1s`) to wait between a stream's messages instead of sending
  them in one burst. Its fields may also go in `payload` beside a JSON
  `url` (they override the url's), which used to fail every op as
  rejected. gRPC streams and WebSocket ops count their messages
  as `messages.sent` and `messages.received` (run-wide and per step), in
  `summary.json` counters and the text report, so frame counts can be
  checked against the server's.
- A 429 or 503 response's `Retry-After` hint is reported as the extra
  phase `retry_after` (http, WebSocket upgrades, the Pub/Sub and Temporal
  sidecars): the wait the server asked for, so a report shows how many
  refusals carried a hint and how long they asked to wait. Nothing reads
  it to slow the load.
- `ws_receive` takes a list in `match` (any entry may match) and
  `failOn`, a string or a list naming error replies: a message that
  contains one ends the receive at once as failed, error class
  `error_frame` (a gate can name `ops.failed.error_frame`), with the
  message as the `body` capture. An error reply used to wait out the
  step's timeout and count as a timeout, adding the whole timeout to the
  mean. `typhon validate` checks both fields' shapes and `count`.
- `typhon mock-server` can behave like a production service, each part
  off unless its config section is set: `pauses` (process-wide stalls),
  `warmup` (a slow start after start and reset), per endpoint `errors` (a
  mix of error kinds at their own rates: statuses with `retryAfter` or a
  slow `after`, TCP `reset`, `hang`, `truncate`, gRPC codes, WebSocket
  close codes) and `burst` (error rates multiplied in recurring windows),
  `payload` (long-tailed product description sizes), `http`
  (`idleTimeout`, `maxRequestsPerConn`, `maxConns`), `grpc`
  (`maxConcurrentStreams`, `maxConnectionAge`, `maxConnectionAgeGrace`,
  `keepaliveMinTime`) and `ws` (server pings, idle and maximum-session
  closes, unsolicited pushes, slow-consumer close, a session cap).
  `GET /api/products` takes `per_page` and `q` and links the `next` page.
  `/mock/stats` gains `errorsByKind` and `stalled` per endpoint, and
  `events` (pause and burst windows), `connections`, `ws` and
  `subscriptions` (Pub/Sub published, delivered, acked, dropped, backlog);
  the endpoint `ws.push` counts pushed messages, and an endpoint with
  hung requests gets `except_hung` (its times without them).
  `mock-server verify` compares latency on an endpoint with hung requests
  without them (the server's `except_hung` times against the client's
  histogram without its slowest that many) and requires the server's
  request and error counts to equal the run's.
  `examples/mocks/realistic.yaml` turns it all on.
- Every run on Linux measures the generator's wake delay, how late its
  goroutines run once what they wait for is ready, as a response waits
  for its executor before it is timed (`wake_delay_nano`, ADR-036): a
  kernel timer read through the network poller and handed between two
  goroutines, about 500 times a second, in open- and closed-loop runs.
  The summary shows it under GENERATOR (`wake delay`, p99, max and p50),
  the HTML report under Generator health and in the generator delays
  chart, and `summary.json` under `metrics.wake_delay_nano`. A p99 over
  2 ms adds a warning to the verdict's reasons (kind `wake_delay`); in a
  fleet it reads the worst worker's own p99 (fleet.json
  `per_worker.<id>.wake_delay_p99_nano`) and names that worker. The
  latency tail was inflated by the generator with every gate green: at
  3,000 req/s against a 2 ms server the reported p99 was 1.3-3.5 ms above
  the server's, and 1,000 closed-loop users on 2 saturated cores reported
  a p99 of 43-59 ms against the server's 4-5 ms in a valid run; the probe
  read 37-55 ms there and 0.1-0.7 ms on healthy runs. It is a lower bound
  (on 2 cores at 15,000 req/s it read 0.7-1.9 ms with the reported p99
  3.4-9.5 ms above the server's).
- Default validity gate `p99_wake_delay`: p99 wake delay at most 5 ms
  (`--gate ci`: 10 ms), judged per worker in a fleet like scheduler lag
  ([ADR-037](docs/adr/ADR-037.md); it was opt-in in ADR-036). A p99
  between 2 ms and the gate is a warning. Where nothing was measured (not
  Linux, or the probe's timer could not be created) the record has
  observed -1 and reads "not measured": the default gate passes on it,
  one set with `--gate p99_wake_delay=...` fails rather than passing on no
  samples. 2 ms, the scheduler lag's limit, was too tight a default:
  other processes on the machine push a healthy generator's wake delay
  past it, and in Typhon's own test suite run in parallel it made eight
  valid runs invalid.
- The REQUEST PHASES table of the text summary has a p99 column.
- Counters `ops.ok` (requests that succeeded) and `journey.failed`
  (journeys that failed), so every count says what it counts. Both can be
  named in `--gate`.
- `typhon mock-server`: an endpoint can have a finite `capacity`
  (`workers`, `queue`, `overflowStatus`, `queueTimeout`): at most
  `workers` requests are served at once, up to `queue` more wait, and the
  rest are rejected at once (503 by default). Off unless configured; the
  demo's config turns it on (see Upgrade notes). A new latency kind,
  `mixture`, is a weighted list of fixed, uniform and lognormal parts for a multi-modal
  service. `/mock/stats` adds, per endpoint, `rejected`, `queue` (the wait
  for a worker) and `total` (handler entry to the response written);
  `/metrics` adds `outcome="rejected"` and
  `typhon_mock_queue_seconds_total`. `examples/mocks/saturation.yaml` and
  `examples/scenarios/saturation.yaml` ramp past such a service's knee.
- `typhon demo-server` (refserver): `concurrency`, `queue_limit` and
  `overflow_status` in the script model the same finite capacity. Truth
  records add `seq` (keeps growing when the ring wraps), `queue_ns`,
  `sojourn_ns` and `rejected`; `service_time_ns` keeps its meaning.

- Legacy resume (ADR-032): `controller --resume --evidence-id ID` without
  `--execution-id` makes a run survive a controller restart. The run keeps
  a journal under `<evidence-dir>/<ID>/journal/` (options, start instant,
  roster with fencing tokens, run state, upload receipts); a controller
  started again with the same flags resumes it, and the verdict records
  `controller_outage_seconds` and fleet.json `"resumable": true`. A restart
  with another plan, options, build or secret, or of a run that never
  started, finished or was aborted, is refused (exit 3). New flag
  `controller --evidence-id`. `provision --resume` now works without
  `--strict` (it needs an evidence claim, prints the generated evidence id
  and runs every worker with `--spare`).

- Strict quorum (ADR-031): `controller --execution-id --min-workers K`,
  `controller submit --execution-id --min-workers K` and `provision --strict
  --min-workers K` seal the fleet before the workers prepare. The
  controller writes `fleet-seal.json` (started slot count and roster with
  new fencing tokens) when every slot is held or the register timeout
  passes with at least K, then the sealed workers prepare once for their
  re-sharded share within `--prepare-timeout` (new, default 5m; also on
  `controller submit` and `provision`) and the start intent must name
  exactly the sealed roster. Interactive controllers gain a `seal`
  command. `collect` and `--resume` understand sealed executions.
- `controller serve` queueing and team quotas (ADR-033). `--max-queued N`
  (default 0, off) lets a run that does not fit wait in a queue for at most
  `--queue-timeout` (1h) instead of being refused; each team's runs leave
  in submission order, teams share by weight, and a run the controller's
  own limits keep out is never overtaken. `--quota-file` (YAML, strict,
  reloaded on SIGHUP) sets per-team `max_runs`, `max_workers`,
  `memory_mib`, `evidence_mib`, `max_queued` and `weight`. A run that could
  never fit a whole budget or its team's quota is refused at once
  (`never_fits`, `team_quota`). `controller submit` gains `--no-queue`,
  `--queue-timeout` and `--wait-admitted`; `controller runs` shows a queued
  run's place, what it waits for and its timeout. New metrics
  (`typhon_serve_runs_queued`, `typhon_serve_queue_*`,
  `typhon_serve_team_*`, refusal reasons `queue_full`, `team_queue_full`,
  `team_quota`, `never_fits`) and events (`serve.run_queued`,
  `serve.run_dequeued`, `serve.queue_expired`, `serve.run_open_failed`,
  `serve.quotas_reloaded`, `serve.quotas_reload_failed`,
  `worker.run_queued`). A worker started for a queued run asks again about
  every second until the run is admitted. What opening a run would refuse
  about its plan (`--max-vu`, `--max-duration`, an absolute hard end) and
  a strict execution already on the evidence volume are refused at
  submission, not after a wait in the queue.
- Strict spares: `worker --spare` and `provision --strict --spare-workers k`
  now work with strict executions; a spare only takes a slot before the
  start (before the seal in a quorum) and exits 0 once the run starts.
- `provision --max-lost-share F` passes the tolerance to the controller. A
  strict render with spares, a quorum or a tolerance runs every worker pod
  with `--spare` and gives the worker Job the legacy retry shape, so one
  failed pod no longer fails the Job and stops the rest of the fleet.
- `make adapters` also builds the Kafka adapter as a standalone sidecar,
  `bin/typhon-kafka` (from `cmd/kafka-adapter`), and the demo image carries
  it at `/usr/local/lib/typhon/typhon-kafka`. `typhon run` still serves the
  Kafka adapter in process.

- [docs/demo-walkthrough.md](docs/demo-walkthrough.md): every report
  read from one real 30-minute run of the demo stack across all seven
  protocols (and a 3-worker run for the fleet views), with the run's
  summaries and `mock-server verify` table in docs/demo-run/. The report
  and Grafana pictures in the README and docs now come from that run.
- `typhon controller serve`: one controller that hosts many runs for
  many teams, each with its own plan, secret, run-scoped tokens, evidence
  directory and fleet. `typhon controller submit` (with `--wait`),
  `controller runs` and `controller cancel` drive it. Admission is refused,
  not queued, past `--max-runs`, `--max-workers-per-run`,
  `--memory-budget-mib` or `--evidence-budget-mib`
  ([ADR-030](docs/adr/ADR-030.md)).
- Lost-worker tolerance: `controller --max-lost-share F` and `local
  --max-lost-share F` keep a fleet valid when the share of the load lost
  workers owned (the new `lost_load_share` record) is at most F. Nothing
  measured is scaled up ([ADR-024](docs/adr/ADR-024.md)).
- Quorum start: `--min-workers K` on `controller`, `local` and `provision`
  starts with the workers that registered (at least K) when
  `--register-timeout` passes and re-shards the whole plan over them; the
  verdict records `workers_started` ([ADR-025](docs/adr/ADR-025.md)).
- Spare workers: `worker --spare`, `local --spare-workers k` and
  `provision --spare-workers k` keep standby workers that take over a
  failed slot as soon as its lease lapses.
- `controller --resume` for strict executions: a restarted controller
  resumes the execution from its journal, workers keep their load through
  the outage, and the verdict records `controller_outage_seconds`
  ([ADR-026](docs/adr/ADR-026.md)). `provision --strict --resume` lets the
  controller Job start a new pod.
- Live fleet percentiles: the controller dashboard, `/api/status`, Watch
  and `/metrics` show the fleet's true p50/p95/p99 over the last 10
  seconds, merged from histograms the workers send with heartbeats, and
  per step for the busiest `--live-steps` steps (default 10)
  ([ADR-027](docs/adr/ADR-027.md)).
- Chunked evidence uploads with per-chunk SHA-256, and `--shared-upload-dir`
  on `controller` and `worker` to upload a `file://` reference on a shared
  volume instead of the bytes ([ADR-028](docs/adr/ADR-028.md)).
- `controller serve --metrics-token` (or `TYPHON_METRICS_TOKEN`): a bearer
  token for scraping its `/metrics`, which otherwise needs the admin
  token. A run's `/runs/<run-id>/metrics` and `/api/status` need a token
  of that run.
- `controller --max-concurrent-uploads`, `--max-upload-mib`,
  `--max-bundle-mib` and `--max-bundle-series`.
- HTTP adapter options `transportShards`, `connectionMode: shared|perUser`
  (connections of its own for each user, for targets behind
  connection-level load balancers), `localAddrs` (source IPs to rotate
  over, past one address's ephemeral ports) and `maxIdleConnsPerHost`;
  `grpcstream` option `connsPerTarget` (default 4).
- `--allow-low-fd-limit` on `run`, `worker` and `local`.
- The summary and HTML report show success-only latency (a "succeeded
  only" row; "p95 ok" and "p99 ok" columns) for steps with errors, and a
  "Drain" row for the graceful drain after the hard end.
- `run.json` records `send_window_nano`, `drain_nano` and `setup_nano`;
  `summary.json` records `send_window_s` and `drain_s`.
- Interval snapshots record `in_flight_peak`, `vus_peak` and generator
  health: `gen_open_files`, `gen_heap_bytes` and `gen_gc_pause_max_nano`.
- `--gate ops.failed.cut_off=lte:N` bounds requests cut off at the end
  that the target left hanging, and `--gate ops.cut_off=lte:N` those cut
  by how the run ended.
- Every process raises its open-files soft limit to the hard limit at
  start, and in a container with a memory limit and no `GOMEMLIMIT` sets
  the Go memory limit to 90% of it.
- A run holds a 32 MiB heap reserve that is never written, unless `GOGC`
  is set or the Go memory limit is under 1 GiB: with the smaller heaps of
  sparse histograms a fleet worker collected garbage about 3.5 times as
  often as before and its scheduler lag tail grew.
- `typhon_request_duration_seconds` gains 120 s and 300 s buckets.
- Named variables in scenarios: data columns by header, `vars:`, captures
  with `as:` and `set: {var: ...}`, used as `{{name}}` in templates and
  `name` in expressions. They compile to the same plan as numbered slots.
- `if:` / `then:` / `else:` steps, and an implicit `end` after a scenario's
  last step.
- Thresholds by step (`{step: shop/login, p99: "<250ms"}`), with
  `abortOnFail` and `abortGrace` to stop a run as soon as a threshold fails.
- `multipart:` HTTP bodies with file parts.
- `typhon run` and `typhon local` run `hooks.setup` and `hooks.teardown`.
- `--gate ci`, a validity profile for shared CI runners.
- Ops on `grpc`, `grpcstream`, `websocket` and `kafka` no longer need a
  `capabilities:` entry.
- `make adapters` builds the Pub/Sub and Temporal sidecars; the demo image
  (`docker build --target demo`) carries them.
- `users: {count: N, iterations: K}` (`vus:N,iterations=K`): each user
  runs the journey at most K times, and the run ends when every user is
  done or at `hardEnd`. Iterations left undone are counted as
  `vu_iterations_not_run`, and the run summary and report show how many
  of the planned iterations the capped users ran
  ([ADR-021](docs/adr/ADR-021.md)).
- A warning when a scenario's `stages:` or user ramp last longer than the
  run, and the `arrivals.beyond_end` counter for the designed arrivals the
  run's end cuts, in the evidence, the summary, the HTML report and as a
  `--gate` signal. `typhon run`, `local`, `controller` and `provision`
  print the warning.
- A GitHub Action (`action.yml`), runnable examples under
  [examples/scenarios](examples/scenarios), SECURITY.md, STABILITY.md and a
  code of conduct.

### Changed

- The demo plan (`deploy/demo/plans/shop.yaml`) gives its shopper
  scenario an availability SLO of 98%. The mock fails 1% of checkouts on
  purpose, and with no SLO every demo run ended FAIL (exit 1) on those
  journeys; they now fit the error budget and a healthy run passes. The
  demo CI check (`ci-check.sh`) requires exit 0 instead of accepting exit
  1 for checkout failures, and the demo walkthrough is re-recorded from new
  runs.
- Captures read a response once, with a single-pass JSON scanner, instead
  of decoding the whole body into a tree three times per capture: a
  `json_pointer` capture on a 21 KB body takes about a tenth of the time
  and 12 allocations instead of 5,900 (480 KB to 27 KB). The HTTP journey
  probe (1,500 journeys/s x 5 steps, 4 captures) uses about 25% less
  generator CPU (1.21-1.33 to 0.94-1.05 cores) and passes its validity
  gates where it was INVALID before. Captured values are unchanged,
  including duplicate keys (the last wins) and large integers.

- While an open-loop scheduler runs, the process holds one P more than its
  `GOMAXPROCS` (the default, a value you set, or a `typhon local`
  worker's share) for the timing thread, and gives it back when the load
  ends (to the runtime's default when it was the default, so GOMAXPROCS
  keeps following CPU affinity and the cgroup quota). The timing thread sleeps between arrivals in a syscall, which
  gives up its P; once the executors held every P it waited on waking for
  one of them to yield, so arrivals went out late with CPU to spare. With
  the reference server answering in 2 ms, 1 core at 6,500 req/s was
  invalid in 1 of 3 runs (scheduler lag p99 19 ms, 0.7-0.9 ms in the
  others) and is valid in 3 of 3 (0.1-0.3 ms) with slightly less CPU. On
  2 cores at 10,000 req/s, scheduler lag p99 is 0.06-0.31 ms instead of
  0.11-0.47 ms, queue wait p99 0.34-0.86 ms instead of 0.95-1.6 ms and the
  reported p99 about 1 ms closer to the server's own (4.3 against 5.3 ms
  on average over five runs each, server 2.4 ms), for about 10% more
  CPU. At 15,000 req/s on 2 cores, where CPU runs out, it does not move
  the edge.
  Holding the P through the sleep, a `SCHED_FIFO` timing thread, a shorter
  kernel time slice and a longer final spin were measured too and were
  no better or worse.

- Interval snapshots reuse one pooled zlib compressor instead of building
  a new one (about 1.2 MB) per series per snapshot. A 17-series snapshot
  allocates 14 KB instead of 19.8 MB and takes 0.9 ms instead of 8 ms; at
  1,000 req/s that removed one GC per second and about 30 MB of RSS. The
  encoded histograms are byte for byte the same.

- The HTTP adapter caps its connections per host at the run's concurrency
  (the `inFlight` ceilings plus closed-loop users) across its pools, splits
  `maxIdleConnsPerHost` over the pools instead of applying it to each, and
  closes idle connections after 10 s instead of 90 s (new option
  `adapters.http.idleConnTimeout`). After a stall, a run at 12,500/s with
  `inFlight: 12500` on 2 cores opened 17,000 sockets (more than its
  ceiling, past the open-files limit at 15,000/s) and kept most of them
  for the rest of the run; now it stays under the ceiling and closes the
  surplus within 10 s. Waiting for a connection at the cap is reported as
  the `blocked` phase. A journey idle on a host for longer than
  `idleConnTimeout` now reconnects. A plan with a `fork` gets no default
  cap: its branches send at once, and a cap sized by journeys made them
  wait for each other (40 journeys of a request and two branches against
  a 100 ms server reported p99 204 ms and passed). `maxConnsPerHost: 0`
  removes the cap. Each pool's share of the cap has 5% and 4 connections
  of headroom, so journeys that hash unevenly to pools do not wait.

- `typhon local` gives each worker process its share of the CPU cores:
  `GOMAXPROCS` = usable cores / processes (at least 1), which follow CPU
  affinity and the cgroup quota (also for the default `--processes`), plus
  the timing thread's P that every run adds while its load runs. Each
  worker used to size its runtime for every core: with 3 workers on 3 cores, GC
  stop-the-world time was about 11 times that of one process at the same
  rate. A `GOMAXPROCS` set in the environment is kept; more processes than
  cores is warned about.

- `typhon mock-server` draws each endpoint's latency and errors from its
  own stream, derived from the seed and the endpoint's name, so a seed
  gives the same sequence per endpoint whatever the traffic to the others.
  The sequences differ from earlier versions for the same seed.
- `typhon mock-server` records stats under a lock per endpoint instead of
  one for the whole server, and builds no strings per request.
- `/mock/stats` and `/metrics`: a request the capacity rejects counts as an
  error in `errors`, and under `outcome="rejected"` (not `"error"`) in
  `typhon_mock_requests_total`; the demo dashboard's error rate counts
  both. It is not a service-time sample: the top-level percentiles and
  mean and `typhon_mock_service_seconds` cover requests served, while
  `count`, `queue` and `total` still include rejected ones (they were in
  the service figures at about 0 ms, pulling them down).
  `typhon mock-server verify` compares an endpoint that rejected
  requests with its `total` time, which includes them. refserver truth
  records and the accuracy harness leave `rejected` records out of service time.
- `typhon mock-server` and refserver record a request whose client went
  away while it queued for a worker or was served, which they used to
  drop, so their counts agree with the client's: `/mock/stats`
  `cancelled` (counted in `count` and `errors`, not in service time),
  `typhon_mock_requests_total{outcome="cancelled"}`, and a refserver truth
  record with `cancelled: true`. The demo dashboard's error rate counts
  them.
- refserver's truth ring no longer moves 10,000 records on every append
  once full, and the `--truth-log` file is written through a buffer
  (flushed every 100 ms, on each `/control/truth` query and on shutdown).

- `--help` text: `--lab` on `run`, `debug` and `capacity` now lists all
  its effects, as on `worker` and `local` (in-memory Kafka, Pub/Sub and
  Temporal stand-ins, and sidecars not pinned in adapters.lock);
  `--out-requests` lists the phase columns (`blocked_ms` to `receiving_ms`);
  `local --lease-ttl` and `controller serve --lease-ttl` give the same
  default formula as `controller --lease-ttl`; `worker --token` no longer
  shows a bogus value name; `typhon correlator` and `provision
  --correlator` say that workers do not use the standalone correlator yet,
  and `provision --correlator` says it renders a Service and a Job.
- `typhon debug` prints each trace line as `FILE:LINE:COL: OPCODE`, with
  `: DETAIL` after it when the step failed or forked, instead of
  `FILE:LINE:COL:` with nothing after the colon for a step that succeeded.
- `contracts/schemas/scenario.schema.json` no longer accepts
  `hooks.sessionInit`, which the compiler has refused (PF009) since 0.1.0,
  so an editor using the schema flags it too.
- The HTML report's embedded data and saved theme use the ids `ty-data`
  and `ty-theme` (were `pf-data` and `pf-theme`), and the controller
  dashboard keeps its token under `ty-token`; a theme or token saved by an
  earlier release is not read, so pick it again once. Temporary files and
  socket directories are named `.ty-bundle-*`, `.ty-out-*`, `ty-kafka-*`
  and `ty-ad-*` (were `pf-`).
- Docs: the quickstarts in the guide and on the docs site start
  `typhon mock-server` (port 8080), which the `typhon init` starter
  targets; they started `demo-server`, so the first run failed. The site's
  `--smoke-quickstart` check now runs the unmodified starter and requires
  exit 0, or exit 2 when `p99_scheduler_lag` is the only failed validity
  signal (a busy shared runner), with every request answered 200.
- Docs: `contracts/TIMING.md` lists the seven validity gates Typhon
  computes, with their `--gate ci` values, and separates scheduler lag from
  queue wait. The `generator_cpu_util`, `subscription_lag_p99`,
  `clock_offset_max` and `queue_saturation` signals, which were never
  computed, are removed ([ADR-035](docs/adr/ADR-035.md)). It also says
  what the Queue policy does (a live run waits for room, so the wait is
  scheduler lag) and which samples are clamped or left out. No verdict
  changes.
- Docs: new documentation index and glossary (`docs/README.md`), ADR index
  (`docs/adr/README.md`), a rewritten `docs/architecture.md` (overview
  diagrams, dependency rules now checked by `internal/archtest`), and in
  the guide a table of contents, a k6/Locust/JMeter concept mapping, one
  definition of `--lab`, an environment variable table, the GitHub
  Action's inputs, a loopback controller/worker example, the
  `X-Typhon-Synthetic: 1` header and the fields and flags that were only in
  `--help`. `summary.json` phase, data and SLO fields moved from
  docs/reporting.md to docs/observability.md.
- `typhon controller --evidence-id` with `--execution-id` now says
  `--evidence-id is for a standard (non-strict) run`, the docs' term,
  instead of "a legacy run".
- `go test ./internal/archtest` now re-runs when a Go file of the module
  changes, instead of reporting a cached pass after a forbidden import was
  added.
- The docs site no longer publishes contributor and agent notes
  (CLAUDE.md, REVIEW.md, `.claude/`, `.github/`, `prototypes/`); the
  original specs are listed under "Design history".

- The local arrival safety cap is 100,000,000 arrivals (was 10,000):
  it is a typo guard, not a size limit.
- The executor pool is elastic by default: it starts at the scenarios'
  `inFlight` ceilings (at most 256) and grows while arrivals queue, up to
  the `inFlight` ceilings or, for a scenario without one, a limit derived
  from the memory limit (100,000 when none is known). The 4,096 cap is
  gone. `--executors N` still fixes the pool.
- Built-in adapters (HTTP, gRPC, gRPC streams, WebSocket) run on the
  journey's goroutine with no adapter credit window, so closed-loop users
  are no longer throttled to 256 at a time. Sidecar adapters keep it.
- A standalone run's clock starts after setup (hooks, data loading,
  adapter start-up), so setup no longer eats into `hardEnd`; setup is
  still bounded by the run's length.
- The open-files preflight counts only journeys that certainly hold a
  connection each (WebSocket, HTTP/1.1, `connectionMode: perUser`); HTTP
  that may multiplex over HTTP/2 only warns. A fleet worker checks its
  share right after it registers, so it leaves before the start, and
  again when a quorum start re-shards the plan over fewer workers.
- Requests and checks are recorded as they complete, not when their
  journey ends, so live metrics, intervals and `abortOnFail` see long
  journeys as they run.
- `interrupted_journey_rate` is judged over the journeys that could still
  be in flight at the hard end, as well as run-wide, so a long run's early
  journeys no longer dilute it.
- `count` thresholds count every operation of the step, failures without
  a latency sample included.
- Prometheus error series (`status="error"` by error class, and HTTP 401,
  403, 404, 429, 500, 502, 503 and 504) exist from the start at 0, so the
  first errors show in `rate()`. Error classes and status codes a sidecar
  reports are bounded per run; the rest count as `other`.
- `controller --finish-grace` defaults to 2 minutes plus 250 ms per worker
  (`local`: 1 minute plus 250 ms per worker), and the default lease grows
  by 1 s per 100 workers past 100, up to 15 s. A queued upload keeps its
  place for up to 30 minutes.
- The controller's dashboard tile that showed the slowest worker's p95 is
  now labelled "Worst worker p95", beside the fleet's p95 and p99
  (`typhon_controller_worst_worker_p95_seconds`).
- Merged fleet time series split each worker's counters across the
  buckets its interval overlaps, so misaligned workers no longer show a
  flat rate as a saw-tooth. Per-worker series moved to
  `merged/worker_intervals.json`.
- `typhon provision` sizes worker and controller pods from the load
  (in-flight journeys, users, arrival rate, series and run length), up to
  8 CPUs and 8Gi per worker, and scales the Jobs' deadlines with the run.
- `controller --resume` without `--execution-id` says why it is refused.
- `typhon compare` prints one error-rate line per step and compares
  throughput over like windows when one run predates send windows.
  `--history` records say which window their rates are over.
- Protobuf packages are `typhon.*.v0` (were `pulseforge.*.v0`).
- `typhon init` writes a shopper journey against `typhon mock-server`.
- APDEX counts every failed request as frustrated, however fast it failed.
- The Temporal and Pub/Sub adapters are sidecar extensions under
  [extensions/](extensions/), no longer built into the `typhon` binary.
  They are configured with adapter options (`project`, `emulator`, `token`;
  `http`, `namespace`, `task_queue`, `api_key`) instead of environment
  variables.
- `typhon --help` groups commands; internal ones are hidden and some are
  marked experimental.

### Removed

- `PULSEFORGE_*` environment variables and `.pulseforge/allow`.
- `TYPHON_PUBSUB_*`, `PUBSUB_EMULATOR_HOST` and `TYPHON_TEMPORAL_*`: use
  the sidecars' adapter options.
- `hooks.sessionInit` (per-journey setup belongs in steps).

### Fixed

- `typhon controller submit`, `runs` and `cancel` sent the admin token over
  plain HTTP when `--tls-key` or `--tls-server-name` was given without
  `--tls`, `--tls-ca` or `--tls-cert`. Any TLS flag now turns TLS on, as it
  already did for `typhon worker`, and `--tls-key` alone reports that it
  needs `--tls-cert`.
- `typhon mock-server verify` gives up reading `--stats` after 30 s
  instead of waiting forever on a server that does not answer.

- A WebSocket message over the read limit, or a frame the protocol
  forbids, was class `transport` and counted in `socket_errors`; it is now
  class `protocol`, which does not.
- Kafka produces acknowledged after their deadline but before the host
  gave up on them were answered TIMEOUT ("the record was written") and
  counted in neither `ops.ok` nor `ops.completed_after_timeout`, so records
  written exceeded the run's counts; they now count in
  `ops.completed_after_timeout`. The run also waits up to the graceful stop
  at its end for timed-out ops still unanswered before it counts
  `ops.timeout_unanswered`, and counts no late outcome after that, so an
  op is never in both counts. An outcome that arrived just as the host gave
  up on its op is no longer lost (the op stayed unanswered forever).
- The report summed the `retry_after` phase (the wait a 429 or 503 asked
  for) and the WebSocket `rtt` phase (a round trip overlapping `waiting`
  and `receiving`) into a step's mean, its largest phase and the stacked
  phase bars, as if the request had spent that time. They are now shown
  beside the phases, marked "not in mean", and `summary.json` gives them
  no `per_request_ms`.
- The reason for a failed `adapter_backpressure_time_fraction` gate said
  "the generator did not deliver the load it promised", which reads as a
  generator fault; the usual cause is a target slower than the planned
  rate, such as a Kafka broker quota. It now says that an adapter had its
  whole credit window in flight and unanswered, and explains that timed-out
  work an adapter cannot stop keeps its credit until it finishes.
- A Kafka produce that timed out but was written anyway was reported only
  as a timeout: once a record is in a produce request (one the client holds
  back while a broker throttles it for a quota), cancelling the op cannot
  take it back, and the late acknowledgement was dropped. A run against a
  256 KiB/s quota reported 3,780 records produced while the topic gained
  17,074. The run now counts an adapter's late success for an op it already
  answered in `ops.completed_after_timeout` (and
  `ops.completed_after_timeout.<adapter>`; `ops.completed_after_cancel` for
  cancelled ops), timed-out ops still unanswered when the evidence is
  written in `ops.timeout_unanswered`, and broker throttles in
  `kafka.throttle` and `kafka.throttle_nano`. The summary shows `done late`,
  `unanswered` and `kafka quota` lines and a warning, so `ops.ok` plus
  `ops.completed_after_timeout` is what the topic gained (17,074 = 3,780 +
  13,294 in that run). The op itself still counts as a timeout. The Kafka
  adapter answers such a produce OK (it answered TIMEOUT); any sidecar can
  do the same ([adapters.md](docs/adapters.md)).
- A sidecar adapter (built on `pkg/adaptersdk`, Kafka included) no longer
  walks every operation in flight for each Cancel the host sends when an
  operation times out: a single-op cancel is a map lookup (45 ns instead of
  155 µs with 20,000 in flight). Under mass timeouts this was a quarter of
  the generator's CPU; a 30 s Kafka run against a broker quota (2,000
  produces/s, 20,000 in flight) went from 1.21 to 0.64 cores, scheduler
  lag p99 7.9 to 2.3 ms and wake delay p99 7.0 to 1.0 ms.

- A CEL expression that reads a captured body (`contains()`, `sha256`,
  comparisons) no longer fails at run time once the body passes a few
  kilobytes (about 6 KB for a bare `contains`, 2.5 KB in a larger
  expression) while `typhon validate` accepted it. The cost budget is now
  256 plus 2 per byte of the longest variable, `contains` and `matches`
  are priced as one pass over both strings instead of their product (Go's
  regexp runs in time linear in its input; the product rejected any
  pattern over about 80 characters, such as a UUID check, on a slot, at
  validate and at run time on a 64 KiB or 1 MiB slot, while a 300 KB slot
  ran on the budget's rounding), and validate checks
  each expression against that budget for variables up to 1 MiB, so what
  validate accepts runs, and what would exceed the budget (deep
  `hex_encode` nesting, nested loops over the variables) is reported at
  validate.

- **WebSocket latency no longer includes the generator's own delay in
  seeing a reply.** `ws_receive` dated a reply when the connection's
  reader goroutine got to it, which on a busy generator was milliseconds
  after it arrived: with 3,000 connections on two cores of a shared
  machine the reader ran 0.7 ms (p50) to 48 ms (p99) after the kernel
  received the reply. A run that passed reported a `rtt` p99 of 8.8 ms
  against 1.7 ms on the wire; on a loaded machine, 92 ms against 13 ms. A reply is now
  dated by the kernel's receive time (Linux, `SO_TIMESTAMPNS`), and the
  op completes then: measured against packet captures of the same runs,
  `rtt` and the `ws_receive` latency now agree with the wire within a
  few per cent at p50, p95 and p99. Other platforms date a reply when it
  is read, as before. The first `ws_receive` after a `ws_send` on its
  connection is measured from when that send began, as an HTTP request
  is, not from when the journey reached the receive: with the reply dated
  by its arrival, a generator that stalled between the two ops took the
  stall off the reply's latency, and under load reported it below the
  server's own processing time (0.2 ms under at p95 against the mock
  server; a reply already queued read about 0). A later `ws_receive`
  with no send in between (server push) is measured from when the
  journey reaches it, as before.
- The advice for a large `blocked` phase no longer says to lower the
  in-flight ceiling: the HTTP adapter caps its connections at the run's
  concurrency, so waiting at the cap means the run's journeys held every
  connection (the target was slower than the rate allows, or connections
  were being reopened). It now says so, suggests sizing `inFlight` to rate
  x latency (which raises the cap), and still names `maxConnsPerHost` and
  `connsPerTarget` when the plan sets them.
- The last progress line printed the rate of its final few milliseconds
  (1535.2 req/s for a 497 req/s run); it now prints the run's mean,
  `req/s mean`, and drops a p95 taken over less than half a print
  interval.
- Request rates no longer count requests that failed on the generator
  (`generator_fault`, such as running out of file descriptors) and never
  reached the target: the summary's TRAFFIC mean and peak, the report's
  Throughput and throughput charts, and `typhon history compare` use
  requests sent. The summary and report list the others as "not sent".
  Per-step counts and rates (the LATENCY and step tables, and
  `summary.json` `metrics.*.rate_per_s`, whose meaning is unchanged) still
  include them; docs/observability.md says how to get the sent rate from
  `summary.json`.
- The invalid-run advice for queue wait no longer says the target saw
  less than the planned rate (arrivals were sent late; the count can still
  match the plan) and names the in-flight ceiling before CPU. The
  scheduler-lag advice says lag comes from CPU contention below full CPU
  use and points at spare cores and fewer co-located processes instead of
  "more CPU".
- Request phases that did not happen are no longer recorded: a reused
  connection's `dns`, `connect` and `tls` (reported as 0) were stored at
  the histogram's 1 µs floor, so `summary.json` showed connect mean
  0.001 ms over 70,000 reused connections. Those phases now cover only
  the requests that opened a connection; `summary.json` phases gain
  `requests` and `per_request_ms`, the text summary says "in 12 of
  70,000", and the report's phase table has a Requests column. The
  phase chart and "largest phase" still split the mean request time.
- refserver: `"fixed_ns": 0` was taken as "unset" and slept 1 ms, so the
  accuracy harness's zero-latency baseline was 1 ms too high. 0 now means
  no sleep; left out, it is still 1 ms.
- bench/accuracy took "the records after the run started" by slice
  position, which is empty once the server's ring is full; it now uses
  the records' `seq`.

- The allowlist check before a run read only steps whose request was a
  bare URL. A step that also set `headers`, `body`, `json`, `query`,
  `form`, `multipart`, `method`, `payload` or `expectStatus` and named a
  host not on `allowHosts` was not refused: the run started and every
  request failed as `rejected` (exit 1). Such a run is now refused before
  it starts with `targets not allowlisted: HOST` (exit 3), or the host is
  prompted for on a terminal, as for a bare URL. The check now reads hosts
  the way the adapters do, so a trailing dot (`localhost.`), a port on an
  allow entry (`127.0.0.1:8080`), letter case and the spelling of an IP
  address (`::ffff:127.0.0.1`, `2001:DB8:0::1`) no longer make a listed
  host look unlisted.
- The container image built without `--target` (as the release and CI
  builds do) is the core image. The demo stage was the last stage of the
  Dockerfile, so `docker build .` and the published image
  carried the demo sidecars and plans and lacked the OCI labels. The core
  stage is now named `core` and comes last; the release and CI builds also
  pass `--target core`.

- A strict `--resume` keeps the run state: a paused execution resumes
  paused (and stays invalid for the pause), an interrupted one stays
  interrupted, one stopped for a lost worker stays stopped, and an aborted
  one is not resumed (`run-state.json`).
- A strict `--resume` with another `--secret` is refused (exit 3) instead
  of turning every slot into a missing one.

- A worker registering on a failed run is refused (`run is failed`), so a
  spare ends instead of waiting.
- A strict `--resume` refuses an outage record (`resume-NNN.json`) it
  cannot read or that belongs to another execution, instead of dropping it
  from `controller_outage_seconds`.
- `controller serve` refuses a strict execution id it already ran
  (AlreadyExists) instead of dropping the finished run's listing for a run
  that cannot open.
- A cancelled hosted run waits for its uploads on the Host's clock and poll
  ticker.
- A worker with autonomy (`--resume`, strict or not) no longer loses its
  slot's evidence when a controller outage spans the hard end: its lapsed
  lease no longer cuts the graceful stop.
- A worker with autonomy whose engine returns after the hard end and
  graceful stop with its lease lapsed keeps its evidence and retries the
  upload for its whole upload window, instead of reporting a lost lease.
- With `--resume`, a worker whose lease lapsed while the controller stayed
  up (a partition) renews it at its own fencing token when it reaches the
  controller again and uploads; before, it was refused and the run could
  pass within `--max-lost-share` while the target took the slot's load.
  Drivers keep waiting for such a slot until the deadline.
- A controller resumed with `--auto` after the deadline and the finish
  grace waits for uploads at least the lease TTL plus 10 s, so workers
  still retrying are not cut off.
- A strict quorum's worker no longer dies when the seal lands between a
  heartbeat and its lease renewal (its renewal used the pre-seal token and
  the sealed execution was lost).
- `--prepare-timeout` above 5 minutes works: the sealed workers are told
  the bound (they gave up after 5 minutes before).
- A strict (or resumable) worker can no longer upload before the start; a
  seal refuses an execution with stored evidence.
- A Start that fails after a resumable run journaled its start says the run
  can never start (abort it) instead of looking retryable.
- The evidence root is synced after a run directory is created, and a
  resumable run syncs a stored bundle before taking the commit lock.
- `controller serve`: a run that the memory or evidence budget keeps out is
  no longer overtaken by later runs of teams with fewer runs in progress;
  a data race on a hosted run's evidence id is gone; a strict execution
  cancelled or timed out in the queue may be submitted again; `submit
  --wait-admitted` works against a controller older than the queue; and a
  forged worker token gets the same `bad token` answer whether its run is
  active or unknown, so active run ids cannot be probed.

- HTML report: a long objective or validity label (such as "Requests
  failed for lack of generator resources (files, ports)") pushed the
  Result column out of its card at 1440 px; the labels now wrap.
- HTML report: the Load balance card said an even split means every
  worker kept up, so a healthy uneven split read as a worker falling
  behind. It now says that shares follow how the plan was split, and that
  a worker that fell behind shows as missed arrivals and a throughput drop.
- The demo plan (deploy/demo/plans/shop.yaml) ran out of data after
  about 15 minutes: its sequential `range:1-100000` source does not wrap,
  so in any longer run every new journey failed as `data_exhausted`. The
  range now lasts for days.
- An open-loop run whose executor pool could not keep up queued arrivals
  and passed while the target saw about half the planned rate; it is now
  invalid on `p99_queue_wait`, and with the elastic pool it keeps up.
- 2,000 closed-loop users against a 100 ms endpoint sent about 2,700
  requests/s and were invalid for adapter backpressure; they now send
  about 18,000/s on 4 cores.
- Requests in flight at the hard end vanished from every count; a target
  that hung 4% of requests passed with 0% errors.
- A step that only failed fast passed its latency objective.
- `summary.json` and `typhon report` said FAIL for a run whose failed
  journeys were all inside an SLO's error budget; every reader now agrees
  with the run, also on `abortOnFail` runs.
- `abortOnFail` no longer aborts on the first failed request.
- Rates were divided by a window that included the graceful drain (38/s
  reported for about 50/s sent).
- Setup that took the whole run (a large CSV with a short `hardEnd`)
  passed with no requests sent.
- "Peak in flight" and "Peak VUs" missed bursts between interval readings;
  they are true high-water marks now.
- A run that ran out of open files counted the failures against the
  target and then could not write its evidence; it now holds descriptors
  back for the bundle and is invalid.
- Only Typhon's own `EMFILE`, `ENFILE`, `EADDRNOTAVAIL` and `EADDRINUSE`
  count as generator faults, never a target's error text.
- A fleet run no longer judges a worker's small sample against the
  fleet's p99 and rate limits by chance: the per-worker rate and p99
  gates fail a worker only when its excess is too large to be chance.
- A second `controller` or `local` run of a plan deleted the first one's
  evidence.
- Large fleets lost tail uploads (workers gave up after a minute in the
  upload queue) and the controller could run out of time merging: the
  merge is about 15 times faster and reads intervals from disk, so its
  memory no longer grows with run length times workers.
- The fleet's longest GC pause was the sum of the workers'; it is the
  largest.
- Memory: histograms are sparse in memory, interval snapshots are not
  held, data files are streamed with only the shard's rows kept, HTTP
  responses are captured only for steps a `bind` can read, and `typhon
  report` loads evidence sparse (a 300-step report: 9.2 GB to under
  300 MB).
- HTTP connection reuse no longer depends on the core count: a low-rate
  run on a many-core machine dialled for most journeys.
- `connectionMode: perUser` users close their connections when they ramp
  down or finish.
- With `localAddrs`, Linux picks the source port per destination
  (`IP_BIND_ADDRESS_NO_PORT`), so one source IP is not limited to about
  28,000 connections across all targets.
- An elastic-pool executor retiring as an arrival was queued could leave
  the arrival waiting for a busy executor.
- DNS names resolve once for all concurrent requests and refresh in the
  background.
- `typhon provision` asked 8 CPUs for 200 closed-loop users; it now asks
  for what they use.
- The Go memory limit follows a cgroup v2 limit set on a parent group.
- A failing teardown hook no longer passes silently. Every teardown hook
  runs even after one fails (`typhon local` used to stop at the first), the
  failure is printed, and a run that would otherwise exit 0 exits 3.
- `arrivals.truncated` is recorded per worker shard, so a fleet's merged
  evidence no longer counts the arrivals an `--max-arrivals` cap cuts once
  per worker. The text summary now shows it.
- A closed-loop user no longer starts one more iteration after the
  schedule's end when the end's timer fires late.
- A fleet worker loaded its data and started its adapters after the
  shared start, and its timeline then began late while the hard end
  stayed fixed: the arrivals it had no time for were never sent or
  counted (2,302 of 2,400 with "0 missed"). Workers now set up during the
  start lead (a single worker gets 500 ms), and a worker that still starts
  a little late sends the arrivals already due with their lag measured.
  Fleet workers no longer stop their own share on `abortOnFail`; the
  fleet's verdict judges those thresholds, as it did for strict runs.
- The column names of a CSV data source are read from regular files only,
  with the header read bounded at 1 MiB, so a device path or a file with
  no newline cannot stall compilation.
- A step that never ran (every journey failed before it) was left out of
  the summary's `LATENCY` table and the HTML report's step count; it is
  listed with "no requests".
- A journey cut off at the end after a tolerated (`onError: continue`)
  failure counted as failed, which could fail a passing run.
