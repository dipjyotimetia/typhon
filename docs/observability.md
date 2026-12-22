# Observability

What a Typhon run exposes while it runs and leaves behind when it ends:
the Prometheus endpoint, Prometheus remote-write, OTLP metrics and traces,
`summary.json`, JUnit, the per-request output and run history.

The evidence bundle (`counters.pb`, `histograms/`, `intervals/NNN.pb`) stays
the source of truth for the verdict and for over-time charts. Everything here
is derived from the same measurements.

## Prometheus metrics

`typhon run --metrics-listen 127.0.0.1:9464` (and `typhon worker
--metrics-listen :9464`) serves `GET /metrics` in the Prometheus text format
(version 0.0.4). A scrape whose `Accept` header prefers
`application/openmetrics-text` gets OpenMetrics 1.0.0 instead (see
[Exemplars](#exemplars)). It is unauthenticated, like most exporters; bind it
to loopback or a private interface.

Every series carries `run` (the run id) and `worker` (the worker id in a
distributed run, `local` for a standalone run).

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `typhon_requests_total` | counter | `scenario`, `step`, `status`, `error_class` | Operations sent. `status` is the protocol status (`200`, `503`, a gRPC code) or `ok`/`error` when the protocol has none. `error_class` is empty for a successful op, otherwise the adapter's class (`http_status`, `timeout`, `transport`, `cut_off`, `generator_fault`, ...). Each op step's error series exist from the start at 0: `status="error"` for every engine error class, and for an HTTP step `status` 401, 403, 404, 429, 500, 502, 503 and 504 with `error_class="http_status"`, so `rate()` and alerts see the first errors. Classes and codes a sidecar reports are bounded per run (64 classes, 32 codes outside HTTP and gRPC); the rest count as `other`. |
| `typhon_request_duration_seconds` | histogram | `scenario`, `step` | Intended-to-completed latency (coordinated-omission corrected: measured from when the request was due, not when it was sent). Buckets: 48 bounds from 250µs to 300s, at most about 1.33x apart up to 5s (0.25, 0.5, 0.75, 1, 1.5, 2, 2.5, 3, 4, 5, 6, 7.5, 10, 12.5, 15, 20, 25, 30, 40, 50, 60, 75, 100, 125, 150, 200, 250, 300, 400, 500, 600 and 750ms, 1, 1.25, 1.5, 2, 2.5, 3, 4, 5, 7.5, 10, 15, 20, 30, 60, 120 and 300s), +Inf. Ops that never completed (a transport error before a response) are counted in `requests_total` but have no duration. A `cut_off` request (unanswered through the whole graceful stop) is observed at the time until the cut, a lower bound. |
| `typhon_request_phase_seconds` | histogram | `scenario`, `step`, `phase` | Time each operation spent in each phase the adapter reported: `blocked`, `dns`, `connect`, `tls`, `sending`, `waiting`, `receiving` (see [contracts/TIMING.md](../contracts/TIMING.md#phases-per-operation-breakdown)), or a protocol-specific name (`retry_after`, WebSocket `rtt`, and the HTTP adapter's `paced`, the part of `blocked` spent waiting for its own bound on TLS dials; do not add these three to the others). Its buckets start at 10µs (then the request-duration buckets), so sub-millisecond phases get real quantiles. Connection phases (`dns`, `connect`, `tls`) are 0 for a reused connection and are counted, so their mean is over all requests. At most 16 phase names per process. |
| `typhon_journeys_total` | counter | `scenario`, `outcome` | Journeys by outcome: `completed`, `failed`, `interrupted` (cut off by the hard end), `missed` (due inside the window but never started), `paused` (skipped while the run was paused). All five are exported from the start, at 0. `interrupted` counts every journey the end cut; the `interrupted_journey_rate` gate counts only those cut with a request in flight or unanswered. |
| `typhon_vus` | gauge | `scenario` | Journeys executing now (open and closed loop). |
| `typhon_users` | gauge | `scenario` | Closed-loop virtual users active now: started and within the scenario's user target, think time included. The summary's and report's "VUs". 0 for open-loop scenarios. |
| `typhon_in_flight` | gauge | | Operations sent and awaiting a response. |
| `typhon_data_sent_bytes_total` | counter | `scenario` | Request bytes: request line, headers and body. Each active scenario is exported from the start, at 0. |
| `typhon_data_received_bytes_total` | counter | `scenario` | Response bytes: status line, headers and body. |
| `typhon_dropped_arrivals_total` | counter | `scenario` | Arrivals due inside the window that were never started (queue full, `inFlight` ceiling, run cancelled). |
| `typhon_scheduler_lag_seconds` | histogram | | How late the scheduler dispatched each open-loop arrival. Buckets: 50us, 100us, 250us, 500us, 1ms, 1.5ms, 2ms, 3ms, 5ms, 10ms and up to 10s; 2ms is a bound so that the default validity gate (p99 at most 2ms) reads exactly. |
| `typhon_journey_duration_seconds` | histogram | `scenario` | Journey (k6: iteration) duration from its intended start to its end, for completed and failed journeys. Buckets: 5ms, 10ms, 25ms, 50ms, 100ms, 250ms, 500ms, 1s, 2.5s, 5s, 10s, 30s, 60s, 120s, 300s, 600s, +Inf. |
| `typhon_checks_total` | counter | `scenario`, `check`, `result` | Soft check outcomes; `result` is `pass` or `fail`. The plan's checks are exported from the start, at 0. At most 256 check names per process; further names are counted as `check="_other"`. |
| `typhon_run_info` | gauge | `plan`, `version` | Always 1. The plan name and the typhon version. |
| `typhon_run_start_timestamp_seconds` | gauge | | When the run started (a distributed worker: the run's scheduled start), in Unix seconds. |

`step` is the step's name. The compiler binds a metric to every op step, so
an unnamed step gets a generated name, `L<line>_<kind>` (such as `L31_post`),
as in the reports. Only a plan built without the compiler can have a step
with no metric; it is labelled `step_<index>` (its index in the compiled
plan). `scenario` is the scenario's name (`scenario_<index>` in such a
plan).

Byte counts and phases are application-level and come from the adapter
(TLS and HTTP/2 framing are not included). What each built-in adapter counts
and which phases it reports is in
[observability-adapters.md](observability-adapters.md). An out-of-process
adapter reports them on its outcome (`phases_nano`, `bytes_sent`,
`bytes_received`; see `pkg/adaptersdk/`).

The `phase` label is bounded like `step`: its values are the 7 canonical
phase names plus at most 9 protocol-specific names per process; further
names are dropped.

`typhon_journeys_total` has a `worker` label as well, beyond the minimal
label set, so series from different workers never collide under
remote-write.

Example queries:

```promql
# Request rate by step
sum by (scenario, step) (rate(typhon_requests_total[1m]))
# Error ratio
sum(rate(typhon_requests_total{error_class!=""}[1m])) / sum(rate(typhon_requests_total[1m]))
# p95 latency per step, across workers
histogram_quantile(0.95, sum by (le, scenario, step) (rate(typhon_request_duration_seconds_bucket[1m])))
# Mean time to first byte per step
sum by (scenario, step) (rate(typhon_request_phase_seconds_sum{phase="waiting"}[1m]))
  / sum by (scenario, step) (rate(typhon_request_phase_seconds_count{phase="waiting"}[1m]))
# Received throughput by scenario
sum by (scenario) (rate(typhon_data_received_bytes_total[1m]))
```

Classic-bucket percentiles are estimates within one bucket:
`histogram_quantile` interpolates linearly between a bucket's bounds. With
these bounds the estimate is within 2.5% of the exact percentile on average
for lognormal latencies from 1ms to 2s (21% at worst, for a very narrow
spread that falls inside one bucket); the earlier 1-2.5-5-7.5-10 ladder was
off by 19% on average and up to 106%. `internal/engine/export`'s
`TestDurationBucketsQuantileError` holds the line. The cost is series: each
step has 49 bucket series per worker instead of 20. The exact values are in
the evidence bundle and `summary.json`.

Scrape each run once. Prometheus keeps a target scraped under two addresses
(a container's name and the host port it publishes, say) as two series
sets, and every `sum` on the dashboard doubles.

The histograms are classic (`_bucket`, `_sum`, `_count`). Prometheus 3 can
also store them as native histograms with custom buckets
(`convert_classic_histograms_to_nhcb: true` in the scrape config); set
`always_scrape_classic_histograms: true` as well if you use the shipped
dashboard and rules, which read the `_bucket` series.

`deploy/grafana` has a Grafana dashboard built on these metrics, its
provisioning files and a Docker Compose demo stack; see
[deploy/grafana/README.md](../deploy/grafana/README.md).
The tests in `deploy/` gather a fed `internal/engine/export` registry and check every
dashboard and rule expression against it: each `typhon_*` series and
label must be one the registry emits, `rate()` and `increase()` read only
counters (or a histogram's `_bucket`, `_sum` and `_count`),
`histogram_quantile` reads only `_bucket` series aggregated by `le`, and every
dashboard variable is defined and used.

### Exemplars

With tracing on (`--otel-endpoint` with traces, see below), each
`typhon_request_duration_seconds` bucket keeps the trace of its latest
request as an exemplar, so a Grafana latency panel links a slow bucket to a
trace:

```
typhon_request_duration_seconds_bucket{run="r",scenario="browse",step="get",worker="local",le="0.25"} 41 # {trace_id="4bf92f3577b34da6a3ce929d0e0e4736"} 0.212 1765000000.123
```

The trace is the journey's, which the request span shares. Exemplars exist
only in the OpenMetrics format (content type
`application/openmetrics-text; version=1.0.0`, ending in `# EOF`), served
when the scrape asks for it; the classic text format, the default, is
unchanged and carries none. Prometheus negotiates OpenMetrics by default
(`scrape_protocols`) but only stores exemplars with
`--enable-feature=exemplar-storage`. Remote-write does not send exemplars.

### Endpoint lifetime

The endpoint comes up before the first arrival. `--metrics-linger DURATION`
keeps it serving after the run ends, so the last scrape sees final values.
The process waits for the linger (Ctrl-C ends the wait). The default is `0`
for `run` and `15s` for `worker`. A worker uploads its evidence first and then
lingers.

### Breaking change

Earlier versions exported every engine counter as `typhon_<name>_total`
(with doubled suffixes such as `..._total_total`) and latency as the
`typhon_latency_seconds` summary. Those series are gone; use the metrics
above. The full counter table is still in the evidence bundle and
`summary.json`.

### Single-run controller (`controller`, `local`)

The controller's own address serves `GET /metrics` with gauges for the
run. It needs no token. `controller serve` adds a `run` label to each (see
below).

| Metric | Labels | Meaning |
|---|---|---|
| `typhon_controller_phase` | `phase` | 1 for the run's current phase (`created`, `validated`, `running`, `paused`, `finalizing`, `completed`, `aborted`, `failed`), 0 for the others |
| `typhon_controller_slots` | | Expected worker slots |
| `typhon_controller_slots_prepared` | | Strict worker slots that acknowledged engine setup |
| `typhon_controller_slots_uploaded` | | Slots whose holder uploaded evidence |
| `typhon_controller_workers_active` | | Workers holding a live lease |
| `typhon_controller_failovers` | | Slots handed to a replacement worker |
| `typhon_controller_clock_offset_max_seconds` | | Largest controller-to-worker clock offset any worker measured |
| `typhon_controller_clock_rtt_max_seconds` | | Largest heartbeat round trip behind a worker's clock measurement |
| `typhon_controller_verdict_ready` | | 1 once the fleet verdict exists |
| `typhon_controller_exit_code` | | The fleet verdict's exit code, once it exists |

The live fleet latency gauges (`typhon_controller_fleet_latency_seconds`
and the others) are listed in
[reporting.md](reporting.md#controller-dashboard).

### Multi-run controller (`controller serve`)

`controller serve`'s `/metrics` (admin token or `--metrics-token`) has its
own families besides each listed run's `typhon_controller_*` gauges with a
`run` label:

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `typhon_serve_runs_in_progress` | gauge | | Runs admitted and not yet finished |
| `typhon_serve_runs_max` | gauge | | `--max-runs` |
| `typhon_serve_runs` | gauge | `phase` | Listed runs by phase, `queued` included |
| `typhon_serve_runs_queued` | gauge | | Runs waiting in the queue |
| `typhon_serve_queue_max` | gauge | | `--max-queued` (0: no queue) |
| `typhon_serve_queue_oldest_wait_seconds` | gauge | | How long the longest-waiting queued run has waited |
| `typhon_serve_runs_queued_total` | counter | | Runs queued at submission |
| `typhon_serve_queue_expired_total` | counter | | Queued runs that reached their queue timeout |
| `typhon_serve_queue_cancelled_total` | counter | | Queued runs cancelled (CancelRun or shutdown) |
| `typhon_serve_memory_budget_bytes`, `typhon_serve_memory_reserved_bytes` | gauge | | Memory budget and what the runs in progress reserve |
| `typhon_serve_evidence_budget_bytes`, `typhon_serve_evidence_reserved_bytes` | gauge | | Evidence budget (0: none) and reservations |
| `typhon_serve_runs_admitted_total` | counter | | Runs admitted |
| `typhon_serve_runs_refused_total` | counter | `reason` | Refused submissions: `runs`, `memory`, `evidence`, `workers`, `duplicate`, `plan`, `invalid`, `open`, `queue_full`, `team_queue_full`, `team_quota`, `never_fits` |
| `typhon_serve_team_runs_in_progress`, `typhon_serve_team_runs_queued` | gauge | `team` | A team's runs in progress and queued |
| `typhon_serve_team_workers_reserved`, `typhon_serve_team_memory_reserved_bytes`, `typhon_serve_team_evidence_reserved_bytes` | gauge | `team` | What a team's runs in progress hold |
| `typhon_serve_team_quota_max_runs`, `_max_workers`, `_memory_bytes`, `_evidence_bytes`, `_max_queued` | gauge | `team` | A team's quota (`--quota-file`); no sample when the limit is unlimited |
| `typhon_serve_team_quota_weight` | gauge | `team` | A team's fair-share weight |

Team families cover the teams the quota file lists and the teams of
listed runs, so their cardinality is bounded by the file plus `--max-runs`,
`--max-queued` and `--retain-finished`. Runs submitted without `--team`
are reported with `team=""`. A queue that stays full, or an oldest wait
near `--queue-timeout`, says the controller needs more capacity:

```promql
# Runs waiting for more than ten minutes
typhon_serve_queue_oldest_wait_seconds > 600
# Queued runs timing out
increase(typhon_serve_queue_expired_total[1h]) > 0
```

## Prometheus remote-write

```
typhon run scenario.yaml \
  --prom-remote-write https://prometheus.example/api/v1/write \
  --prom-remote-write-header "Authorization=Bearer $TOKEN" \
  --prom-remote-write-header "X-Scope-OrgID=load-tests"
```

Remote-write 1.0 (snappy-compressed protobuf `WriteRequest`,
`X-Prometheus-Remote-Write-Version: 0.1.0`). It pushes the series above every
`--prom-remote-write-interval` (default 5s) and makes one last push with the
final values when the run ends. Histograms are sent as `_bucket{le=...}`,
`_sum` and `_count` series. A failed push is reported once on stderr, and the
count of failed pushes is printed at the end. A failed push never fails the
run. `worker` accepts the same flags.

## OpenTelemetry (OTLP)

`--otel-endpoint host:port` (with `--otel-insecure` for plain HTTP) sends
OTLP/HTTP metrics and traces. `--otel-metrics=false` sends only the traces,
for a trace backend that takes no OTLP metrics (Jaeger, Tempo) while
Prometheus scrapes `/metrics`. `run`, `worker` and `local` take the same
flags; `local` hands them to every worker process, so a fleet run on one
machine has traces, and with `--metrics-listen-base` exemplars, too.

Metrics are pushed every `--otel-interval` (default 5s) while the run is in
progress:

| Instrument | Kind | Attributes |
| --- | --- | --- |
| `typhon.requests` | counter | `scenario`, `step`, `status`, `error_class` |
| `typhon.request.duration` | histogram, unit `s`, the bucket bounds of the Prometheus histogram | `scenario`, `step` |
| `typhon.request.phase` | histogram, unit `s`, the same bounds | `scenario`, `step`, `phase` |
| `typhon.journeys` | counter | `scenario`, `outcome` |
| `typhon.latency` | histogram, unit `ns`, same bounds in nanoseconds | `series` (plan metric series) |
| `typhon.ops` | counter | `name` (engine counter, pushed as deltas each interval) |

Traces are on by default when an endpoint is set (`--otel-traces=false` turns
them off). Each journey is a span named `journey` with
`typhon.scenario`, `typhon.scenario.index`, `typhon.journey.index`,
`typhon.run` and `typhon.worker`. Each adapter request is a child
client span, named after the method and URL path template, with
`typhon.step`, `typhon.kind`, `http.request.method`, `url.template`
(variables shown as `{var}`) and `typhon.status`, plus
`typhon.error_class` and an error status when the request failed, and
`typhon.phase.<phase>_ms` (float milliseconds, for example
`typhon.phase.waiting_ms`) for each phase the adapter reported. HTTP
requests carry the W3C `traceparent` (and `tracestate`) of their request span,
so the target's traces join the load test's. A `traceparent` header the
scenario sets itself is kept. With tracing off, no spans are created and no
`traceparent` is sent.

## Phase timings and bytes in the evidence

The bundle holds each phase as nanosecond histograms, `phase_nano:<phase>`
over the whole run and `phase_nano:<phase>:<scenario>.<step>` per step, and
the byte counters `bytes.sent` / `bytes.received` plus
`bytes.<scenario>.sent` / `bytes.<scenario>.received`, and, for gRPC
streams and WebSocket ops, the message counters `messages.sent` /
`messages.received` plus `messages.<scenario>.<step>.sent` /
`.received` / `.unconfirmed` (built-in adapters only; unconfirmed messages
were written to a stream or session that ended with no reply to them) and
`.unrecognised` (failed `ws_receive` ops without `failOn` that had dropped
messages; `.unrecognised_nano` sums their latency and the histogram
`unrecognised_nano:<scenario>.<step>` holds it). `<adapter>.connections_opened`,
`.tls_started`, `.tls_handshakes`, `.tls_resumed`, `.tls_failed` and `.dials_abandoned`
(`http`, `grpc`, `grpcstream`, `websocket`) count connections, whether or
not a request waited for them; `http.tls_cpu_nanos` is the CPU time the
HTTP adapter spent in TLS handshakes (Linux). `interrupted.between_requests`
counts the interrupted journeys that were cut in think time or in a pause
after an answered request, which the `interrupted_journey_rate` gate leaves
out ([ADR-038](adr/ADR-038.md)). `cut_off.<scenario>.<step>.counted` and
`.uncounted` are the requests of each step that the run's end cut off:
those counted as `cut_off` errors, and those in no request count. They all
merge across a
fleet like the other series and appear in `summary.json` (`metrics` and
`counters`). The rules (canonical names, zeros, the 16-name cap, the 1 µs HDR
floor) are in [contracts/TIMING.md](../contracts/TIMING.md#phases-per-operation-breakdown).

## summary.json

Every run writes `summary.json` (schema `summary/v1`) into its evidence
directory. It is derived from the bundle's files, so it is not listed in
`manifest.json`.

```json
{
  "schema_version": "summary/v1",
  "run": "run-1765000000",
  "verdict": "PASS",
  "exit_code": 0,
  "started_at": "2026-12-11T10:00:00.123Z",
  "duration_s": 62.004,
  "send_window_s": 60.002,
  "drain_s": 2.001,
  "metrics": {
    "browse.get.latency_nano": {
      "count": 1200, "errors": 3, "rate_per_s": 20,
      "min_ms": 1.2, "mean_ms": 8.4, "p50_ms": 7.1, "p90_ms": 12.9,
      "p95_ms": 15.3, "p99_ms": 31.0, "p999_ms": 48.2, "max_ms": 52.0
    }
  },
  "counters": {"ops.total": 1200, "...": 0},
  "status_codes": {"200": 1197, "503": 3},
  "error_classes": {"http_status": 3},
  "thresholds": [{"threshold_id": 0, "metric_key": "browse.get.latency_nano", "statistic": "p99", "observed": 31000000, "limit": 250000000, "comparison": "lte", "passed": true}],
  "validity": [{"signal": "missed_arrival_rate", "observed": 0, "limit": 0.001, "comparison": "lte", "passed": true}]
}
```

`verdict` is `PASS`, `FAIL`, `INVALID` or `ERROR` (exit codes 0 to 3).
`metrics` has one entry per latency series in the bundle, including windowed
threshold series and the generator's `scheduler_lag_nano`,
`queue_wait_nano` and `wake_delay_nano` (see the guide's
[Verdicts and exit codes](guide.md#verdicts-and-exit-codes)). `count` is the metric's op count,
`errors` its failed ops, and `rate_per_s` is count divided by the send
window (`send_window_s`: start to the hard end, or to the natural finish).
`count` and `rate_per_s` include ops that failed on the generator
(`generator_fault`, which never reached the target), as do the per-step
requests and rates of the text summary's LATENCY table and the report's
step table: the generator has no per-step count of them. The run's
request rate (the summary's TRAFFIC mean, the report's Throughput,
`history compare`) counts requests sent only; from `summary.json` it is
`(counters["ops.total"] - counters["ops.failed.generator_fault"]) /
send_window_s`.
`duration_s` is the whole collection window, the graceful drain
(`drain_s`) included; summaries of older bundles without a send window
use it for rates. Every field is always present: `passed: false` and
`threshold_id: 0` are written, not omitted. The JSON verdict that `run` and
`report` print on stdout does the same.

For tooling, `internal/engine/summary` provides `FromEvidenceDir(dir)` and
`Write(dir, s)`. `FromEvidenceDir` reads a single-run bundle or a merged
fleet directory (`counters.json`, `histograms/` or `latency.json`, and the
verdict records from `validity.json`/`objectives.json` or an existing
`summary.json`). A directory with no verdict records is reported as `INVALID`.

### Phases and data per scenario in summary.json

Both are additive within `summary/v1`: readers of older files see them
absent, and no existing field changed. `phases` is present when the run
recorded request phases; times are milliseconds, and values under the 1 µs
histogram resolution are 0.

```json
"phases": {
  "names": ["blocked", "dns", "connect", "tls", "sending", "waiting", "receiving"],
  "run": {
    "waiting": {"count": 20, "avg_ms": 2.559, "min_ms": 2.435, "med_ms": 2.574,
                "p90_ms": 2.615, "p95_ms": 2.628, "p99_ms": 2.66, "max_ms": 2.66},
    "connect": {"count": 1, "requests": 20, "per_request_ms": 0.04, "avg_ms": 0.8, "min_ms": 0.8, "...": "..."}
  },
  "steps": [
    {"scenario": "browse", "step": "get", "phases": {"waiting": {"count": 20, "avg_ms": 2.559, "...": "..."}}}
  ]
},
"data": {
  "bytes_sent": 3000, "bytes_received": 120000, "sent_per_s": 300, "received_per_s": 12000,
  "scenarios": {
    "shop":   {"bytes_sent": 2000, "bytes_received": 100000, "sent_per_s": 200, "received_per_s": 10000},
    "browse": {"bytes_sent": 1000, "bytes_received": 20000, "sent_per_s": 100, "received_per_s": 2000}
  }
}
```

`names` lists the phases in display order (canonical, then protocol
extras by name). Each phase's statistics are over the requests it
happened in: a reused connection has no `dns`, `connect` or `tls`
sample, so for those phases `count` can be less than `requests` (the
step's or run's requests) and `avg_ms` is the mean new-connection time.
`per_request_ms` is the phase's part of the mean request time, `avg_ms`
times `count` over `requests`. `paced` (HTTP over TLS), like `retry_after`
and `rtt`, has no `per_request_ms`: it is part of `blocked`, not time of
its own, and its `count` is the requests that waited. Bundles from earlier versions recorded a
skipped phase at the 1 µs floor, so it read as about 0.001 ms over every
request.
For example, `jq '.phases.run.waiting.p95_ms' summary.json` is the run's
time-to-first-byte p95, and `jq '.phases.steps[] | select(.step == "pay")
| .phases.connect.avg_ms' summary.json` one step's mean connect time. The
phase histograms also appear in `metrics` under their evidence keys
(`phase_nano:waiting`, …), like every other histogram.

### SLOs in summary.json

A plan with `slos:` (see the guide's [SLOs, error budgets and burn
rate](guide.md#slos-error-budgets-and-burn-rate)) adds `slos` to
`summary.json`, one entry per SLO:

| Field | Meaning |
| --- | --- |
| `name`, `sli`, `scope`, `series`, `description` | The SLO: `availability` or `latency`, what it covers ("checkout / pay", "checkout journeys") and the evidence series it reads |
| `threshold_ms` | Latency SLIs only |
| `objective`, `enforced` | The target fraction, and whether it gates the run (an SLA) |
| `no_data` | No valid events: an enforced SLO fails, a report-only one is not judged |
| `good`, `valid`, `bad`, `attained` | Event counts and the SLI (good / valid) |
| `met` | `attained >= objective` |
| `error_budget` | Bad events allowed: (1 - objective) x valid |
| `budget_consumed`, `budget_remaining` | 1 = the whole budget; remaining is negative when overspent |
| `burn_rate` | Over the whole run; 1 spends exactly the budget |
| `budget_exhausted_at_s` | Seconds from the start when the budget ran out, if it did |
| `alerts` | `fast` and `slow`, each with `name`, `factor`, `long_window_s`, `short_window_s`, `peak_burn_rate`, `fired` and `fired_at_s` |
| `burn` | The burn rate per interval: `offset_s`, `burn_rate`, `valid` |

It is computed from the objective records and the evidence, so a merged
fleet directory gets it too. In the plan, an SLO is a threshold whose
statistic names it (`slo:availability:<name>`, `slo:latency:<ns>:<name>`,
or `slo-report:` for `enforce: false`) with the objective as its limit. So
SLOs also appear in `summary.json` `thresholds` and as JUnit testcases
under that statistic; the end-of-run summary and the HTML report show them
in their own section rather than among the thresholds. A latency SLO's
good events are the counter `<series>.slo_good.<threshold ns>` (operations
that succeeded within the threshold).

## JUnit

`typhon run scenario.yaml --junit results.xml` writes one test suite:

- one testcase per threshold (`classname="typhon.thresholds"`, named
  `<metric> <statistic> <comparison> <limit>`), failed when the threshold failed;
- one testcase per validity signal (`classname="typhon.validity"`), failed
  when the signal made the run invalid;
- a `verdict` testcase (`classname="typhon.run"`) that fails unless the
  run passed, so failed journeys and tool errors also fail the CI step.

## Per-request output

`--out-requests requests.csv` (or `.jsonl`) writes one row per request:

| Column | Meaning |
| --- | --- |
| `ts` | Completion time, RFC 3339 UTC |
| `scenario`, `step` | As in the metric labels |
| `vu` | The journey's index, unique per scenario across shards (the arrival index for open-loop scenarios); all requests of one journey share it |
| `status`, `error_class` | As in the metric labels |
| `latency_ms` | Intended-to-completed latency; empty (CSV) or `null` (JSONL) for a request with no completion |
| `bytes_sent`, `bytes_recv` | As in the byte counters |
| `worker` | Worker id, or `local` |
| `blocked_ms`, `dns_ms`, `connect_ms`, `tls_ms`, `sending_ms`, `waiting_ms`, `receiving_ms` | The request's canonical phases in milliseconds (3 decimals); empty (CSV) or omitted (JSONL) for a phase the adapter did not report. Protocol-specific phases are not written. |

`--sample-rate 0.1` keeps a random 10% of requests. Rows are written by a
background writer behind a 65,536-row buffer and the request path never
waits for it. If the writer falls behind, rows are dropped and counted: the
run prints a warning and the bundle's `requests_out.dropped` counter holds
the number.

## Worker heartbeats

In a distributed run each worker's heartbeat reports `in_flight_op_count` (the
`typhon_in_flight` gauge) and `cpu_utilization`. `cpu_utilization` is the
process CPU time since the previous heartbeat, from getrusage, divided by
wall time and core count (0 to 1). It is 0 on platforms without getrusage
(Windows).

## History

`run --history DIR` appends the run to `DIR/history.jsonl`: run id, start
time, plan name, verdict and exit code, counters, and for each latency metric
its p50, p95 and p99, count, errors and rate. The record's `P99Nanos` is the
worst p99 across metrics. `typhon history list DIR` prints each run with
its metrics in readable units:

```
2026-12-11 10:00:00Z  PASS     run-1765000000  checkout  requests=1200 errors=3
    browse.get.latency_nano          p50=7.1ms p95=15.3ms p99=31.0ms  20.0/s  n=1200 errors=3
```

A directory that does not exist is an error (exit 3). An existing directory
with no history prints `empty`.

## Logs

`run`, `debug`, `local`, `controller` and `worker` take `--log-format text|json`
and `--log-level`. In JSON mode every stderr line is a structured record, and
the controller and workers add lifecycle events, with `run_id` and
`worker_id` fields. See [logging.md](logging.md).
