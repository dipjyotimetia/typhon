# Reporting

How to read a Typhon run while it runs and after it ends. Metric names,
remote-write and OTLP details are in [observability.md](observability.md).
For every report read from one real run, with its numbers, see the
[demo run walkthrough](demo-walkthrough.md). The pictures on this page come
from its runs.

## Live console

`run` and `local` print one line while the load runs:

```
[ 0:15 / 0:40 ] 177.8 req/s | errors 55 (3.0%) | p95 78.7 ms | in-flight 5 | VUs 20 | missed 0
```

Rate, errors and p95 cover the last interval. On a terminal the line refreshes
in place; otherwise it prints every 5 seconds. `--quiet` turns it off.

## End-of-run summary

`run` and `local` print a grouped summary when the run ends (`report <dir>
--text` prints it again from evidence, on stderr):

```
  Typhon · shopdemo · run-1796… · 40s · 1 process

  ✗ FAIL  Every objective passed, but journeys failed. (exit 1)
      ✗ 415 journeys failed (4.84% of 8,572); most often op_failed at pay (300).

  THRESHOLDS
    ✓  browse / home  p95  36.5 ms  ≤ 50 ms
    ✓  browse / home  p99  63.7 ms  ≤ 200 ms

  SLOs  2 of 2 met · budget left · burn rate
    ✓  read-fast         SLA  100%  ≥ 99%    100% left  0.00x

  VALIDITY  8 of 8 passed
  TRAFFIC      requests, errors by class, connections (opened, TLS handshakes,
               dials abandoned), status codes, data (and per scenario when
               there are several), concurrency, APDEX
  LATENCY      per step: requests, rate, errors, p50 … p99.9, max
  REQUEST PHASES  per phase: avg, min, med, max, p90, p95 (k6 order), p99,
                  and how many requests the phase happened in
  JOURNEYS     per scenario: started, completed, failed, cut off, duration p50/p95/p99
  JOURNEY FAILURES, CHECKS, GENERATOR (arrivals, scheduler lag, queue wait, wake delay), WORKERS
```

The header's duration is the send window, from the start to the hard end
(or the natural finish); a graceful drain after it shows as `+ 2s drain`
and is in no rate. Under a step with errors, `LATENCY` adds a
`└ succeeded only` row with the successful requests' count and
percentiles (`└ succeeded only: none` when every request failed). A step
of the plan that never ran (every journey ended before it) is listed as
`<scenario> / <step> · no requests`, in the HTML report too, rather than
left out. When
requests were in flight at the end but not counted (see the guide's
[Concurrency](guide.md#concurrency)), `TRAFFIC` has a line
`cut off .. N  in flight at the end, not counted as requests`.

When the adapters report request phases, `REQUEST PHASES` has one line per
phase, in k6's order of figures with p99 added. Each figure is over the
requests that the phase happened in, and a phase that did not happen in
every request ends with how many it did. From the
[demo walkthrough](demo-walkthrough.md)'s run, where nothing used TLS, so
there is no `tls` line:

```
  REQUEST PHASES  over the requests each phase happened in; values under 1 µs show as 0
    blocked ..... avg 0.02 ms   min <0.01 ms   med <0.01 ms   max 10.2 ms   p90 0.03 ms   p95 0.04 ms   p99 0.08 ms   in 376,295 of 394,295
    dns ......... avg 0.88 ms   min 0.16 ms    med 0.84 ms    max 6.16 ms   p90 1.21 ms   p95 1.35 ms   p99 1.77 ms   in 9,004 of 394,295
    connect ..... avg 1.03 ms   min 0.1 ms     med 1 ms       max 6.4 ms    p90 1.37 ms   p95 1.53 ms   p99 2.15 ms   in 9,122 of 394,295
    sending ..... avg 0.03 ms   min <0.01 ms   med 0.03 ms    max 2.77 ms   p90 0.05 ms   p95 0.06 ms   p99 0.1 ms    in 358,295 of 394,295
    waiting ..... avg 12.9 ms   min 0.37 ms    med 6.45 ms    max 558 ms    p90 28.7 ms   p95 47.3 ms   p99 105 ms
    receiving ... avg 0.86 ms   min 0 ms       med 0.06 ms    max 17.9 ms   p90 3.61 ms   p95 7.94 ms   p99 10.3 ms   in 358,295 of 394,295
    rtt ......... avg 6.66 ms   min 3.16 ms    med 6.64 ms    max 11.8 ms   p90 9.09 ms   p95 9.44 ms   p99 9.91 ms   in 18,000 of 394,295
```

followed by the same hints as the HTML report when new connections or
waiting for a connection take a large share of request time.

The verdict line is followed by its reasons, most severe first: each failed
validity signal and objective with the observed value and the limit, failed
journeys with the step that failed most, journeys cut off at the hard end
(how many with a request in flight or unanswered, and how many between
requests), worker failovers, a wake delay over 2 ms, and TLS dial pacing
that is 5% or more of a step's latency (`paced_dials`). The last four are
warnings. When a timing gate failed and new TLS connections took at least
half of the generator's CPU, that gate's reason says so and names what to
change. The same list is in the HTML report and in `summary.json` as
`reasons`.

## HTML report

```bash
typhon run scenario.yaml --html report.html
typhon local scenario.yaml --processes 4 --html report.html
typhon report evidence --html report.html         # rebuild from a run's --out
typhon report evidence/<plan>-<time>-<id>/merged --html report.html   # a fleet's merged evidence
```

The report is one self-contained file. Its Content-Security-Policy
(`default-src 'none'`) stops it loading anything from the network; every
chart is inline SVG drawn when the report is written, so it renders and
prints without script. A small inline script adds a crosshair that moves in
step across every time chart, tooltips with every series' value, sortable
tables, a step filter and a light/dark switch (the page follows the system
theme until you pick one).

![Verdict with reasons, key figures with sparklines, objectives and validity](images/report-overview.png)

It holds:

- **Verdict**: PASS, FAIL, INVALID or ERROR, a one-line headline, and the
  ordered reasons; plan, scenarios, start and end, duration (the send
  window), the drain after the hard end, workers, Typhon version and exit
  code. A fleet worker's own validity record reads "Worker <id>: <signal>".
- **Key figures** with sparklines: requests, throughput (mean and peak,
  over the send window), error rate, p50/p95/p99, journeys, data received
  and sent, peak in-flight journeys and VUs (high-water marks within each
  interval, so a burst between two readings still counts), checks pass
  rate, APDEX.
- **Objectives and validity** with observed value, limit and pass or fail.
- **Service level objectives** (when the plan has `slos:`): for each SLO,
  met or missed (or "no data" for a report-only SLO without events), SLA or
  SLO, the attained SLI against its objective, an error-budget bar with
  what is left and when it ran out, the burn rate, a burn-rate sparkline
  over the run and the burn alerts that fired.
- **Over time**, on one shared time axis: throughput and errors/s; latency
  p50/p90/p95/p99 with a p50–p99 band and max; errors/s by class and error
  responses by status code (stacked); journeys/s by outcome; bytes/s; a
  *load vs response* panel (concurrency, throughput and p95 on aligned rows);
  per-step p95/p99 small multiples on one scale with each step's latency
  objectives drawn as dashed lines.
- **Latency distribution**: the HdrHistogram percentile spectrum (log axis
  from 0% to 99.999%) and a log-scale histogram, for all requests or any
  one step.
- **Request timing breakdown** (when the adapters report phases; see
  below).
- **Connections**: per adapter (`http`, `grpc`, `grpcstream`,
  `websocket`), connections opened, TLS handshakes completed, resumed,
  failed and unfinished (neither completed nor failed when the run ended),
  the CPU time the handshakes took (HTTP on Linux) and dials abandoned.
  They count every connection, whether or not a request waited for it.
- **Scenarios**: journeys, failure rate, journey duration p50/p90/p95/p99/max,
  and bytes received and sent per scenario when the adapters report them.
  **Steps**: every step's count, rate, errors, min/mean/p50/p90/p95/p99/
  p99.9/max, `p95 ok` and `p99 ok` (successful requests only; "none" when
  every request failed), APDEX and a p95 trend.
- **Errors**: by class, by status code, by step; journey failures by reason
  and step; checks.
- **Correctness**: whether the results can be trusted, how latency is
  measured (from each request's intended send time, so there is no
  coordinated omission), scheduled vs dispatched vs missed vs dropped
  arrivals, scheduler lag against its gate, queue wait against its gate,
  the generator's wake delay (the measurement floor of the latency tail,
  against its gate), missed-arrival
  causes, and their charts over time.
- **Workers** (distributed runs): load balance bar, per-worker requests,
  share, errors, p99, clock offset and RTT, state, and throughput by worker
  over time (for fleets of up to 32 workers; `merged/worker_intervals.json`
  has every worker's counts per bucket).

![Throughput, latency percentiles, errors, journeys and data over time](images/report-over-time.png)

![Percentile spectrum and histogram](images/report-distribution.png)

![Scenario and step tables, errors by class, status and step](images/report-tables-errors.png)

![Correctness: arrivals, scheduler lag, queue wait and wake delay](images/report-correctness.png)

![Workers in a distributed run](images/report-workers.png)

### Request timing breakdown

![Request timing breakdown: mean time per phase by step, the run's phase table and a step's phases](images/report-timing.png)

Where each request's time went, phase by phase, from the engine's
`phase_nano:<phase>` (run-wide) and `phase_nano:<phase>:<scenario>.<step>`
(per step) histograms:

| Phase | Time spent |
| --- | --- |
| `blocked` | waiting for a connection or stream slot before the request could start (HTTP pool, gRPC connection ready) |
| `dns`, `connect`, `tls` | opening a new connection; 0 when the connection was reused |
| `sending` | writing the request (headers and body) |
| `waiting` | request written to first response byte (time to first byte) |
| `receiving` | first response byte to last byte read |
| `paced` | HTTP over TLS only: the part of `blocked` a request waited because the adapter paces its TLS dials. Typhon's own time, not the target's |

Protocol-specific phases (any other name an adapter reports) follow the
canonical ones, alphabetically. Each phase's statistics are over the
requests it happened in: a reused connection has no `dns`, `connect` or
`tls`, and the Requests column says how many had one. The chart, the step
totals and the hints use each phase's share of the mean request time, so
they still add up to about the mean latency. `retry_after`, `rtt` and
`paced` are marked "(not in mean)" and are not added. The histograms resolve 1 µs, so a value in that lowest bucket shows
as 0.

The section has:

- a stacked horizontal bar per step (and one for all requests) of the mean
  time in each phase, on one millisecond scale, with a legend; each phase
  keeps its colour in light and dark themes, and hovering a segment shows
  its mean, share and p95. The chart shows the first 12 steps; the tables
  list every step.
- a phase table for all requests (avg, med, p90, p95, p99, max and the
  number of requests the phase happened in), and one per step that expands from a one-line summary (the step's mean and its
  largest phase).
- hints: when new connections (dns + connect + tls) take 20% or more of the
  mean request time, connections are probably not being reused; when
  `blocked` takes 10% or more, requests are queueing for a connection or
  stream (pool saturation). Over TLS a cold start also shows some `blocked`
  time while the HTTP adapter paces its dials; the `paced` phase is that
  part. Run-wide first; failing that, the steps where it happens.

Evidence without phase histograms (older engines, adapters that report no
phases) has no timing section.

Sections whose data an older evidence bundle lacks say so instead of
failing. Time series hold at most 300 points (adjacent intervals are
merged), so long runs stay small.

`report` accepts a single-run evidence directory, a fleet `merged/`
directory, or the run directory above it. `--apdex-t` sets the APDEX
threshold (default 500ms; tolerating is 4x that), `--title` the page title,
`--text` prints the end-of-run summary.

Interval length scales with the run, about 120 points (1s to 10s apart).
Runs longer than four hours keep at most 1,440 intervals (a 24-hour run
gets one a minute), so a soak run's evidence stays bounded. While a run is
going, each interval is also written to `<out>.partial/intervals/NNN.pb` as
it is cut, so a process that dies before the end still leaves its time
series; the directory is removed once the evidence is written (an earlier
unfinished run's is kept as `<out>.partial.prev`).
Only the current interval is held in memory: the others are read back
from those files when the evidence is written, and `report` reads them
one at a time with sparse histograms, so a long run's report stays small.
Distributed runs merge every worker's intervals by time, after correcting
each worker's clock offset: a worker's counters are split across the merged
buckets its interval overlaps, so workers whose timers are not aligned do
not make a flat rate look jagged. A bucket's latency can differ from its
request count by up to one worker interval at the edges; run totals agree
exactly.

## Machine-readable output

| Output | Flag | Contents |
| --- | --- | --- |
| `summary.json` | always, in the evidence dir | `summary/v1`: verdict, exit code, `send_window_s` and `drain_s` (rates are over the send window), per-metric percentiles in ms, counters, status codes, error classes, thresholds, validity, and (added fields) `reasons` for the verdict, `scenarios` (journeys and journey duration percentiles), `checks`, `data` (bytes sent and received, and per scenario), `phases` (request timing phases, run-wide and per step) and `slos`. Single runs and fleet `merged/` dirs use the same schema. Fields: [observability.md](observability.md#summaryjson). |
| JUnit XML | `--junit FILE` | One testcase per threshold and validity signal, and a verdict testcase whose failure message gives the reasons |
| Per-request rows | `--out-requests FILE.csv\|.jsonl`, `--sample-rate` | ts, scenario, step, vu, status, error class, latency, bytes, worker, and one `<phase>_ms` column per canonical phase |
| History | `--history DIR`, `history list DIR` | Per-metric p50/p95/p99, rate and errors per run; `RateWindow: "send"` on records whose rates are over the send window (older ones include the drain, and `history list` says so) |
| Compare | `compare BASE CANDIDATE` | Per-metric latency regressions, error rate run-wide and per step (absolute and relative tolerance), throughput over each run's send window (both collection windows when one run predates send windows) |

### Missing samples and verdict recovery

A metric with operations but no latency observations retains its count,
error count and rate. When `no_samples` is true in `summary.json`, ignore
the numeric latency fields. History displays “no latency samples”.
Scheduler lag, queue wait and wake delay are generator diagnostics and do
not contribute to the worst step p99 or target latency regressions. The all-
request latency distribution uses only intended-to-completion measurements.
Service time and time to first byte retain their own distributions.

When regenerating a verdict, Typhon reads validity and objective records
independently. A missing set can be recovered from the corresponding
`summary/v1` or `evidence/v0` summary. Failed validity gates take precedence
over failed objectives, and failed journeys prevent a passing verdict.

The `phases`, `data` and `slos` blocks of `summary.json` are described
field by field in [observability.md](observability.md#phases-and-data-per-scenario-in-summaryjson).

## Controller dashboard

`controller` and `local` serve a dashboard and `/api/status` (viewer token
required; `local` prints one). The status API includes a `fleet` block with
fleet-wide requests, errors and rates, and per-worker progress from
heartbeats. The dashboard charts RPS, errors/s and latency live next to the
worker table.

Fleet latency is merged, not guessed: each worker sends the latency
histogram of every heartbeat window, and the controller merges the last 10
seconds of them into true fleet percentiles, within 1.6% of the exact
value. The tiles are "Fleet p95 (last 10s)", "Fleet p99 (last 10s)" and
"Worst worker p95" (the slowest worker's last window), and the latency
chart draws fleet p95 and worst worker p95. The table "Steps: fleet
latency (last 10s)" does the same for the `--live-steps` steps (default
10) with the most requests since the start; "(partial)" marks a step a
worker left out of its heartbeat. Until a worker has sent a histogram the
fleet percentiles show `-`. The HTML report and the
verdict use the exact merged evidence.

| Where | Fields |
| --- | --- |
| `/api/status` (`typhon.worker.v1.RunStatus` protojson); `WatchRun` streams `WatchRunResponse` with it under `status` | `fleet.p50Nano`, `p95Nano`, `p99Nano`, `latencyWindowNano`, `latencySampleCount`; `fleet.steps[]` with `scenario`, `step`, `p50Nano`, `p95Nano`, `p99Nano`, `sampleCount`, `partial`, `totalSampleCount` |
| `/metrics` | `typhon_controller_fleet_latency_seconds{quantile="0.5\|0.95\|0.99"}`, `typhon_controller_fleet_latency_samples`, `typhon_controller_worst_worker_p95_seconds`, `typhon_controller_fleet_step_latency_seconds{scenario,step,quantile}`, `typhon_controller_fleet_step_latency_samples{scenario,step}` |

The status is built at most every 250 ms, so it may be that old.

`typhon controller serve` serves one dashboard per run at `/runs/<run
id>/`, lists runs at `GET /api/runs` (admin token), and adds `typhon_serve_*`
gauges (runs in progress, budgets and reservations, runs admitted and
refused) to `/metrics`, with each listed run's controller gauges labelled
`run="..."`. That `/metrics` needs the admin token or `--metrics-token` as
a bearer token (Prometheus `authorization: {credentials: ...}`), and a
run's `/runs/<run id>/metrics` needs a token of that run.

## Prometheus and Grafana

![Grafana dashboard: run overview](images/grafana-overview.png)

![Grafana dashboard: request phases, mean and p95 per phase, step x phase table, waiting against receiving, data by scenario](images/grafana-phases.png)

Scrape: start workers (or `run`) with `--metrics-listen :9464`. The
provisioner does this for Kubernetes workers and exposes a port named
`metrics`; `provision --service-monitor` renders a ServiceMonitor, and
[deploy/k8s/servicemonitor.yaml](../deploy/k8s/servicemonitor.yaml) is an
example. Use `honor_labels: true` so the `run` and `worker` labels survive.
`worker --metrics-linger` (default 15s) keeps the endpoint up after the run so
the last scrape isn't lost. `local --metrics-listen-base 127.0.0.1:9465`
gives each worker process its own endpoint (worker i on port 9465+i).

Push: `--prom-remote-write URL` sends every 5s and once more at the end, which
suits short-lived pods. Add auth with `--prom-remote-write-header
'Authorization=Bearer ...'`.

Shipped assets:

- [deploy/grafana/typhon-dashboard.json](../deploy/grafana/typhon-dashboard.json)
  (uid `typhon-run`, Grafana 11+, with a `datasource` variable).
  [deploy/grafana/README.md](../deploy/grafana/README.md#what-it-shows)
  lists its rows, panels, variables and exemplar links.
- [deploy/grafana/provisioning](../deploy/grafana/provisioning) (data source
  and dashboard provider) and
  [deploy/grafana/docker-compose.yaml](../deploy/grafana/docker-compose.yaml),
  a Prometheus and Grafana demo stack: `docker compose -f
  deploy/grafana/docker-compose.yaml up -d`, run with `--metrics-listen :9464`,
  open http://localhost:3000/d/typhon-run. See
  [deploy/grafana/README.md](../deploy/grafana/README.md). The demo
  Prometheus scrapes OpenMetrics first (`scrape_protocols`) and runs with
  `--enable-feature=exemplar-storage`, so it keeps the `trace_id` exemplars
  Typhon puts on the request-duration buckets when tracing is on; the
  data source file has a commented `exemplarTraceIdDestinations` example
  for linking them to a tracing data source such as Tempo.
- [deploy/prometheus/typhon-rules.yaml](../deploy/prometheus/typhon-rules.yaml)
  and [deploy/k8s/prometheusrule.yaml](../deploy/k8s/prometheusrule.yaml):
  alerts for error rate, p99 latency, dropped arrivals and scheduler lag.
