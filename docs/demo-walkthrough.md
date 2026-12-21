# Walkthrough: every report from one real run

This page follows one real run of the [demo stack](../deploy/demo/README.md)
from the first console line to the last Grafana panel. Every number and
picture on it comes from that run, so you can see what each report looks
like with real data and what to read in it.

| | |
| --- | --- |
| When | 21 December 2026, 03:11 to 03:41 UTC |
| What | [plans/shop.yaml](../deploy/demo/plans/shop.yaml) for 30 minutes (`--duration=30m`), one process |
| Against | `typhon mock-server` (HTTP, WebSocket, gRPC, Pub/Sub and Temporal mocks) and a real Kafka 4.4 broker |
| Watching | Prometheus 3.17, Grafana 13.4, Jaeger 2.20 |
| Where | one 4-vCPU Linux machine, everything in Docker |
| Plus | a 5-minute run of the same plan with `typhon local --processes 3`, for the views that only a distributed run has |

The raw outputs are in [demo-run/](demo-run/): the end-of-run summaries of
both runs, the `mock-server verify` table and the 30-minute run's
`summary.json`. [Run it yourself](#run-it-yourself) shows how to repeat it.

## What ran

Seven scenarios, one per protocol, each with its own load model:

| Scenario | Protocol | Load | Steps |
| --- | --- | --- | --- |
| `shopper` | HTTP | 20 closed-loop users, 30 s ramp, 0.5 to 1.5 s think time | login, list products, view a product, add to cart, check out |
| `catalog` | HTTP | 40 journeys/s, open loop | view a product |
| `chat` | WebSocket | 5/s | connect, join, wait for `joined`, send, wait for `ack`, close |
| `grpc` | gRPC | 20/s | a unary call (schema from server reflection) and a bidi stream of three frames |
| `orders` | Kafka | 20/s | produce an order event to a real broker |
| `payments` | Pub/Sub (sidecar) | 10/s | publish, then pull from a subscription |
| `fulfilment` | Temporal (sidecar) | 5/s | start a workflow, signal it, query it, signal it to complete |

The mock checkout returns a 503 for 1% of requests on purpose
(`errorRate` in [mock-config.yaml](../deploy/demo/mock-config.yaml)), so
the error panels and journey failures have something real to show. The
plan gives the shopper scenario an availability SLO of 98% of its
journeys, so those failures spend an error budget instead of failing the
run.

## The result in one table

| | 30-minute run | 3-worker run (5 min) |
| --- | --- | --- |
| Verdict | PASS, exit 0: every objective and the shopper SLO met | PASS, exit 0: every objective and the shopper SLO met |
| Valid | yes, 8 of 8 validity gates | yes, 9 of 9 validity gates |
| Requests | 421,310 at 234.1/s (peak 238.3/s) | 69,580 at 231.9/s (peak 246.5/s) |
| Errors | 230 (0.05%), all `503` at checkout | 33 (0.05%), all `503` at checkout |
| Latency, all requests | p50 7.64 ms, p95 45.5 ms, p99 103 ms | p50 7.79 ms, p95 44.8 ms, p99 98.8 ms |
| Journeys | 203,062 started, 202,832 completed | 33,716 started, 33,683 completed |
| Shopper SLO (98% of journeys succeed) | 99.0% attained, 50.1% of the error budget left | 99.1% attained, 55.6% left |
| Open-loop arrivals | 180,000 scheduled, 180,000 sent, 0 missed | 30,000 scheduled, 30,000 sent, 0 missed |
| Scheduler lag p99 | 0.34 ms (gate 2 ms) | 0.61 ms |
| Wake delay p99 | 0.34 ms (gate 5 ms) | 0.38 ms |
| Client against server | all 14 endpoints match the mock server's own record | not checked |
| Prometheus against the summary | 421,310 requests and 203,062 journeys in both | not checked |

The injected 503s fail about 1% of shopper journeys. Without an SLO a
single failed journey fails a run whose thresholds all pass (exit 1);
here the shopper's SLO allows 2% of its journeys to fail, so the 230
failures spend about half of that error budget and the run passes. A
checkout failing twice as often as configured would use up the budget and
fail the run, and a failure in any other scenario, which has no SLO,
still fails it at once. The demo's CI check
([ci-check.sh](../deploy/demo/ci-check.sh)) requires exit 0. The run is
also **valid**: the generator sent every arrival on time, so the latency
figures describe the target.

The two runs agree within a few percent on throughput, error rate and
every percentile, as they should: same plan, same target, one process
against three.

## 1. The live console line

While the run goes, `typhon run` prints one line every 5 seconds (in
place, on a terminal):

```
[ 0:05 / 30:00 ] 178.6 req/s | errors 0 (0.0%) | p95 21.1 ms | in-flight 7 | VUs 4 | missed 0
[ 0:20 / 30:00 ] 210.2 req/s | errors 1 (0.0%) | p95 35.4 ms | in-flight 11 | VUs 14 | missed 0
[ 0:30 / 30:00 ] 233.8 req/s | errors 1 (0.0%) | p95 43.1 ms | in-flight 18 | VUs 20 | missed 0
[ 0:40 / 30:00 ] 234.6 req/s | errors 4 (0.0%) | p95 46.3 ms | in-flight 10 | VUs 20 | missed 0
...
[ 30:00 / 30:00 ] 234.1 req/s mean | errors 230 (0.1%) | p95 - | in-flight 0 | missed 0
```

The first 30 seconds show the shopper ramp: VUs climb from 4 to 20 and
throughput from 179 to 234 requests a second, then both hold. Rate and p95
cover the last interval; the error count is cumulative. The final line
gives the whole run's mean rate instead, with no interval p95. Watch
`missed`: any value above 0 means open-loop arrivals could not leave on
time.

## 2. The end-of-run summary

When the run ends it prints the grouped summary
([full text](demo-run/summary-30m.txt)). Read it top down:

```
  Typhon · mock-shop · run-1797822682885867897 · 30m + 0.6s drain · 1 process

  ✓ PASS  The run was valid and every objective passed. (exit 0)
      ! 230 journeys failed (0.11% of 203,062); most often op_failed at checkout (shop.yaml:78) (230).

  THRESHOLDS
    ✓  shopper / checkout  p95    152 ms  ≤ 500 ms
    ✓  catalog / product   p99   26.2 ms  ≤ 200 ms
    ✓  checks              rate     100%  ≥ 99%

  SLOs  1 of 1 met · budget left · burn rate
    ✓  shopper-journeys  SLA  99%  ≥ 98%  50.1% left  0.50x

  VALIDITY  8 of 8 passed
```

- **The verdict and its reasons.** Each reason names the step and the
  plan line (`shop.yaml:78` is the checkout step), so a failure points
  straight at the YAML. The failed journeys are a warning (`!`), not a
  failure: the shopper SLO covers them.
- **SLOs**: `shopper-journeys` attained 99% (22,832 of 23,062 journeys)
  against its 98% objective. The budget was 2% of the journeys, 461; the
  230 failures used 49.9% of it, a burn rate of 0.50x (1x would spend the
  whole budget over the run).
- **Thresholds**, then **validity**: thresholds judge the target, validity
  judges the generator. A failed validity gate makes the run invalid (exit
  2), whatever the thresholds say.
- **Traffic**: totals, status codes (`101` is the WebSocket upgrade),
  data per scenario and APDEX.
- **Latency** per step, with a `└ succeeded only` row under a step that
  had errors. Here checkout's p95 is 152 ms either way, because a 503 from
  the mock takes as long as a success.
- **Request phases** split each request into blocked, dns, connect, tls,
  sending, waiting and receiving, with p99 and, at the end of each line,
  how many requests the phase happened in: `dns` and `connect` count only
  the requests that opened a connection (about 9,000 of 394,310), so their
  figures are the cost of a new connection, about 1 ms, not a mean
  diluted by reused ones. `tls` has no line because nothing used TLS.
  This run spends its time in `waiting` (the server), and the summary
  adds one hint: new connections are 39.4% of `chat / connect`'s time,
  which is expected, since each chat journey opens a new WebSocket.
- **Journeys**, **journey failures** and **checks**: 230 `op_failed` at
  checkout, every check at 100%.
- **Generator**: 180,000 arrivals scheduled and 180,000 sent, scheduler
  lag p99 0.34 ms against its 2 ms gate, and wake delay p99 0.34 ms against
  its 5 ms gate: how
  late the generator ran after a wake-up was due, such as a response
  waiting to be timed. It is the floor under the latency tail, so here
  any latency above about 0.35 ms is the target's, not the generator's.

## 3. Checking the numbers against the server

The mock server times every request it serves, so the run can be checked
against an independent record. `typhon mock-server verify` compares the
run's `summary.json` with the server's `/mock/stats`
([output](demo-run/verify-30m.txt)):

```
endpoint          server n  client n  errors  server p50/p95/p99 ms      client p50/p95/p99 ms      p95 gap
http.login           23062     23062   0/0    26.12 / 59.11 / 82.77      26.56 / 59.57 / 83.23      +0.46 ms   ok
http.product         95062     95062   0/0    6.52 / 17.22 / 25.59       7.05 / 17.74 / 26.08       +0.52 ms   ok
http.checkout        23062     23062 230/230  61.64 / 151.65 / 224.00    62.03 / 152.04 / 224.40    +0.39 ms   ok
ws.connect            9000      9000   0/0    2.42 / 3.15 / 3.28         4.28 / 5.28 / 6.28         +2.14 ms   ok
grpc.echo            36000     36000   0/0    4.51 / 10.71 / 15.64       5.30 / 11.53 / 16.42       +0.82 ms   ok
pubsub.publish       18000     18000   0/0    3.44 / 8.47 / 12.39        4.88 / 10.00 / 13.87       +1.53 ms   ok
temporal.start        9000      9000   0/0    15.67 / 36.01 / 51.67      17.30 / 37.65 / 53.48      +1.64 ms   ok
...
all 14 endpoints match the server's record
```

Every request and error count is equal, and every client percentile sits
0.13 to 2.14 ms above the server's (p95): the network and the two protocol stacks.
The widest gaps are where the client does more than the server measures:
the WebSocket handshake and the sidecar adapters' extra hop.

The same totals were also in Prometheus, which is what Grafana draws:
`sum(max_over_time(typhon_requests_total{run="run-1797822682885867897"}[1h]))`
returned 421,310, and the journeys query returned 203,062, the summary's
own figures.

## 4. The HTML report

`--html report.html` writes one self-contained file (no network, every
chart inline SVG). It has a section per question.
The pictures here are of the reports the runs wrote, by the build that
made them (the footer's version, `955f685`).

### Overview: did it pass, and can I trust it?

![HTML report overview: PASS with a warning for the failed journeys, key figures with sparklines, objectives, validity and the shopper SLO](images/report-overview.png)

The hero says PASS, with the failed journeys as a warning, and the side
panel holds the run's facts: 30 minutes, a 0.6 s drain after the hard
end, one process, the version and the run id. The key figures' sparklines
are flat after the ramp, which is what a steady test should look like.
Objectives and validity sit side by side, so "passed, and trustworthy"
reads at a glance. Under them the SLO table shows the shopper SLO met at
99% with 50.1% of its error budget left, and its burn rate over time: the
scattered 503s spend the budget evenly, with no burst that would fire a
burn-rate alert.
A long label, such as the generator resources signal, wraps inside its
card, so the Result column stays in view.
The page follows the system theme; here is the same section in dark:

![The overview in the dark theme](images/report-dark.png)

### Over time: did anything change during the run?

![Throughput, latency percentiles, errors by class and status, journeys, data, load vs response and per-step latency over time](images/report-over-time.png)

Each point is 10 seconds. Throughput holds at about 234/s for 30
minutes; p50, p90 and p95 hold flat and p99 moves around 100 ms, mostly
from checkout. The 503s arrive as scattered single errors, never as a
burst. **Load vs response** puts concurrency, throughput and p95 on one
time axis: if latency rose while throughput stayed flat and concurrency
grew, the target would be saturating; here all three stay level. The
small multiples at the bottom put every step on one scale with its
objectives as dashed lines, so `shopper / checkout` stands out as the
slowest step and still sits well under its 500 ms p95 limit. The one
spike, at the start of `orders / produce` (its 334 ms maximum), is most
likely the Kafka producer's first send, which waits for the broker's
metadata.

### Latency distribution: what does the tail look like?

![HdrHistogram percentile spectrum and latency histogram](images/report-distribution.png)

The percentile spectrum runs to p99.999 on a log axis, for all requests or
any one step (the selector). The tail from p99 (103 ms) to the maximum
(558 ms) is the checkout step's lognormal service time.

### Request timing breakdown: where did each request's time go?

![Mean time per phase by step, the run's phase table and a step's phases](images/report-timing.png)

One bar per step, split into phases on a shared scale. Nearly every bar is
`waiting`: time to first byte, so the server. `chat / connect` is the one
step with a visible `connect` segment, because each chat journey opens a
new WebSocket; the hint above the chart says so. The chat receive steps
(`joined`, `ack`) also report `rtt`, the WebSocket round trip, in grey.
The phase table under the chart has p99 and a Requests column: `dns` and
`connect` happened in about 9,000 of 394,310 requests, so their averages
(0.84 and 0.99 ms) are what a new connection costs. The bars average over
every request of a step, zeros included, which is why a `connect` segment
shows only on `chat / connect`.
Under the table, every step's phases open on a click.

### Scenarios, steps and errors

![Scenario and step tables, errors by class, status and step, journey failures and checks](images/report-tables-errors.png)

The scenario table gives journey counts, failure rate and journey
duration per scenario: a shopper journey takes 547 ms at the median,
mostly the planned 200 to 600 ms pause before add to cart. The step table has every
percentile up to p99.9, `p95 ok` and `p99 ok` over successful requests,
APDEX and a trend; click a column to sort or type in the filter. Data is
blank for `payments` and `fulfilment` because the sidecar adapters do not
report bytes.

The errors cards answer "what failed and where": one class
(`http_status`), one status (`503`, 230 times), one step
(`shopper / checkout`), one journey failure reason (`op_failed` at
checkout). Status codes count only protocols that have one (HTTP and the
WebSocket upgrade), which is why their shares add up to less than 100%.

### Correctness: did the generator keep up?

![Correctness: how latency is measured, arrivals, generator health with scheduler lag, queue wait and wake delay, and the three generator delays over time](images/report-correctness.png)

"Trustworthy": every arrival left on schedule, none were skipped, so the
latency figures describe the target and not the generator. Latency is
measured from each request's intended send time, so a stalled target
cannot hide behind a stalled generator.

Generator health has three measurements. Scheduler lag (p99 0.34 ms of
a 2 ms gate) and queue wait (p99 0.35 ms of 5 ms) are about arrivals
leaving on time. Wake delay (p50 0.08 ms, p99 0.34 ms, max 11.9 ms, of a
5 ms gate) is about timing them: how late the generator ran after a
wake-up was due, such as a response that had arrived and waited to be
timed. Read it as the floor of the latency tail: a p99 of 0.34 ms against
a request p99 of 103 ms means the tail is the target's.

The generator delays chart, which draws all three per interval, is worth
reading even on a valid run. Near 9 minutes a few 10-second intervals'
scheduler lag and wake delay p99 rose to about 1.8 ms, just under the
2 ms lag gate, and from about 22 minutes on single intervals reached 1 to
1.5 ms. Nothing else ran on the 4-vCPU machine then, so this is the
noise of a shared machine (the whole stack, Kafka included, shares those
cores). The gates are judged on the whole run's p99 (0.34 ms), so a few
noisy intervals do not invalidate 30 minutes; a lag that stayed high
would.

### Workers: did the fleet share the load?

This section exists only in distributed runs. From the 3-worker run:

![Workers: load balance, per-worker requests, errors, p99, clock offset and RTT, throughput by worker](images/report-workers.png)

Each worker's share, errors, p99, clock offset and round trip to the
controller, and throughput over time. The three workers' lines hold
steady with no gaps or drops, so none stalled or failed over. Their shares
are uneven (38%, 27%, 35%) because of how the plan was split: the 20
shopper users divide evenly, but the six open-loop scenarios are more than
the three workers, so each runs whole on one worker, balanced by arrival
rate. A chat journey makes six requests and a catalog journey one, so equal
arrivals are not equal requests. No arrival was missed, so no worker fell
behind, and the card's note says as much. Fleet percentiles come from
merged histograms, never from averaged worker percentiles.

## 5. Grafana: the run dashboard

[deploy/grafana/typhon-dashboard.json](../deploy/grafana/typhon-dashboard.json)
(`http://localhost:3000/d/typhon-run`) reads the Prometheus metrics that
`--metrics-listen` serves. It is live while the run goes, and afterwards it
shows any past run (pick it in the **Run** variable). These pictures cover
the 30-minute run, except the fleet row.

### Run overview

![Grafana run overview: PASS for the p95 and error SLOs, throughput, error rate, p95, p99, Apdex, VUs, failed journeys, checks, data rate, dropped arrivals, scheduler lag, workers](images/grafana-overview.png)

`p95 SLO` and `Error SLO` judge the dashboard variables `slo_p95` (250 ms)
and `slo_error` (1%), not the plan's thresholds or SLOs, so they can
differ from the run's verdict. The tiles agree with the summary: 0.05%
errors, 230 failed journeys (red because any failed journey is worth a
look, even within an SLO's budget), 100% checks, no dropped arrivals.
Grafana's percentiles come from Prometheus histogram buckets, so they are
estimates: p95 46.0 ms and p99 103.5 ms here, against the exact 45.5 ms
and 103 ms in the summary, and scheduler lag p99 437 µs against 0.34 ms. The HTML report and the verdict use the exact merged histograms.

### Throughput and errors

![Requests per second by step, errors per second by class and status, error ratio against the SLO, responses by status](images/demo/grafana-throughput-errors.png)

Requests by step, errors by class and status (only `http_status 503`),
the error ratio against the 1% SLO line, and responses by status.

### Latency

![Latency percentiles against the SLO, bucket heatmap, p95 and p99 by step, Apdex, latency against load](images/grafana-latency.png)

Percentiles against the SLO line, a heatmap of the latency buckets, p95
and p99 by step with `shopper / checkout` on top, Apdex at 1, and latency
against load. The dip in the last point of the per-step lines comes at
the end of the run, as the last journeys drain, not from the target: the
report's own over-time chart shows no change in its last interval.

### Journeys and checks

![Journey duration percentiles, journey outcomes per second, check pass rate, VUs by scenario, check failures](images/demo/grafana-journeys-checks.png)

### Generator health

![Scheduler lag p99 against the 2 ms gate, dropped arrivals, bytes sent and received, lag distribution, in flight and VUs](images/grafana-generator-health.png)

The Grafana side of the report's correctness section, live: scheduler lag
against the 2 ms gate, with the same rise near 9 minutes as the report's
chart (a bucket estimate, so its peaks touch the gate line where the
exact p99 stayed at about 1.8 ms), and dropped arrivals (none). Wake delay is in the HTML
report and the summary, not on this dashboard.

### Per-step breakdown

![A table of requests, rate, error percentage, mean, p50, p95 and p99 per step](images/demo/grafana-steps.png)

### Request phases

![Mean time per phase, p95 per phase, a step x phase table, waiting against receiving, data by scenario](images/grafana-phases.png)

The live version of the report's timing breakdown. `rtt` is the
WebSocket round trip that the chat steps report.

### Distributed fleet

From the 3-worker run (choose its run, `mock-shop`, in the **Run**
variable):

![Requests per second, p99, load share, in flight and error ratio per worker](images/grafana-fleet.png)

Each worker served its own `/metrics` (`--metrics-listen-base :9465`), so
Prometheus scraped three endpoints and the dashboard splits by the
`worker` label. The load share matches the HTML report's (38.2%, 26.6%,
35.3%) to within 0.3 points: Prometheus's last scrape of `local-1` came
before its final 252 requests (the workers exit when the run ends), so the
panel shows 37.9% for it.

## 6. Grafana: client against server

The demo's second dashboard (`http://localhost:3000/d/typhon-mock-truth`)
puts the mock server's own metrics next to Typhon's, so the comparison in
section 3 is visible live:

![Server side: service time by endpoint, server p95 and requests per second by endpoint](images/demo/grafana-truth-server.png)

![Client side: latency by step and client p95 by step](images/demo/grafana-truth-client.png)

## 7. Traces in Jaeger

With `--otel-endpoint`, each journey is a trace and each request a span.
Jaeger (`http://localhost:16686`) lists them under the service `typhon`:

![Jaeger search: journeys of the typhon service](images/demo/jaeger-search.png)

One shopper journey: login, two product reads, add to cart and checkout,
with the planned pause before add to cart visible as a gap:

![One shopper journey as a trace: five request spans under the journey span](images/demo/jaeger-trace.png)

The latency panels in Grafana carry exemplars that link a point to a
trace like this one.

## 8. The controller dashboard

`typhon local` and `typhon controller` serve a live dashboard on the
controller address (paste the viewer token that `local` prints). Taken
during the 3-worker run:

![Controller dashboard: phase, time left, rate, errors, fleet p95 and p99, worst worker, in flight, missed arrivals, workers, throughput and latency charts, per-worker and per-step tables](images/demo/controller-dashboard.png)

Fleet p95 and p99 over the last 10 seconds are merged from each worker's
histograms, and "Worst worker p95" shows a single slow worker that a fleet
figure would hide.

## 9. Machine-readable output

- **`summary.json`** ([this run's](demo-run/summary-30m.json)): verdict,
  reasons, thresholds, validity, counters, per-step metrics, phases and
  data. `typhon report <evidence>` prints the verdict JSON again, and
  `--html` rebuilds the HTML report from the evidence.
- **The evidence bundle** (`--out`): HDR histograms, counters, intervals,
  the exact plan and a SHA-256 manifest. `compare` and `history` read it
  back.
- **JUnit** (`--junit`) for CI test tabs; this run did not write one.

See [reporting.md](reporting.md) and [observability.md](observability.md)
for every field.

## What this run found

- **The first Kafka sends are slow.** `orders / produce` has a 334 ms
  maximum, and its chart's only spike is in the first 10-second interval,
  most likely the producer waiting for the broker's metadata. Its p99 is
  3.1 ms.
- Grafana's percentiles are bucket estimates: latency within about 1%
  of the exact figures here, scheduler lag further off (437 µs against
  0.34 ms). Quote the HTML report or `summary.json` when the exact value
  matters.
- A fleet whose workers exit at the end of the run can leave its last few
  seconds out of Prometheus (the Grafana fleet row above); the merged
  evidence, and so the summary and the HTML report, has every request.

## Run it yourself

```sh
docker compose -f deploy/demo/docker-compose.yaml up -d --build
```

runs the plan for its default 10 minutes. For 30 minutes, as here, add
`--duration=30m` to the `loadgen` command in a compose override (see
[ci.yaml](../deploy/demo/ci.yaml) for one that changes the command). When
it finishes:

```sh
docker compose -f deploy/demo/docker-compose.yaml cp loadgen:/home/nonroot/report.html .
docker compose -f deploy/demo/docker-compose.yaml logs loadgen   # the end-of-run summary
```

and check it against the server as in
[the demo README](../deploy/demo/README.md#check-the-numbers).

The 3-worker run used a copy of the plan pointed at `localhost` (as the
demo README describes for runs from the host), with the stack still up:

```sh
typhon local shop-host.yaml --processes 3 --duration 5m \
  --metrics-listen-base 0.0.0.0:9465 \
  --otel-endpoint localhost:4318 --otel-insecure --otel-metrics=false \
  --out merged --html report.html
```

One thing differed on the machine that made this page and does not
affect the results: the Typhon demo image was built from binaries
compiled on the host (version `955f685`), in the same layout as the
Dockerfile's `demo` target and on the same distroless base, and a compose
override pointed the stack at it and added `--duration=30m`. Every other
image, Prometheus from quay.io included, is the one pinned in
[docker-compose.yaml](../deploy/demo/docker-compose.yaml).
