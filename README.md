# Typhon

**Load testing for multi-step journeys across HTTP, gRPC, WebSocket and Kafka.**

[![CI](https://github.com/dipjyotimetia/typhon/actions/workflows/ci.yml/badge.svg)](https://github.com/dipjyotimetia/typhon/actions/workflows/ci.yml)
[![Buf](https://github.com/dipjyotimetia/typhon/actions/workflows/buf.yml/badge.svg)](https://github.com/dipjyotimetia/typhon/actions/workflows/buf.yml)
[![Demo accuracy](https://github.com/dipjyotimetia/typhon/actions/workflows/demo-accuracy.yml/badge.svg)](https://github.com/dipjyotimetia/typhon/actions/workflows/demo-accuracy.yml)
[![Docs site](https://github.com/dipjyotimetia/typhon/actions/workflows/pages.yml/badge.svg)](https://github.com/dipjyotimetia/typhon/actions/workflows/pages.yml)

License: [Apache-2.0](LICENSE)

Write a journey in YAML, set a target rate and define what counts as success.
Typhon checks both sides of the test. Did the service meet its objectives?
Could the generator deliver the planned load? If the generator misses too many
scheduled arrivals, Typhon marks the run **invalid** so CI can distinguish
a test infrastructure problem from a service regression.

[Quickstart](#quickstart) · [Scenario](#anatomy-of-a-journey) · [CI verdicts](#ci-verdicts) · [Distributed runs](#distributed-runs) · [User guide](docs/guide.md) · [Examples](examples/scenarios/README.md) · [Docs site](https://dipjyotimetia.github.io/typhon/) · [How it's built](docs/how-typhon-is-built.md)

![A terminal running typhon validate and typhon run on the shop scenario: the live progress line, then the end-of-run summary with a PASS verdict, thresholds, validity checks, latency per step and generator health](docs/images/terminal-run.gif)

The [quickstart](#quickstart) below, recorded from a real run (the minute of
load plays at 10x, and the summary scrolls slower than it prints). `--html`
writes the same run as one self-contained report. This one is from the
[demo walkthrough](docs/demo-walkthrough.md):

![Typhon HTML report showing the verdict, latency, throughput and generator health](docs/images/report-overview.png)

## Why Typhon

A wrong number is worse than a missing one, so Typhon is built to tell you
when its own numbers cannot be trusted.

- **Honest latency.** Open-loop arrivals are scheduled on their own clock,
  and latency is measured from the intended send time, so a slow service
  cannot slow the test down and hide its own tail.
- **A verdict on the test itself.** Missed arrivals, scheduler lag, queue
  wait and generator resource faults make a run invalid (exit 2), apart
  from a failed objective (exit 1).
- **Journeys, not just requests.** Steps capture values, branch, loop,
  wait for events and check results, across protocols in one journey.
- **Evidence you can replay.** Every run writes histograms, counters, the
  compiled plan and a SHA-256 manifest; `typhon report` rebuilds the
  report offline. Distributed runs merge worker histograms before taking
  fleet percentiles.
- **Sized from measurements.** On a 4-vCPU VM with the target on the same
  machine, 2,000 users against a 100 ms endpoint sent about 18,000
  requests/s with about 1.4 cores busy. A constant 20,000/s on that machine
  comes back INVALID, not FAIL: the generator ran out, not the target.
  [Sizing a generator](docs/guide.md#running-at-enterprise-scale)

### Protocols

| Built in | Through sidecar adapters |
| --- | --- |
| HTTP/1.1 and HTTP/2 (TLS and mutual TLS, and HTTP, HTTPS and SOCKS5 proxies), gRPC unary and streams, WebSocket, Kafka ([guide](docs/guide.md#other-protocols)) | Google Cloud Pub/Sub, Temporal, and SQL databases through `database/sql` drivers ([adapters](docs/adapters.md#adapters-in-this-repository)); your own in any language ([guide](docs/guide.md#your-own-adapters-databases-cloud-sdks-any-protocol)) |

## Quickstart

Run a one-minute checkout test on your laptop. You'll need Git, the Go
toolchain version in [go.mod](go.mod) and these ports free: `8080` for the
shop API, plus `50051`, `8085` and `7243`, where `mock-server` serves gRPC,
Pub/Sub and Temporal. It listens on all interfaces.

**1. Build Typhon and start the shop** in your first terminal. Leave it running.

```bash
git clone https://github.com/dipjyotimetia/typhon.git
cd typhon
go build -o ./typhon ./cmd/typhon
./typhon mock-server
```

**2. Run the test** in a second terminal from the repository root.

```bash
./typhon validate examples/scenarios/rest-journey.yaml
./typhon run examples/scenarios/rest-journey.yaml \
  --out evidence --html report.html --junit junit.xml
```

Each run needs an empty `--out` directory. To run step 2 again, add
`--force` (it replaces the earlier evidence) or pick another directory.

**3. Open `report.html`** in a browser. Compare the checkout error rate
with the 5% threshold. The shop deliberately fails some checkouts, so you
can see how individual errors affect the verdict. Stop the shop with
Ctrl+C in the first terminal.

> Prefer a blank project? With `./typhon mock-server` still running on port
> 8080, run `./typhon init demo && cd demo && ../typhon run scenario.yaml`.
> The generated `demo/scenario.yaml` is a shopper journey against that
> server. [Local setup](docs/guide.md#try-it-locally)

### Install

```bash
brew install --cask dipjyotimetia/tap/typhon                       # macOS, Linux
curl -fsSL https://raw.githubusercontent.com/dipjyotimetia/typhon/main/scripts/install.sh | sh   # checks SHA-256, and the signature with cosign
go install github.com/dipjyotimetia/typhon/cmd/typhon@latest      # from source
```

Each [release](https://github.com/dipjyotimetia/typhon/releases) has
archives for Linux, macOS and Windows (amd64, arm64) with man pages and
shell completions, deb, rpm and apk packages, a Scoop manifest, a signed
image at `ghcr.io/dipjyotimetia/typhon`, SBOMs and a keyless signature
over `checksums.txt`. See [Install](docs/guide.md#install) for verifying a
download, and [action.yml](action.yml) for GitHub Actions inputs.

## Anatomy of a journey

The [shop scenario](examples/scenarios/rest-journey.yaml) starts ten journeys
per second. Each shopper logs in, looks up a product, pauses, adds it to a
cart and checks out. Here are the first two steps from the file.

```yaml
name: rest-journey
hardEnd: 1m
allowHosts: ["127.0.0.1"]
dataSources:
  - {location: "range:1-100000", format: generator, selection: sequential}
scenarios:
  - name: shop
    workload: constant:10/s
    vars: [cart]
    steps:
      - name: login
        op: http
        kind: post
        url: http://127.0.0.1:8080/api/login
        json: {user: "u{{n}}"}
        captures:
          - {type: json_pointer, rule: /token, as: token}
      - name: product
        op: http
        kind: get
        url: http://127.0.0.1:8080/api/products/{{n}}
        headers: {Authorization: "Bearer {{token}}"}
```

The generator supplies `{{n}}` for the username and product ID. The login
step captures `/token` from the JSON response and passes it to the product
request as a bearer token. The full journey checks three objectives.

<!-- fragment -->
```yaml
thresholds:
  - {step: shop/login, p99: "<500ms"}
  - {step: shop/product, p95: "<300ms"}
  - {step: shop/checkout, error_rate: "<5%"}
```

- **Choose a load model.** Open-loop tests schedule arrivals independently
  of response time and measure latency from the intended send time. Use
  closed-loop users to model a fixed population. [Load models](docs/guide.md#load-models)
- **Set boundaries.** Use `allowHosts` to limit destinations, `hardEnd` to
  bound the run and references like `{{secret.API_TOKEN}}` for credentials.
- **Reuse existing tests.** `typhon import <format> <file>` writes YAML to
  stdout. Import HAR, Postman or OpenAPI, or try the experimental JMeter,
  k6 and Vegeta importers. [Migration guide](docs/guide.md#coming-from-other-tools)

## CI verdicts

| Exit | Verdict | What to check |
| ---: | --- | --- |
| `0` | **Pass** | The run was valid and met its objectives. |
| `1` | **Fail** | Inspect failed thresholds, enforced SLOs and failed journeys outside SLO coverage. |
| `2` | **Invalid** | Check missed arrivals, scheduler lag, executor queue time, generator resources and lost workers. |
| `3` | **Tool error** | Check configuration, diagnostics and setup or teardown hooks. |

Use [validity gates](docs/guide.md#verdicts-and-exit-codes) to decide when
to trust the measurements. For service objectives, track availability and
latency SLOs by step or journey. The report shows error budget consumption
and burn rate. Enforced SLOs affect the exit code.

The quickstart writes JUnit XML for CI and a bundle in `evidence/` with
`summary.json`, histograms, counters, the compiled plan and a SHA-256
manifest. Regenerate the offline report without sending another request.

```bash
./typhon report evidence --html replay.html
```

## Distributed runs

Run this command from the repository root with the shop still running.
For multiple machines, use a target reachable from every worker. A loopback
address points to each worker's own machine.

```bash
./typhon local examples/scenarios/rest-journey.yaml --processes 4
```

The controller splits the plan across workers and merges their histograms
before calculating fleet percentiles. A worker lost mid-run makes the run
invalid. Use the same Typhon version across the fleet.

| Environment | How to run |
| --- | --- |
| Multiple hosts | Add `--remote`, `--listen` and `--advertise` to [local](docs/guide.md#distributed-runs), then run the printed worker command on each host. |
| Persistent fleet | Start a [controller and workers](docs/guide.md#controller-and-workers). |
| Kubernetes | Render Jobs with `typhon provision checkout.yaml --image IMAGE --workers 8` using your own scenario and image. |
| Kubernetes CI | Use the experimental [strict execution profile](docs/strict-execution.md) with a pinned image and collect the verdict from the run volume. |

## Reports and Grafana

<details>
<summary>Explore the HTML report — time series, latency, generator health and workers</summary>

| Over time | Latency distribution |
| --- | --- |
| ![Throughput, latency percentiles, errors by class and status, journeys and data over time](docs/images/report-over-time.png) | ![HdrHistogram percentile spectrum and latency histogram per step](docs/images/report-distribution.png) |
| **Generator health** | **Worker balance** |
| ![Correctness: latency from the intended send time, arrivals, scheduler lag, queue wait and wake delay](docs/images/report-correctness.png) | ![Per-worker load balance, table and throughput over time](docs/images/report-workers.png) |


</details>

Use `--metrics-listen` to expose Prometheus metrics for the
[Grafana dashboard](deploy/grafana/README.md). The
[demo walkthrough](docs/demo-walkthrough.md) follows one run from the HTML
report through Grafana, Jaeger and the controller dashboard. The walkthrough
ran for 30 minutes; the demo stack runs 10 unless you change the duration
([how](docs/demo-walkthrough.md#run-it-yourself)).

![Grafana dashboard showing live throughput and latency](docs/images/grafana-overview.png)

### Try the demo stack

Start the mock services, Kafka, a mixed-protocol test and the monitoring
stack with [Docker Compose](deploy/demo/README.md).

```bash
docker compose -f deploy/demo/docker-compose.yaml up -d --build
```

Open the [local Grafana dashboard](http://localhost:3000/d/typhon-run).
When finished, run `docker compose -f deploy/demo/docker-compose.yaml down`.

## Extend it

- **Your own protocol:** write a sidecar adapter in any language against
  the [adapter contract](proto/typhon/adapter/v1/adapter.proto). In Go,
  [`pkg/adaptersdk`](pkg/adaptersdk/doc.go) handles the stream, credits and
  sessions, and [`pkg/adapterkit`](pkg/adapterkit/kit.go) checks conformance;
  in TypeScript and Python the [SDKs](sdk/README.md) (`typhon-sdk` on npm
  and PyPI) do the same.
- **Drive runs from code:** the [TypeScript and Python SDKs](sdk/README.md)
  submit, watch and cancel runs on `typhon controller serve`.
  Reference adapters are in [examples/](examples/README.md). Declare one in
  the scenario under `adapters.<name>.sidecar` and pin its binary in
  `adapters.lock` ([docs/adapters.md](docs/adapters.md)).
- **Pub/Sub and Temporal:** sidecars in [`extensions/`](docs/adapters.md#adapters-in-this-repository);
  `make adapters` builds them.
- **Any database:** [`pkg/sqladapter`](pkg/sqladapter/sqladapter.go) load
  tests anything with a Go `database/sql` driver;
  [`extensions/sql-adapter`](extensions/sql-adapter/main.go) builds it with
  Cloud Spanner, PostgreSQL and MySQL drivers (Cloud SQL, AlloyDB, Aurora,
  Azure, CockroachDB and more).
- **Plans in Go:** [`pkg/plan`](pkg/plan/fluent.go) builds the same plan as
  the YAML, with the same digest ([guide](docs/guide.md#building-plans-in-go)).
- **AI assistants:** `typhon mcp` (experimental) serves validate, compile
  and digest tools over MCP.

## Scope and stability

Typhon drives protocols directly. For browser interactions or JavaScript
and Python step logic, you'll need another tool. Typhon supports YAML
with CEL expressions, branching and loops, plus a Go plan builder.

Typhon is pre-1.0. See [stability guarantees](STABILITY.md) for experimental
commands, importer support, Go APIs and evidence compatibility.

## Documentation

The [documentation index](docs/README.md) lists every document in reading
order and has a glossary.

| Group | Documents |
| --- | --- |
| Start here | [User guide](docs/guide.md) · [Example scenarios](examples/scenarios/README.md) · [What is stable](STABILITY.md) · [Changes](CHANGELOG.md) |
| Run and read results | [Reports and the HTML report](docs/reporting.md) · [Metrics, summary.json, remote-write, OTLP](docs/observability.md) · [Structured logs](docs/logging.md) · [Every report from one real run](docs/demo-walkthrough.md) · [Grafana dashboard](deploy/grafana/README.md) · [Demo stack](deploy/demo/README.md) |
| Distributed and Kubernetes | [Distributed runs](docs/guide.md#distributed-runs) · [Strict execution on Kubernetes](docs/strict-execution.md) |
| Extend | [Your own adapters](docs/adapters.md) · [What each adapter measures](docs/observability-adapters.md) · [Contracts and compatibility rules](contracts/README.md) |
| Internals and history | [Architecture and layout](docs/architecture.md) · [Architecture decisions](docs/adr/README.md) · [Design history (milestone specs)](docs/specs/INDEX.md) |
| Project | [Contributing](CONTRIBUTING.md) · [Security reports](SECURITY.md) · [Governance](GOVERNANCE.md) · [How Typhon is built](docs/how-typhon-is-built.md) |

## How it's built

Most of Typhon's code is written by Claude Opus. Claude Fable plans the
work, reviews it against [REVIEW.md](REVIEW.md) and sends findings back
until they are fixed. A person sets the direction, decides what is in scope
and merges. Since PR 49, pull request descriptions say who did what; the
commit `Co-Authored-By` trailers record Opus, so Fable's planning and
review is recorded in the pull request bodies, not in trailers.

Fable plans → Opus implements → `scripts/check.sh` and the verify skill → Fable reviews → Opus fixes → a person merges.

[How Typhon is built](docs/how-typhon-is-built.md) has the loop, the
guardrails and examples from the history. The project rules for Claude are
in [CLAUDE.md](CLAUDE.md).

## Development

```bash
make test-race    # scheduler lag test alone, then go test -race ./...
make conformance  # contract conformance suites
make lint         # go vet ./...
make proto        # regenerate Go code from contracts with Buf
make proto-check  # fail if checked-in generated code is stale
make proto-lint   # buf lint, format and breaking checks (needs a local main branch)
make vuln         # govulncheck
```

Typhon targets the Go version in [go.mod](go.mod). The protobuf contracts are at v1 under
[proto/](proto/) (beta until Typhon 1.0); read
[contracts/README.md](contracts/README.md) before changing a `.proto` file, and [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull
request.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
