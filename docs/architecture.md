# Typhon architecture

How Typhon's pieces fit together. This page is a map, not the contract.
The normative sources are:

- [contracts/TIMING.md](../contracts/TIMING.md): timestamps, latency measures and validity gates.
- The contract specs: [plan](../proto/typhon/plan/v1/spec.md), [adapter](../proto/typhon/adapter/v1/spec.md) and [evidence](../proto/typhon/evidence/v1/spec.md), with the rules in [contracts/README.md](../contracts/README.md).
- The [decision records](adr/README.md), which say why.

How to use each feature is in the [user guide](guide.md). The [original specs](specs/INDEX.md) are design history.

## Overview

A scenario file is compiled into a plan. A worker runs the plan against the
target, records what happened and writes an evidence bundle. The verdict is
computed from that evidence.

The two diagrams below are Mermaid: they render on GitHub, and the docs
site shows their source.

**Standalone run** (`typhon run`): one process does everything.

```mermaid
flowchart LR
  YAML["Scenario file (YAML)"] --> Compiler
  SDK["Go plan SDK (pkg/plan)"] --> Plan
  Compiler --> Plan["Plan (protobuf + SHA-256 digest)"]
  Plan --> Scheduler
  Scheduler -->|"arrivals at intended times"| Exec["Executor pool + interpreter"]
  Exec --> Host["Adapter host"]
  Host --> Builtin["Built-in adapters (in-process)"]
  Host --> Sidecar["Sidecar adapters (gRPC over a Unix socket)"]
  Builtin --> Target[("System under test")]
  Sidecar --> Target
  Exec -->|"timestamps and outcomes"| Recorder
  Recorder --> Bundle["Evidence bundle"]
  Bundle --> Verdict
  Verdict --> Out["summary.json, HTML, JUnit, exit code"]
  Recorder -.->|"live"| Live["Prometheus, OTLP"]
```

**Distributed run** (`typhon local`, `controller` and `worker`, or
`provision` on Kubernetes): every worker runs the standalone engine above on
its share of the load. The controller coordinates them and judges the fleet.

```mermaid
flowchart LR
  YAML["Scenario file"] --> Controller
  YAML --> W1
  YAML --> WN
  Controller -->|"slot, lease, start time, hard end"| W1["Worker 1"]
  Controller -->|"slot, lease, start time, hard end"| WN["Worker N"]
  W1 --> Target[("System under test")]
  WN --> Target
  W1 -->|"evidence bundle"| Controller
  WN -->|"evidence bundle"| Controller
  Controller --> Merge["Merge counters and histograms"]
  Merge --> Fleet["Fleet verdict"]
  Fleet --> Out["merged/summary.json, merged/fleet.json, exit code"]
  Controller -.->|"live"| Status["/api/status, /metrics, dashboard"]
```

Each worker compiles the plan itself. The controller refuses a worker whose
plan digest or engine version differs from the fleet's.

## Run modes

**Standalone.** One `typhon` binary holds the compiler, the engine and the
adapters ([ADR-015](adr/ADR-015.md)). `typhon run` is one worker in one
process.

**Distributed.** One controller coordinates leased worker slots. A run is a
**standard run** unless it is a **strict execution** (`--strict` or
`--execution-id`). In a strict execution, workers prepare and acknowledge
their grants before the controller commits a common future start. Its
evidence outlives the compute. With `controller --resume`, a restarted
controller reloads a strict execution from its journal and finishes it while
the workers keep their load ([ADR-026](adr/ADR-026.md)). A standard run can
resume the same way with `--resume --evidence-id`
([ADR-032](adr/ADR-032.md)). See [strict executions](strict-execution.md).

**Multi-run controller.** `typhon controller serve` hosts many runs behind
one listener. Each run is an unchanged single-run controller with its own
secret, run-scoped tokens and evidence directory. Worker calls are routed by
the run their token names. A run that does not fit the run cap, the memory
or evidence budget or its team's quota is refused, or with `--max-queued`
waits in a fair-share queue ([ADR-030](adr/ADR-030.md),
[ADR-033](adr/ADR-033.md)).

## Components

| Component | Package / path | Responsibility |
| --- | --- | --- |
| Compiler | `internal/compiler/` | YAML/SDK → validated Plan protobuf + digest + source map |
| Controller | `internal/controller/` | Run lifecycle, policy, leases, worker assignment, evidence merge and fleet verdict, the resume journal and the multi-run host. Also holds the worker's client side (see [Dependency rules](#dependency-rules)) |
| Worker run loop | `internal/engine/run` | Wires scheduler, executor pool, closed-loop users, adapters, recorder and bundle for one shard |
| Scheduler | `internal/engine/scheduler` | Open-loop arrival generation (constant, Poisson, ramp, stages) and overload policy |
| Interpreter | `internal/engine/interp` | Opcode VM over the Plan's step table, FORK/JOIN, captures |
| Correlator | `internal/engine/correlator` | Match async events to open `AWAIT` handles via capture keys |
| Adapter host | `internal/engine/host` | Sessions, credits, Execute/Subscribe framing |
| Built-in adapters | `internal/adapters/http`, `internal/adapters/grpc`, `internal/adapters/grpcstream`, `internal/adapters/ws`, `internal/adapters/driver` | In-process shims implementing the Adapter contract; `internal/adapters/connobs` counts their connections and TLS handshakes. Pub/Sub and Temporal are sidecars in `extensions/` |
| Sidecar adapters | `internal/adapters/kafka`, user binaries | gRPC over a Unix socket ([ADR-003](adr/ADR-003.md)). `run` serves the Kafka adapter in-process on a private socket; `cmd/kafka-adapter` is the same adapter as a separate binary |
| Recorder | `internal/engine/record` | Timestamps, HDR histograms, validity counters |
| Live metrics | `internal/engine/export`, `internal/engine/otel` | Prometheus `/metrics` and remote-write, OTLP metrics and traces ([observability.md](observability.md)) |
| Reports | `internal/engine/summary`, `internal/engine/report` | `summary.json`, JUnit, the end-of-run summary and the HTML report ([reporting.md](reporting.md)) |
| Evidence bundle | `internal/engine/bundle` | Writes the evidence directory ([evidence spec](../proto/typhon/evidence/v1/spec.md)) |
| Verdict engine | `internal/engine/verdict` | Validity gates and objectives from counters and histograms ([TIMING.md](../contracts/TIMING.md#validity-signals-default-limits), [evidence spec](../proto/typhon/evidence/v1/spec.md#verdict-derivation)) |
| CLI | `internal/cli/` | Every `typhon` command: `run`, `local`, `controller`, `worker`, `provision`, `report`, `capacity`, `import`, `mock-server` and the rest ([guide.md](guide.md)) |
| Provisioner | `internal/provisioner/` | Kubernetes manifests and Jobs for distributed runs |
| refserver | `cmd/refserver`, `internal/refserver` (proto in `proto/typhon/refserver/v1`) | Ground-truth latency HTTP/gRPC target for the accuracy harness ([README](../cmd/refserver/README.md)); `typhon demo-server` serves it |
| Mock server | `internal/mockserver/` | Multi-protocol system under test with server-side truth (`typhon mock-server`, [deploy/demo](../deploy/demo/README.md)) |
| Contracts | `proto/typhon/*/v1`, `gen/go`, `contracts/` | Plan, Adapter, Evidence, Worker and refserver v1 protos ([ADR-034](adr/ADR-034.md)), generated Go, contract version, TIMING.md; compatibility rules in [contracts/README.md](../contracts/README.md) |
| Conformance | `conformance/` | Cross-language contract tests |
| Plan SDK | `pkg/plan` | Go plan authoring with digest parity (a TypeScript SDK is not started) |
| Adapter SDK | `pkg/adaptersdk`, `pkg/adapterkit` | Write a Go sidecar adapter; check any adapter against contract v1 |
| Declared adapters | `internal/extadapter`, `pkg/sqladapter` | Sidecars a plan declares (`adapters.<name>.sidecar`), pinned in adapters.lock and routed by adapter id; a database/sql adapter for any SQL database |

## Dependency rules

These import rules are checked by a test,
[`internal/archtest`](../internal/archtest/imports_test.go), which runs with
`go test ./...` and so in `scripts/check.sh` and CI. "Imports" means the
package's own import lines; "links" means everything it depends on,
directly or not.

| Packages | Rule |
| --- | --- |
| `internal/engine/{scheduler,interp,record,verdict,slo,port,opmeta}` | Do not import `net/http` or `google.golang.org/grpc` (the generated contract stubs they use link both, so this rule is on imports only) |
| `internal/engine/{scheduler,interp,record,verdict,slo,port,opmeta}` | Do not link `internal/adapters/*`, `internal/controller` or `internal/cli` |
| `internal/adapters/*` | Import from `internal/engine` only `port` and `opmeta` |
| `internal/controller` | Imported only by `internal/cli` (and by its own sub-packages), in test files too |
| `pkg/*` | Import from `internal/` only `canonical`, `compiler` and `plantoken` |
| `internal/provisioner` | Does not link `internal/engine/run` or any adapter |

**Known gap.** ADR-015 also intends the controller not to depend on adapter
internals. That does not hold yet. The worker runtime lives in
`internal/controller` (`worker.go`, `live.go`) and calls
`internal/engine/run`, so the controller package links every built-in
adapter. Moving the worker runtime into a package of its own is open work,
and the rule cannot be checked until then.

## Worker internals

One worker process (or goroutine pool) per assigned scenario shard:

```
┌─────────────────────────────────────────────────────────┐
│ Worker                                                   │
│  ┌──────────────┐    ┌────────────────┐   ┌──────────┐ │
│  │ Scheduler    │───▶│ Interpreter VM │──▶│ Adapter  │ │
│  │ (open-loop)  │    │ (opcodes)      │   │ host     │ │
│  └──────────────┘    └───────┬────────┘   └────┬─────┘ │
│                              │                  │       │
│                       ┌──────▼──────┐    ┌──────▼─────┐ │
│                       │ Correlator  │    │ Built-in / │ │
│                       │ (awaits)    │    │ sidecar    │ │
│                       └─────────────┘    └────────────┘ │
│  ┌──────────────┐                                       │
│  │ Recorder     │◀── monotonic timestamps per op       │
│  └──────────────┘                                       │
└─────────────────────────────────────────────────────────┘
```

**Scheduler:** priority queue of intended arrival times; supports constant rate, Poisson, index ramps and time-based `stages`; applies scenario `OverloadPolicy` when queue or in-flight limits hit ([ADR-011](adr/ADR-011.md)). Dispatched arrivals go to one shared queue served by an elastic executor pool, so journeys run concurrently: it starts at the scenarios' `inFlight` ceilings (at most 256), grows whenever an arrival is queued with no idle executor, up to the `inFlight` ceilings (or a memory-derived limit for a scenario without one), and retires executors idle for 5 s; `run --executors N` fixes it instead ([ADR-023](adr/ADR-023.md)). The wait in that queue is the `queue_wait_nano` series and the `p99_queue_wait` gate ([ADR-022](adr/ADR-022.md)). In a distributed run a Poisson scenario's shard draws its own seeded stream at the rate divided by the shard count, in time blocks so a late replacement seeks to its start in O(1) ([ADR-029](adr/ADR-029.md)). Journeys the hard end cuts off count as `interrupted`, not failed; a request the target left unanswered through the whole graceful stop counts as a failed request of class `cut_off`, and other requests cut at the end only in `ops.cut_off`.

**Closed-loop users:** a `vus:N[,think=DUR]` scenario bypasses the arrival scheduler. N users each run the journey back to back until the hard end, or at most K times each with `,iterations=K` ([ADR-021](adr/ADR-021.md)). In a distributed run the users are spread over every worker (each worker takes its share, whatever open-loop scenario it was given). Their iterations are counted as `vu_iterations` and stay out of the open-loop missed-arrival and scheduler-lag signals.

**Interpreter:** deterministic opcode loop over `Steps` table; manipulates session registers, captures, and fork/join trees; evaluates CEL subset expressions between steps ([ADR-006](adr/ADR-006.md)).

**Adapter host:** maintains adapter sessions. The engine's own adapters (http, grpc, grpcstream, websocket, driver) run inline on the journey's goroutine with no credit window, since the executors and users that call them already bound their concurrency ([ADR-023](adr/ADR-023.md)). Sidecars get `ExecuteRequest` messages under a credit window (at least **256** credits, more for a run with more concurrency); the host enforces deadlines and grace and surfaces backpressure to validity counters. Errors from the generator's own resources (`EMFILE`, `ENFILE`, `EADDRNOTAVAIL`, `EADDRINUSE` from its own dial, socket or file call) are error class `generator_fault`, which makes a run invalid rather than failed.

**Correlator:** indexes `AWAIT_REG` / `AWAIT` handles by correlation keys produced in-plan ([ADR-016](adr/ADR-016.md)); resumes interpreter when matching adapter events arrive. Every worker, standalone or distributed, uses its own in-process correlator. The standalone correlator role (`typhon correlator`, and `provision --correlator`, which renders it as a Service and a Job) runs, but no worker connects to it yet: callbacks sent to it never reach a journey, so an `AWAIT` that depends on them times out. `provision --strict` refuses `--correlator` for this reason.

## Plan model

Authoring compiles to `typhon.plan.v1` ([proto/typhon/plan/v1/plan.proto](../proto/typhon/plan/v1/plan.proto), [spec](../proto/typhon/plan/v1/spec.md)). Its tables:

| Table | Purpose |
| --- | --- |
| `Header` | Contract version, plan name, content digest, seed, and the hard end (a duration from the start, or an absolute Unix deadline) |
| `Capabilities` | One entry per adapter the plan uses: its name, the operation kinds it is sent, its options, and a minimum contract version and image digest that are recorded but not checked |
| `Scenarios` | Entry step, workload model, overload policy, variable slots, in-flight ceiling, phase labels |
| `Steps` | Opcode stream per scenario |
| `Templates` | Request payloads built from literal bytes, slot values and secrets |
| `Expressions` | CEL subset for guards and computed fields |
| `Captures` | Extract fields from responses/events into registers |
| `Metrics` | Histogram/counter definitions for evidence |
| `DataSources` | External data feeds (CSV, JSONL, generators) |
| `Hooks`, `AllowedHosts` | Setup and teardown commands (the compiler refuses session-init hooks); the scenario's host allowlist |
| `Thresholds` | Objectives: a statistic over a metric, a limit, an optional window and SLO |
| `SourceMap` | YAML ↔ plan offsets for diagnostics |

### Opcodes

Each is `OPCODE_<name>` in `typhon.plan.v1`; `OPCODE_UNSPECIFIED` is a plan error.

| Opcode | Meaning |
| --- | --- |
| `OP` | Dispatch adapter operation (method + payload ref) |
| `AWAIT_REG` | Register correlation key for subsequent await |
| `BIND` | Bind capture/register from prior outcome |
| `AWAIT` | Suspend until correlator delivers matching event |
| Stream ops | `STREAM_OPEN`, `STREAM_SEND`, `STREAM_RECV`, `STREAM_CLOSE` |
| `SET` | Write register / metric label |
| Jumps | Conditional and unconditional PC updates |
| `LOOP` | Bounded loop over step range |
| `FORK` / `JOIN` | Parallel scenario branches with join semantics |
| `PAUSE` | Scheduler idle window (think time) |
| `ASSERT` | Fail scenario if expression false |
| `TXN_BEGIN` / `TXN_END` | Group ops for atomic evidence counters |
| `END` | Terminate scenario |

**Digest:** SHA-256 over the deterministic protobuf encoding of the plan with `header.content_digest` empty ([plan spec](../proto/typhon/plan/v1/spec.md#content-digest), `internal/canonical`). [ADR-005](adr/ADR-005.md) first chose canonical JSON; its note records the change.

## Timing

[contracts/TIMING.md](../contracts/TIMING.md) is the normative definition.
In short:

- Every per-operation time is taken on the host's monotonic clock
  ([ADR-007](adr/ADR-007.md)).
- The headline latency is `completed − intended`, so a late start counts
  against the target's latency ([ADR-009](adr/ADR-009.md)). A journey's
  first operation is due at its arrival time; later operations are due when
  the journey reaches them.
- Scheduler lag (intended time to hand-over to the executor queue) and
  queue wait (hand-over to an executor) are separate series, each with a
  validity gate.
- Eight default validity gates decide whether a run is valid, among them
  the generator's wake delay, `p99_wake_delay` ([ADR-036](adr/ADR-036.md),
  [ADR-037](adr/ADR-037.md)). They are listed, with
  their limits, in TIMING.md and in the [guide](guide.md#verdicts-and-exit-codes).

## Adapter lifecycle

Sidecar and built-in adapters implement the same gRPC-shaped API ([ADR-014](adr/ADR-014.md)):

```
Describe → Validate(plan fragment) → Prepare(run config)
    → ManageSessions(open) → Execute / Subscribe (stream) → Shutdown
```

| Phase | Notes |
| --- | --- |
| `Describe` | Kind, capabilities, config schema ([ADR-008](adr/ADR-008.md)) |
| `Validate` | Reject plan operations this adapter cannot perform |
| `Prepare` | Allocate clients, topic handles, connection pools |
| `ManageSessions` | Session-scoped state (cookies, consumer group, stubs) |
| `Execute` | Unary/stream frames: `ExecuteRequest` → `ExecuteResponse` |
| `Subscribe` | Long-lived ingestion feeding correlator |
| `Shutdown` | Release resources; must be idempotent |

**Credits:** credits flow from the host to a sidecar. The host sends the starting window (at least 256, sized from the run's concurrency), then one credit for each outcome it receives, and stops sending operations while the window is used up. **Liveness:** adapters should send `AdapterStats` about once a second, but the host does not act on missing stats yet. It detects a dead sidecar by its process exiting or its stream breaking ([adapter spec](../proto/typhon/adapter/v1/spec.md#liveness)). **Capture limit:** 64 KiB per capture unless plan mandates redaction.

**Transport:** Unix-domain gRPC by default ([ADR-003](adr/ADR-003.md)); optional shared-memory transport may be added without proto breakage if benchmarks require it.

## Evidence bundle

Each run writes one directory: the exact plan bytes, counters, HDR
histograms per series ([ADR-012](adr/ADR-012.md)), interval snapshots,
journey totals, the validity and objective records, and a `manifest.json`
with the SHA-256 of every member ([ADR-013](adr/ADR-013.md)). `summary.json`
is derived after sealing and is not in the manifest. A distributed worker
uploads its bundle to the controller as a zip. The file list and the rules
for reading a bundle back are in the
[evidence spec](../proto/typhon/evidence/v1/spec.md).

A compiled plan stores `hardEnd` as a digest-stable duration in `Header.hard_end_offset_nano`; `Header.hard_end_unix_nano`, an absolute deadline the compiler never writes, wins when set. Standalone runs turn the duration into one absolute wall deadline at start. The worker contract carries the same absolute deadline on `StartScenario.hard_end_time`.

## Distributed evidence and the fleet verdict

**Where evidence goes.** Each distributed run's evidence goes to a directory of its own, `<evidence>/<plan>-<UTC time>-<8 hex>/` (a strict execution's is its execution id), with the worker uploads under `workers/`. Nothing earlier is removed, so a long-lived evidence volume grows with every run until you prune it.

**Merge.** The controller's `Finish` merges every worker upload into its `merged/`: `counters.json` (summed counters), `histograms/<series>.pb` (HDR histograms merged per series), and `latency.json` (count, min, p50, p90, p99, p99.9, max per series, read from the merged histograms). Fleet percentiles always come from the merged distribution, never from averaging per-worker percentiles. The merge reads histograms from their encoded bytes, buckets in parallel, and reads worker intervals back from the stored bundles a window at a time, so controller memory does not grow with run length times workers. `merged/intervals/` puts each worker snapshot's counters into the merged time buckets it overlaps, split in proportion to the overlap (the series still sums exactly to the run totals); gauges (`in_flight`, `vus`, `active.*`) take each worker's latest reading in a bucket, summed over workers; peaks (`in_flight_peak`, `vus_peak`, `gen_open_files`, `gen_heap_bytes`) take each worker's maximum, summed over workers, and `gen_gc_pause_max_nano` the largest worker's. A snapshot's latency histograms cannot be split, so each goes whole to the bucket it overlaps most. `merged/worker_intervals.json` holds every worker's `ops.total` and `ops.failed` per merged bucket (the buckets themselves carry `worker:<id>:ops.total` only for fleets of at most 32 workers).

**Fleet verdict.** `Finish` judges the fleet the way a standalone run is judged and writes `merged/summary.json` (the same `summary/v1` schema as a single run) and `merged/fleet.json`. Validity gates and plan thresholds are recomputed over the merged counters and histograms, and a failed journey on any worker is an objective failure. The run is also **invalid** when the fleet cannot vouch for its evidence:

- a worker reported a failed validity signal of its own (for example `overload_abort`);
- a slot never uploaded (`missing_worker_evidence`, only reachable through `FinishPartial`);
- a slot changed hands after its first worker died (`worker_failover`), because that worker's share of the load hit the target but was never measured;
- in a strict execution, a worker was lost after the start (`worker_lost`; the rest of the fleet is stopped, see [strict-execution.md](strict-execution.md));
- a closed-loop run was paused (`paused_arrival_rate`, unless `--allow-pause`).

Each worker is also judged on its own against the generator-health gates (`worker:<id>:<signal>` records), so one saturated worker is not diluted by the rest. The rules are in the guide under [lost workers, quorum and spares](guide.md#lost-workers-quorum-and-spares). When the plan declares SLOs, a failed journey of a scenario with an SLO is judged by that SLO's error budget rather than failing the fleet on its own. Exit codes match standalone: 0 pass, 1 objective fail, 2 invalid, 3 tool error.

## Run state machine (controller)

```
   ┌──────────┐
   │ Queued   │  controller serve only: waiting for capacity
   └────┬─────┘
        │ admitted
        ▼
                    ┌──────────┐
                    │ Created  │
                    └────┬─────┘
                         │ validate plan + policy
                         ▼
                    ┌──────────┐
               ┌───│ Validated│
               │   └────┬─────┘
               │        │ start
               │        ▼
               │   ┌──────────┐     pause    ┌────────┐
               │   │ Running  │─────────────▶│ Paused │
               │   └────┬─────┘◀─────────────│        │
               │        │ resume             └────────┘
               │        │
               │        │ deadline / operator
               │        ▼
               │   ┌────────────┐
               └──▶│ Finalizing │──┐
                   └────────────┘  │
                         │         │ fault
         ┌───────────────┼─────────┴───────────────┐
         ▼               ▼                         ▼
   ┌──────────┐   ┌──────────┐              ┌──────────┐
   │Completed │   │ Aborted  │              │ Failed   │
   └──────────┘   └──────────┘              └──────────┘
```

The phases are `RunPhase` in the worker contract (`RUN_PHASE_QUEUED` to `RUN_PHASE_FAILED`). A single-run controller starts at Created.

**Hard end time** transitions Running → Finalizing regardless of scenario completion ([ADR-019](adr/ADR-019.md)). Evidence fragments flush during Finalizing. The deadline counts from the scheduled start that every worker receives, not from Open, and `Finish` completes a run that is already Finalizing.

**Pause** holds every worker's scheduler. Arrivals whose intended time falls inside the pause are skipped and counted as `paused`, outside both `scheduled` and `missed`, so they do not fire late in a burst on resume and do not count against the arrival-rate gate. The hard end does not move: a pause spends run time.

## Worker slots and leases

```
register ──grant──▶ Active ──heartbeat renews──▶ Active
                     │    │
   revoked, slot     │    │ expiry passes with no renewal
   re-granted, or    │    ▼
   fleet sealed      │  Expired ──reopened (resumed controller, run still live)──▶ Active
                     ▼
                 Released
```

The lease states are `LEASE_STATE_ACTIVE`, `EXPIRED` and `RELEASED`; there is no pending state. `internal/controller` grants fenced leases, checks caller identity and serves `WorkerControlService`. A single-run controller keeps its state in memory and, with `--resume`, in a journal on the evidence volume.

**Slots and failover.** With `--workers N` the controller holds N slots. A worker that registers takes a free slot, or takes over a slot whose worker's lease has lapsed before that worker uploaded. The slot changes hands only once the dead worker must have stopped its load. The new lease gets a higher fencing token, so the dead worker's late upload is rejected, and the replacement runs only the time that is left. A slot whose worker uploaded is never reassigned. A failover makes the fleet invalid unless `--max-lost-share` tolerates the share of the load the lost slots owned ([ADR-024](adr/ADR-024.md)). Quorum starts, spares and the lease TTL are in the guide under [lost workers, quorum and spares](guide.md#lost-workers-quorum-and-spares).

**Unattended runs.** `typhon controller --auto` waits for its workers, starts, waits for the hard end and all uploads, and exits with the fleet verdict code. With `--min-workers K` it re-shards the plan over the workers that registered ([ADR-025](adr/ADR-025.md)). `typhon provision` renders this for Kubernetes: a ConfigMap with the scenario files, a controller Service and Job running `--auto`, and a worker Job. Only the controller holds the secret; workers hold a join token that may only register. See the guide under [controller and workers](guide.md#controller-and-workers).

**Transport.** The controller serves `typhon.worker.v1.WorkerControlService` (and `RunAdminService` under `controller serve`) with ConnectRPC handlers on one HTTP port, so the same endpoint answers Connect, gRPC and gRPC-Web clients. Workers use the Connect client over HTTP/2; adapters stay on grpc-go over Unix sockets. The same port serves `GET /api/status`, `GET /metrics` and a live dashboard at `/`. Workers send each heartbeat window's latency as a sparse log-linear histogram, which the controller merges for live fleet percentiles ([ADR-027](adr/ADR-027.md)). Evidence is uploaded in checksummed chunks, or passed by reference on a shared volume ([ADR-028](adr/ADR-028.md)). TLS, upload limits and the arrival budget are flags, described in the [guide](guide.md#controller-and-workers).

`internal/provisioner/` calibrates replica size from the plan and renders the Kubernetes manifests.

## Repository layout

The layout follows the usual Go conventions: binaries in `cmd/`, everything
the binaries are built from in `internal/` (not importable from other
modules), and `pkg/` only for the Go APIs that other projects are meant to
import. The generated contract packages under `gen/go/` are public too; they
follow the contracts' compatibility policy ([contracts/README.md](../contracts/README.md)).

```text
typhon/
  cmd/
    typhon/                # the typhon binary (every role and command)
    kafka-adapter/         # the Kafka adapter as a standalone sidecar
    refserver/             # ground-truth latency target for the accuracy harness
  pkg/                     # public Go APIs
    adaptersdk/            # write a sidecar adapter in Go (Serve, Handler)
    adapterkit/            # adapter contract conformance kit for any server
    plan/                  # build plans in Go with the same digest as YAML
    sqladapter/            # adapter for any database/sql driver (serve it from a small main)
  proto/typhon/{plan,adapter,worker,evidence,refserver}/v1/  # v1 protos and their specs
  gen/go/typhon/.../v1/    # generated Go (checked in, `make proto`)
  contracts/               # contract VERSION, TIMING.md, contract docs, JSON schemas
  internal/
    cli/                   # every typhon command (cobra)
    compiler/              # YAML -> Plan protobuf, digest, diagnostics
    controller/            # distributed run manager (WorkerControlService, leases, journal, multi-run host)
    provisioner/           # Kubernetes manifests and Jobs
    extadapter/            # sidecar adapters a plan declares, adapters.lock
    engine/{run,scheduler,interp,host,record,bundle,verdict,correlator,data,slo,
            export,otel,opmeta,port,report,summary}/
    engine/report/{humanize,phases,reasons}/  # presentation helpers shared with summary
    adapters/{http,grpc,grpcstream,ws,kafka,driver,
              httpobs,grpcobs,connobs}/
    capacity/ history/ importer/ mcp/ mockserver/ refserver/
    canonical/ cel/ evidence/ logging/ netguard/ tlsconf/ (tlsconf/tlstest/)
    envvar/ execid/ pbtime/ plantoken/ syncmap/ sysres/
    archtest/              # the dependency rules, as a test
  conformance/{plan,adapter,evidence}/   # contract conformance suites
  examples/scenarios/                    # example scenario files
  examples/mocks/                        # mock-server configs: saturation, realistic, realistic-tls
  examples/echo-adapter/{go,python}/     # reference sidecar adapters
  extensions/sql-adapter/          # database/sql adapter (Spanner, PostgreSQL, MySQL), own module
  extensions/{pubsub,temporal}/    # Pub/Sub and Temporal sidecars (typhon-pubsub, typhon-temporal)
  extensions/sidecar/              # serves an in-process style adapter as a sidecar
  bench/{accuracy,compare,recorder}/     # accuracy harness, black-box comparisons
  deploy/{demo,grafana,prometheus,k8s}/  # demo stack, dashboard, alert rules; Go tests of the stack in deploy/
  docs/{adr,specs}/
  scripts/                 # check.sh and the docs site build
  site/                    # the docs site landing page
  prototypes/{go,rust,gate,echolib}/     # throwaway SPEC-07 language gate
```

## Test layers

| Layer | Path / command | Purpose |
| --- | --- | --- |
| Unit | `go test ./...` | Package-level logic |
| Architecture | `internal/archtest` | The [dependency rules](#dependency-rules) above |
| Contract conformance | `make conformance` | Proto fixtures, digests, adapter echoes, evidence validator |
| Accuracy | `bench/accuracy` vs `refserver` | Generator percentiles against the reference server's ground truth ([refserver](../cmd/refserver/README.md)) |
| Competitor compare | `bench/compare` | Black-box CLIs, same scenarios |
| Language gate | `make gate` | The Go and Rust prototypes ([SPEC-07](specs/SPEC-07.md), design history) |
| Integration | `internal/cli/` end-to-end tests | Scenarios run through the real CLI against local targets |
| Demo accuracy | `deploy/demo` + `.github/workflows/demo-accuracy.yml` | The Docker demo stack: counts and percentiles against the mock server's record, Prometheus totals against `summary.json` |
| Distributed | `internal/controller/` tests + `typhon provision` | Leases, failover, TLS, multi-worker |

CI runs on every PR ([.github/workflows](../.github/workflows/)): Buf lint (STANDARD and COMMENTS), format and FILE-level breaking checks against the base branch, a generated-code freshness check, unit tests under `-race`, conformance, the accuracy harness, `go vet`, gofmt, staticcheck, govulncheck, cross-platform builds and the container image. Changes to the engine, adapters, CLI or Go modules also run the dockerised demo accuracy check (`deploy/demo`). The contract rules are in [contracts/README.md](../contracts/README.md).
