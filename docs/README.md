# Typhon documentation

Start with the user guide. The other pages go deeper on one topic each.
Terms in **bold** are defined in the [glossary](#glossary) below.

## Start here

| Page | What it covers |
| --- | --- |
| [User guide](guide.md) | Install, a first scenario, journeys, load models, verdicts, distributed runs and every command |
| [Project README](../README.md) | What Typhon is, the quickstart and the make targets |
| [Stability](../STABILITY.md) | What you can build on today and what may still change |

## Run and read results

| Page | What it covers |
| --- | --- |
| [Reporting](reporting.md) | The end-of-run summary, the HTML report and the controller dashboard |
| [Observability](observability.md) | `summary.json`, JUnit, per-request rows, history, Prometheus and OTLP |
| [Logging](logging.md) | What each command writes to stderr, and structured logs |
| [Demo walkthrough](demo-walkthrough.md) | Every report from one real run of the demo stack |
| [Demo stack](../deploy/demo/README.md) and [Grafana dashboard](../deploy/grafana/README.md) | Run the Docker demo and its dashboard |

## Distributed and Kubernetes

| Page | What it covers |
| --- | --- |
| [Distributed runs](guide.md#distributed-runs) | `typhon local`, controller and workers, Kubernetes, lost workers and `controller serve` |
| [Running at enterprise scale](guide.md#running-at-enterprise-scale) | Sizing generators and the controller |
| [Strict executions](strict-execution.md) | The strict profile on Kubernetes: immutable executions and recoverable evidence |

## Extend

| Page | What it covers |
| --- | --- |
| [Adapters](adapters.md) | Built-in adapters and how to add your own sidecar |
| [Adapter phases and bytes](observability-adapters.md) | The per-request phases and byte counts each adapter reports |
| [Examples](../examples/README.md) | Example scenarios and reference sidecar adapters |
| [Contracts](../contracts/README.md) | The protobuf contracts and their compatibility rules |
| [Timing model](../contracts/TIMING.md) | Normative: timestamps, latency measures, validity gates |
| [Contributing](../CONTRIBUTING.md) | Build, test and send a change |

## Internals and history

| Page | What it covers |
| --- | --- |
| [Architecture](architecture.md) | How the pieces fit: compiler, engine, adapters, controller, evidence |
| [Decision records](adr/README.md) | Why the design is the way it is (ADRs) |
| [Governance](../GOVERNANCE.md) | Who decides, and when an ADR is needed |
| [Design history](specs/INDEX.md) | The specifications Typhon was first built from. A record, not current behaviour |
| [How Typhon is built](how-typhon-is-built.md) | How Claude Fable plans and reviews, Claude Opus implements and a person merges, with the guardrails and pull requests that show it |

## Glossary

| Term | Meaning |
| --- | --- |
| Scenario file | The YAML file you write and pass to `typhon run` or `typhon validate`. It has a `name:`, a `scenarios:` list, and optional `thresholds:`, `slos:` and other top-level settings. |
| **Scenario** | One entry of `scenarios:`: a workload (an arrival rate such as `constant:50/s`, or a number of virtual users such as `vus:20`) and the journey it runs. |
| **Journey** | The steps one arrival, or one iteration of a virtual user, runs from first to last. A journey fails when one of its steps fails, unless the step says `onError: continue`. |
| **Step** | One entry of a scenario's `steps:`. An op step (`op: http`, `grpc` and so on) sends one request through an adapter. Other steps pause, branch, loop, wait for an event or check a value. |
| **Plan** | The compiled form of a scenario file: a `typhon.plan.v1` protobuf message. Its content digest (SHA-256) identifies exactly what ran. `typhon compile` writes one. |
| **Run** | One execution of a plan, from start to its hard end. A run writes an evidence bundle and ends with a verdict and an exit code. |
| **Standard run** and **strict execution** | A distributed run is standard unless you pass `--strict` or `--execution-id` (a standard run is called a legacy run in ADR-032, older changelog entries and some code). A strict execution gets an opaque execution id, keeps its evidence on a volume of its own and can be collected after the controller is gone. See [strict executions](strict-execution.md). |
| **Worker** | The process that generates load. `typhon run` is one worker in one process. In a distributed run each worker runs its share of the plan and uploads its evidence to the controller. |
| **Controller** | The process that coordinates a distributed run: it hands out slots, starts every worker at one time, merges their evidence and judges the fleet. |
| **Slot** | One of the N places in a distributed run (`--workers N`). A worker takes a free slot with a lease. If its worker is lost, a slot can pass to a spare. |
| **Shard** | A slot's share of the load. The controller splits each scenario's rate, or its users, over the slots. |
| **Evidence bundle** | The directory a run writes (`--out`): the plan, counters, latency histograms, the verdict records and a manifest of SHA-256 digests. `typhon report` reads it back. The layout is in the [evidence contract](../proto/typhon/evidence/v1/spec.md). |
| **Verdict** | The result of a run. Validity gates are judged first, then objectives. Exit 0 is a valid pass, 1 a failed objective, 2 an invalid run, 3 a tool or configuration error. |
| **Validity gate** | A check that the generator kept its promises, such as `missed_arrival_rate` or `p99_scheduler_lag`. A failed gate makes the run invalid (exit 2): its numbers cannot be trusted. The gates are listed in [TIMING.md](../contracts/TIMING.md#validity-signals-default-limits). |
| **Objective** | A check on the target: a threshold (such as `p99 <= 250ms`) or an enforced SLO. A failed objective fails a valid run (exit 1). |
| Arrival | One journey start that the scheduler plans for an open-loop scenario, at its intended time. |
