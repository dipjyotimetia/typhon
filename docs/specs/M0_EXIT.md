# Milestone 0 exit report

> **Design history.** This note records the end of the first milestone, on
> 2026-12-10. It is kept for context and is not current. The `contracts/*/v0`
> paths below were replaced by `proto/typhon/*/v1` ([ADR-034](../adr/ADR-034.md)),
> and the instructions on what to start next are long past. Current behaviour
> is in the [user guide](../guide.md); the spec list is in [INDEX.md](INDEX.md).

**M0 complete:** 2026-12-10

## Deliverables frozen

| Artifact | Version / status |
| --- | --- |
| Plan contract | v0.1 (`contracts/plan/v0`) |
| Adapter contract | v0.1 (`contracts/adapter/v0`) |
| Evidence contract | v0.1 (`contracts/evidence/v0`) |
| Worker contract | v0.1 (`contracts/worker/v0`, preparatory for M3) |
| Contracts bundle version | `contracts/VERSION` = **0.1.0** |
| Timing model | [TIMING.md](../../contracts/TIMING.md), [SPEC-02](SPEC-02.md) |
| Reference server + accuracy harness | [SPEC-06](SPEC-06.md) |
| Language gate | [SPEC-07](SPEC-07.md), [gate-decision-smoke.json](gate-decision-smoke.json) |

## Engine language

**Go** for the M1 scheduler, interpreter, adapter host, and built-in adapters, per [ADR-018](../adr/ADR-018.md) (**Accepted, provisional** — smoke host matrix; dedicated-host re-gate optional).

Rust prototypes remain in-tree for comparison; do not flip the decision without the formal two-host matrix in SPEC-07.

## Architecture decisions at exit

| ADR | Status | Note |
| --- | --- | --- |
| [ADR-003](../adr/ADR-003.md) | **Proposed** | Unix-domain gRPC sidecar transport retained; formal sidecar gRPC overhead measurement on dedicated hosts still pending before **Accepted** |
| [ADR-006](../adr/ADR-006.md) | **Accepted** | CEL subset via `cel-go`; 258 expression vectors green in CI |
| [ADR-018](../adr/ADR-018.md) | **Accepted (provisional)** | Go selected on smoke gate (1 of 3 Rust wins) |

## CI and quality gates

- Proto compile, unit tests, conformance, and lint run on every PR ([SPEC-01](SPEC-01.md)).
- **Accuracy harness green** in CI (`bench/accuracy` vs `refserver`).
- Language gate (`make gate`) wired with `continue-on-error: true` until dedicated hosts are available; results committed under `prototypes/gate/results/` and summarized in ADR-018.

## Name and repository

- Name availability was checked on 2026-12-10 (the note is not in the repository).
- Canonical repository: [github.com/dipjyotimetia/typhon](https://github.com/dipjyotimetia/typhon) (`main` published 2026-12-10, Australia/Sydney).

## Milestone sequencing

- **M1 may start** — detailed specs [SPEC-08](SPEC-08.md)–[SPEC-16](SPEC-16.md) are normative for implementation.
- **Do not start M3 before M2 acceptance** (distributed worker/correlator work depends on M2 adapters and correlation).

## M1 critical path

```
SPEC-08 (compiler)  ─┐
SPEC-10 (scheduler) ─┼─► SPEC-11 (adapter host) ─► SPEC-12 ∥ SPEC-13
SPEC-09 (interpreter)┘                                      │
                                                              ▼
                                    SPEC-14 ∥ SPEC-15 ∥ SPEC-16 (verdicts / data / CLI)
```

## Later milestones

M2 through M6 landed on `main` after this exit note. The run manager, leases, provisioner, correlator, and adapters live in `internal/controller/`, `internal/provisioner/`, `internal/engine/correlator/`, and `internal/adapters/`.