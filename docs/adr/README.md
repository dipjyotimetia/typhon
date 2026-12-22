# Architecture decision records

An architecture decision record (ADR) states the context of a decision, the
decision itself, the alternatives that were rejected and the consequences.
ADRs use these sections: Status, Date, Spec links, Context, Decision,
Rejected alternatives and Consequences. Some later ADRs (024 to 034) leave
one out, name it differently ("Rejected", "Not done") or add one (an
addendum, "Spares", "Deviations"); a new ADR uses all of them.

## When an ADR is needed

[GOVERNANCE.md](../../GOVERNANCE.md#decisions) is the rule. In short:

- A change to the public contracts needs an ADR first: the plan and
  adapter protobuf packages, the canonical JSON rules and
  [contracts/TIMING.md](../../contracts/TIMING.md).
- The text of an accepted ADR is not rewritten. It changes only by a dated
  amendment note that adds to it, or by a new ADR that supersedes it.
- A new ADR takes the next number and the same sections.

## Index

The last column lists dated notes, amendments and superseding ADRs. A
status shown as written in the ADR, including "Proposed" or
"provisional", is the maintainer's to change.

| ADR | Title | Status | Date | Superseded or amended by |
| --- | --- | --- | --- | --- |
| [001](ADR-001.md) | Standalone Apache-2.0 repository | Accepted | 2026-12-10 |  |
| [002](ADR-002.md) | Plan-driven execution model | Accepted | 2026-12-10 |  |
| [003](ADR-003.md) | Unix-domain gRPC as default adapter transport | Proposed (SPEC-07 smoke recorded; transport retained) | 2026-12-10 | Contract paths predate ADR-034 (v1) |
| [004](ADR-004.md) | Protobuf contracts as interoperability boundary | Accepted | 2026-12-10 | Contract paths predate ADR-034 (v1) |
| [005](ADR-005.md) | Canonical JSON and SHA-256 plan digest | Accepted | 2026-12-10 | Note 2026-12-20: the digest is over deterministic protobuf (plan spec) |
| [006](ADR-006.md) | CEL subset for plan expressions | Accepted | 2026-12-10 |  |
| [007](ADR-007.md) | Host monotonic clock for timing | Accepted | 2026-12-10 | Note 2026-12-20: no clock-offset validity signal exists (ADR-035) |
| [008](ADR-008.md) | Adapter kind taxonomy and reserved `step` kind | Accepted | 2026-12-10 |  |
| [009](ADR-009.md) | Headline latency is intended→completed | Accepted | 2026-12-10 |  |
| [010](ADR-010.md) | Objective thresholds over scheduled operations | Accepted | 2026-12-10 | Note 2026-12-20: implemented accounting described in ADR-035 |
| [011](ADR-011.md) | Open-loop scheduling with explicit overload policies | Accepted | 2026-12-10 |  |
| [012](ADR-012.md) | HDR Histogram V2 in evidence bundles | Accepted | 2026-12-10 |  |
| [013](ADR-013.md) | Immutable evidence bundles with manifest digest | Accepted | 2026-12-10 |  |
| [014](ADR-014.md) | Built-in and sidecar adapters share one contract | Accepted | 2026-12-10 |  |
| [015](ADR-015.md) | Standalone mode uses one binary with module boundaries | Accepted | 2026-12-10 | Note 2026-12-20: import rules are checked by `internal/archtest`; the controller boundary is not yet met |
| [016](ADR-016.md) | Journey correlation via plan captures | Accepted | 2026-12-10 |  |
| [017](ADR-017.md) | Distributed runs use lease-based worker membership | Accepted | 2026-12-10 |  |
| [018](ADR-018.md) | Data-driven engine language selection (Go vs Rust) | Accepted (provisional — smoke host) | 2026-12-10 |  |
| [019](ADR-019.md) | Safe-by-default run configuration | Accepted | 2026-12-10 |  |
| [020](ADR-020.md) | Clean-room implementation and pre-1.0 contract governance | Accepted | 2026-12-10 |  |
| [021](ADR-021.md) | Per-user iteration cap for closed-loop users | Accepted | 2026-12-19 |  |
| [022](ADR-022.md) | What a run measures at its edges, and what makes it invalid | Accepted | 2026-12-19 |  |
| [023](ADR-023.md) | One generator scales to its machine, and reports its own limits as invalid | Accepted | 2026-12-19 |  |
| [024](ADR-024.md) | Opt-in tolerance for lost workers, judged by the lost share of the load | Accepted | 2026-12-19 |  |
| [025](ADR-025.md) | Quorum start re-shards the plan with the start command | Accepted | 2026-12-19 | v0 freeze superseded by ADR-034; contract paths predate it |
| [026](ADR-026.md) | A strict execution survives a controller restart | Accepted | 2026-12-19 | Dated amendments 2026-12-20. v0 freeze superseded by ADR-034; contract paths predate it |
| [027](ADR-027.md) | Live fleet percentiles from merged sparse histograms | Accepted (amended in slice 6: per-step live percentiles) | 2026-12-19 | Amended (per-step live percentiles). v0 freeze superseded by ADR-034; contract paths predate it |
| [028](ADR-028.md) | Chunked evidence upload and file:// bundles on a shared volume | Accepted | 2026-12-19 | v0 freeze superseded by ADR-034; contract paths predate it |
| [029](ADR-029.md) | Per-shard Poisson streams | Accepted | 2026-12-19 |  |
| [030](ADR-030.md) | Multi-run controller (`typhon controller serve`) | Accepted | 2026-12-19 | v0 freeze superseded by ADR-034; contract paths predate it |
| [031](ADR-031.md) | A strict quorum seals its fleet before the workers prepare | Accepted | 2026-12-20 | Dated amendment 2026-12-20. v0 freeze superseded by ADR-034; contract paths predate it |
| [032](ADR-032.md) | A legacy run survives a controller restart | Accepted | 2026-12-20 | Dated amendment 2026-12-20. v0 freeze superseded by ADR-034; contract paths predate it |
| [033](ADR-033.md) | Queueing and team quotas in `controller serve` | Accepted | 2026-12-20 | Dated amendment 2026-12-20. v0 freeze superseded by ADR-034; contract paths predate it |
| [034](ADR-034.md) | Contracts v1 | Accepted | 2026-12-20 | Supersedes the v0 wire freeze stated in ADR-025 to ADR-033 |
| [035](ADR-035.md) | TIMING.md describes the gates and measures Typhon implements | Accepted | 2026-12-20 |  |
| [036](ADR-036.md) | Generator wake delay is measured on every run, and gated only on request | Accepted | 2026-12-20 | Opt-in gate superseded by ADR-037 |
| [037](ADR-037.md) | Generator wake delay is a default validity gate at 5 ms | Accepted | 2026-12-20 | Supersedes ADR-036's opt-in gate |
| [038](ADR-038.md) | Only journeys cut with a request in flight or unanswered count as interrupted for the gate | Accepted | 2026-12-22 | Amends ADR-022's run-wide interrupted rate |
