# Contracts

Typhon's public interfaces are protobuf packages at **v1**
(`contracts/VERSION` = 1.0.0), in the `typhon.` package namespace. The
package name is on the wire (RPC paths, type URLs). The schemas live in one
Buf module at [`proto/`](../proto); the generated Go code is checked in under
[`gen/go/`](../gen/go). ADR-034 records the design and why v0 was replaced.

| Package | Files | Go package | Between | Transport |
|---|---|---|---|---|
| `typhon.worker.v1` | [worker_control.proto](../proto/typhon/worker/v1/worker_control.proto), [run_admin.proto](../proto/typhon/worker/v1/run_admin.proto), [run_status.proto](../proto/typhon/worker/v1/run_status.proto) | `gen/go/typhon/worker/v1` (`workerv1`, `workerv1connect`) | controller and workers (`WorkerControlService`), operators (`RunAdminService`, `WatchRun`) | Connect, gRPC and gRPC-Web on one port |
| `typhon.adapter.v1` | [adapter.proto](../proto/typhon/adapter/v1/adapter.proto) | `gen/go/typhon/adapter/v1` (`adapterv1`) | engine host and sidecar adapters (`AdapterService`) | gRPC over a Unix socket |
| `typhon.plan.v1` | [plan.proto](../proto/typhon/plan/v1/plan.proto) | `gen/go/typhon/plan/v1` (`planv1`) | compiler to engine, controller to workers (by digest) | binary file, digest-checked |
| `typhon.evidence.v1` | [evidence.proto](../proto/typhon/evidence/v1/evidence.proto) | `gen/go/typhon/evidence/v1` (`evidencev1`) | engine to evidence bundle to report and controller | files in a bundle |
| `typhon.refserver.v1` | [echo.proto](../proto/typhon/refserver/v1/echo.proto) | `gen/go/typhon/refserver/v1` (`refserverv1`) | test target only (`EchoService`) | gRPC |

Every service, RPC, message, field, enum value and oneof is documented in the
`.proto` files; the generated code carries the same comments. Normative
behaviour that does not fit in a comment lives next to the schema it
governs: [adapter spec](../proto/typhon/adapter/v1/spec.md) (with
[paper designs](../proto/typhon/adapter/v1/paper-designs.md)),
[plan spec](../proto/typhon/plan/v1/spec.md),
[evidence spec](../proto/typhon/evidence/v1/spec.md), and, across all of
them, [TIMING.md](TIMING.md). This directory keeps the contract version
(`VERSION`, `version.go`) and the scenario JSON schema (`schemas/`).

## Compatibility policy

What is promised differs by package (see [STABILITY.md](../STABILITY.md)).

- **Until Typhon 1.0 the contracts are beta.** A breaking change is allowed
  in a 0.x minor release when it is declared: the pull request carries the
  label `buf skip breaking`, CHANGELOG.md has an upgrade note under
  Unreleased, and a change to the plan or adapter contract has an ADR in
  [docs/adr](../docs/adr).
- **From Typhon 1.0 the contracts are additive only**: never renumber,
  rename, retype or remove a field, enum value, message, service or RPC,
  and never move a type to another file.
- **`typhon.worker.v1`** and **`typhon.evidence.v1`** are between Typhon
  processes of one release. A fleet runs one engine version:
  `RegisterWorker` refuses a worker whose engine version differs from the
  fleet's. There are no switches for older peers.
- **Plan** fields are covered by `Header.content_digest`, a SHA-256 of the
  deterministic binary encoding. Each worker compiles the plan itself, and
  `RegisterWorker` refuses a worker whose digest (or engine version) differs
  from the fleet's, so a new plan field cannot silently mix builds. Never
  make the digest skip a field.
- **Readers check the major version.** The plan loader, adapter host,
  `pkg/adapterkit`, the adapter conformance host and every evidence reader
  require contract major 1 and refuse anything else with a message that
  says what to do.

## How this is enforced

| Check | Where | What |
|---|---|---|
| `buf lint` | `buf` job in .github/workflows/buf.yml, `make proto-lint` | STANDARD and COMMENTS, with no `except` and no `ignore`; inline `buf:lint:ignore` comments are refused |
| `buf format` | `buf` job in .github/workflows/buf.yml, `make proto-lint` | canonical formatting |
| `buf breaking` | `buf` job in .github/workflows/buf.yml (against the PR's base), `make proto-lint` (against `main`) | FILE category: wire, JSON and generated-code compatibility. A declared break uses the `buf skip breaking` label |
| generated code freshness | `proto` job in .github/workflows/ci.yml, `make proto-check`, `scripts/check.sh` | regenerates and fails on any diff |
| conformance | `conformance` job in .github/workflows/ci.yml, `make conformance` | adapter, plan and evidence fixtures; strict protojson of the evidence JSON members |

Code generation ([buf.gen.yaml](../buf.gen.yaml),
[buf.gen.connect.yaml](../buf.gen.connect.yaml)) uses Buf managed mode
(`go_package_prefix` = `github.com/dipjyotimetia/typhon/gen/go`) and local
plugins pinned as Go tool dependencies in `go.mod`, so it is reproducible.
The first run fetches the protovalidate module (`buf.lock`) from buf.build.
The Python stubs for the echo sidecar
([buf.gen.python.yaml](../buf.gen.python.yaml)) use pinned BSR remote plugins
and need network access (`make proto-python`).

Adapter authors in other languages generate from
`proto/typhon/adapter/v1/adapter.proto`, which imports nothing. The `.proto`
files carry no `go_package`; with `protoc` pass
`--go_opt=Mtyphon/adapter/v1/adapter.proto=<your import path>`, or import
the generated package (`gen/go/typhon/adapter/v1`) or `pkg/adaptersdk`.

## Conventions

- **Units.** `*_nano` is a duration in nanoseconds; `*_unix_nano` an
  instant in Unix nanoseconds; `*_time_unix_nano` an instant of an event.
  The suffix is `_nano`, not AIP-142's `_nanos`, because `_nano` is already
  in user-visible series names and JSON keys.
- **Well-known types.** `google.protobuf.Timestamp` and `Duration` appear
  only in `typhon.worker.v1`, for wall-clock instants (`*_time`) and
  configured durations; unset means zero, "not set" or "the default", as
  each field says. Measured quantities everywhere, and all times in
  adapter, plan and evidence, stay `int64` nanoseconds.
- **Indexes.** `*_index` and `*_indexes` are 0-based positions in a list;
  `*_id` is an identifier. An index that may be absent is proto3
  `optional`, never a sentinel.
- **Counts** are `*_count`.
- **Enums** are top level, prefixed, with `<ENUM>_UNSPECIFIED = 0` and
  declared at the bottom of the file. UNSPECIFIED is never success:
  `OUTCOME_STATUS_UNSPECIFIED` is an adapter fault and `OPCODE_UNSPECIFIED`
  a plan error. Every value maps to one lowercase token in
  `internal/plantoken` (`OUTCOME_STATUS_OK` is `ok`, `RUN_PHASE_RUNNING` is
  `running`, `COMPARISON_LTE` is `lte`); series names, failure counters,
  CLI output and evidence JSON use the tokens. Open sets
  (`queue_reason`, `error_class`, validity `signal`, phase names) stay
  strings and say so.
- **Requests and responses.** Services end in `Service`; every RPC has its
  own `XxxRequest` and `XxxResponse`, streams included. Failures are
  canonical gRPC/Connect status codes.
- **Validation.** `typhon.worker.v1` carries protovalidate rules that
  mirror a refusal the controller makes anyway, with the same code; a
  Connect interceptor answers `InvalidArgument`. A request the controller
  accepts or answers in-band (an evidence receipt) never breaks a rule.
  Adapter, plan and evidence carry none; the plan loader checks enums
  itself (`plantoken.CheckPlan`).
- **Pagination** follows AIP-158: `page_size` 0 is the default, above the
  maximum is coerced, and `page_token` is an opaque keyset cursor over a
  stable order.

## Deliberate deviations from Buf and Google AIPs

| Guidance | Deviation | Why |
|---|---|---|
| AIP-142 Timestamp/Duration | adapter, plan and evidence use `int64` nanoseconds | adapter frames are on the hot path (Timestamp costs 2.2x codec time and 6 more allocations per operation); plan and evidence need one encoding per value for digests |
| AIP-142 `_nanos` suffix | `_nano` | already in user-visible series names and JSON keys |
| AIP-136 verb + noun | `AdapterService` RPCs are single verbs (`Describe`, `Prepare`, `Execute`, ...) | the service is the noun; these are SPI handler names |
| Buf: avoid streaming | bidi, client and server streams stay | credits, heartbeats and chunked uploads are flow-controlled sessions |
| AIP-121/122/131-135 resources | plain `run_id`, `worker_id`; no `google.api` annotations | not a REST resource API, no transcoding, no googleapis dependency; required/output-only is in comments |
| AIP-131 return the resource | `GetRunResponse` wraps `RunSummary` | Buf's unique-response rule is enforced |
| AIP-193 errors in status | `EvidenceReceipt.accepted` / `rejection_reason` in the response | a refused upload is a final, fenced protocol outcome on the strict path |
| AIP-151 long-running operations | none | `GetRun`, `WatchRun` and `CancelRun` give the same capabilities |
| Structured fields | `Scenario.workload_model`, `Step.kind`, `Threshold.window`, the generator spec in `DataSource.location` stay strings | parsing them is on the measurement path; a follow-up ADR |
| Opaque Go API / editions | proto3 and the Open Struct API | no wire benefit for a rewrite of every struct literal |

## Adding a field

1. Add it with the next free number at the end of the message. Write a
   comment that says what it means, its unit, and what zero or unset means.
2. Use a name and type that follow the conventions above.
3. For a plan field, remember the digest covers it: a plan that sets it
   gets a new digest.
4. Run `make proto` and commit the `.proto` and the generated code
   together; `make proto-lint` and `make proto-check` must pass. Run
   `make proto-python` too when `adapter.proto` changed.
5. Update the spec next to the schema when behaviour is not obvious from
   the comment, and CHANGELOG.md under Unreleased.

Removing, renaming or renumbering anything is a breaking change: follow the
compatibility policy above.
