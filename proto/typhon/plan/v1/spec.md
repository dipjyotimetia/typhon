# Plan contract v1: canonical form, digest and conventions

**Contract version:** `1.0.0` (`contracts/VERSION`). Schema:
`proto/typhon/plan/v1/plan.proto`, package `typhon.plan.v1`.

## Version check

`Plan.header` keeps field number 1 and `Header.contract_version` keeps field
number 1, so a plan file of any contract version is recognised from its
header alone. The engine refuses a plan whose `contract_version` major is not
`1`, an empty version included: "plan contract X is not supported (want
1.x); recompile the scenario".

## Canonical JSON

When a plan is serialised to JSON for interchange or hashing, producers MUST:

1. Emit object fields in **protobuf field number order** (as listed in `plan.proto`), including repeated fields in array order.
2. **Reject unknown fields** on decode; forward-incompatible extensions require a contract version bump.
3. **Normalise numbers**: integers without unnecessary leading zeros; floating-point values in shortest decimal form that round-trips; no `NaN` or `Infinity`.
4. Use UTF-8 for strings; no BOM.

Binary on the wire remains protobuf; canonical JSON is for human review, fixtures, and cross-language digest parity tests.

## Content digest

`Header.content_digest` is **SHA-256** over the deterministic **protobuf** encoding of the full `Plan` message with `header.content_digest` cleared to empty bytes.

1. Clone the plan; set `header.content_digest = ""` (empty).
2. Encode with protobuf (field order and defaults per proto3).
3. `content_digest = SHA256(encoded_bytes)`.

Verifiers MUST recompute and compare before executing a plan. Deterministic
marshalling is defined by the Go encoder; it is not a cross-language
canonical form, so digest parity is defined by the Go implementation.

## Indexes

Fields named `*_index` or `*_indexes` point into a `Plan` list and are
0-based. `Step.metric_index`, `Step.expression_index` and
`Step.key_expression_index` are proto3 `optional`: unset means "none".
`Threshold.metric_index` and `SourceMapEntry.step_index` are plain 0-based
indexes.

## Enums and UNSPECIFIED

Every enum has a zero value `<ENUM>_UNSPECIFIED`.

- `OPCODE_UNSPECIFIED` is a plan error: the plan loader refuses it and the
  interpreter fails the journey; it never runs as `OPCODE_OP`.
- `SELECTION_MODE_UNSPECIFIED` and `PARTITION_RULE_UNSPECIFIED` mean the
  engine default (cycle and shard).
- For every other enum, UNSPECIFIED means "not set"; the compiler always
  writes a value.

Each enum value maps to one lowercase token (for example
`MEASURE_ARRIVAL_LATENCY` is `latency_nano`, `COMPARISON_LTE` is `lte`). The
engine, series keys, counters and evidence JSON use the tokens, so they do
not depend on enum names. The table lives in `internal/plantoken`.

## Hard end

`Header.hard_end_offset_nano` is the hard end as a duration from the run's
start; the compiler writes it. `Header.hard_end_unix_nano` is an absolute
Unix-nanosecond deadline that the compiler never writes; when non-zero it
wins, and the run has no graceful stop.

## Hooks and allowed hosts

`Plan.hooks` (setup, teardown and session-init commands) and
`Plan.allowed_hosts` are their own lists, in YAML order. `Plan.data_sources`
holds only row sources (CSV, JSONL, generator).
