# Stability

Typhon is at **0.x**. This page says what you can build on today and what
may still change. Anything that changes is listed in
[CHANGELOG.md](CHANGELOG.md).

## Version numbers

Three version numbers appear in Typhon, and they move independently:

- **Product version** (`typhon version`, for example 0.1.0): the release
  of the binary. Releases are listed in [CHANGELOG.md](CHANGELOG.md).
- **Contracts version** ([contracts/VERSION](contracts/VERSION), now
  1.0.0, and `Header.contract_version` in a plan): the version of the
  protobuf contracts under `proto/typhon/*/v1`. Its major version is the
  `v1` in the package names. It is v1 and beta until Typhon 1.0 (see below).
- **`schema_version` in the verdict JSON** that `run` and `report` print
  on stdout: the string `"evidence/v0"`. It names the layout of that small
  JSON document only (exit code, invalid, validity and objective records).
  It is not the evidence contract version, which is `typhon.evidence.v1`.
  `summary.json` has its own `schema_version`, `"summary/v1"`. Parsers
  should check the string they read; it will change only with an upgrade
  note in the changelog.

## Stable within 0.x

A 0.x minor release does not break these without a deprecation period of
at least one minor release and a changelog entry:

| Surface | What is promised |
| --- | --- |
| Scenario YAML | Fields documented in [docs/guide.md](docs/guide.md) keep their meaning. New fields are optional. The JSON Schema is [contracts/schemas/scenario.schema.json](contracts/schemas/scenario.schema.json). |
| Exit codes | 0 pass, 1 objective failure, 2 invalid run, 3 tool error (a failed setup or teardown hook counts as one). |
| `summary.json` | `schema_version` is checked; existing keys keep their meaning. |
| CLI | The commands under *Write and run a test*, *Results* and *Distributed runs* in `typhon --help`, and their documented flags, except those marked experimental. |

## Beta contracts

The protobuf contracts are at v1 and beta until Typhon 1.0. A 0.x minor
release may break them without a deprecation period, but never silently:
the change carries an upgrade note in the changelog, and a break of the
plan or adapter contract also needs an ADR in [docs/adr](docs/adr). From
1.0 they change only by adding fields.

| Surface | What is promised |
| --- | --- |
| Plan contract | `typhon.plan.v1`. A break changes every plan digest, so plans are recompiled. A given release compiles the same plan to the same digest. |
| Adapter contract | `typhon.adapter.v1`. A break means sidecars are regenerated and rebuilt; from 1.0, sidecars built then keep working. |

## Experimental

These work and are tested, but their flags, files or output may change in
a minor release:

- Commands and flags marked *experimental* in `--help`: `capacity`,
  `collect`, `mcp`, `provision --strict` and the strict Kubernetes profile.
- The JMeter, k6 and Vegeta importers (HAR, Postman and OpenAPI are
  stable).
- The Go packages under `pkg/` (`adaptersdk`, `adapterkit`, `plan`,
  `sqladapter`): their APIs follow semantic import versioning only from 1.0.
- The worker wire contract (`typhon.worker.v1`): a fleet runs one Typhon
  release, and RegisterWorker refuses a worker of another version.
- The evidence bundle layout (`typhon.evidence.v1`): `typhon report` reads
  bundles of contract 1.x; bundles written before v1 need the release that
  wrote them.
- The Prometheus metric names and the Grafana dashboard.

## Internal

Everything under `internal/`, hidden commands (`correlator`,
`demo-server`) and the reference server's echo contract
(`typhon.refserver.v1`) can change at any time.
