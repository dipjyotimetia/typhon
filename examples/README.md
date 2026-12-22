# Examples

## Sidecar adapters

[`echo-adapter/`](echo-adapter/) holds the reference echo adapter, one per
language, each serving `typhon.adapter.v1.AdapterService` over gRPC on a
Unix socket ([proto/typhon/adapter/v1](../proto/typhon/adapter/v1/adapter.proto)):

| Language | Path | Notes |
| --- | --- | --- |
| Go | [`echo-adapter/go`](echo-adapter/go/) | A [`pkg/adaptersdk`](../pkg/adaptersdk/doc.go) handler; the conformance suites and engine tests run it |
| Python | [`echo-adapter/python`](echo-adapter/python/README.md) | Stubs from `make proto-python` |

Run the Go one:

```bash
go build -o bin/echo-adapter ./examples/echo-adapter/go
bin/echo-adapter -socket /tmp/typhon-echo.sock
```

For a new Go adapter, start from the Go echo adapter:
[`pkg/adaptersdk`](../pkg/adaptersdk/doc.go) owns credits, sessions,
cancellation, deadlines and stream framing, so a handler only runs one
operation. Check any adapter, in any language, against
the contract with [`pkg/adapterkit`](../pkg/adapterkit/kit.go).

To use an adapter in a run, declare it in the scenario under
`adapters.<name>.sidecar` and pin its binary in `adapters.lock`
([docs/adapters.md](../docs/adapters.md)). A production-ready adapter for
SQL databases (Spanner, PostgreSQL, MySQL and their managed versions) is in
[`extensions/sql-adapter`](../extensions/sql-adapter/README.md).

## Mock server configs

[`mocks/`](mocks/) holds configs for `typhon mock-server --config`:

- [saturation.yaml](mocks/saturation.yaml): workers, a queue and a
  multi-modal latency.
- [realistic.yaml](mocks/realistic.yaml): pauses, warm-up, error kinds and
  bursts, connection limits.
- [realistic-tls.yaml](mocks/realistic-tls.yaml): the same over HTTPS and
  HTTP/2, with response times that grow with load, expiring tokens, a gRPC
  feed, gzip, at-least-once Pub/Sub and workflows that finish.

## Scenarios

`typhon init` writes a starter scenario. The demo stack's mixed-protocol
plans are in [`deploy/demo/plans`](../deploy/demo/plans/), and the
[user guide](../docs/guide.md) has an example for every feature (each one is
compiled by the test suite).
