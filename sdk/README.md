# Typhon SDKs

| SDK | Package | Source | Adapter (typhon.adapter.v1) | Run client (controller serve) |
| --- | --- | --- | --- | --- |
| TypeScript / JavaScript | [`typhon-sdk` on npm](https://www.npmjs.com/package/typhon-sdk) | [typescript/](typescript) | `typhon-sdk/adapter` | `typhon-sdk/client` |
| Python | [`typhon-sdk` on PyPI](https://pypi.org/project/typhon-sdk/) | [python/](python) | `typhon_sdk.adapter` | `typhon_sdk.client` |
| Go | this module | [pkg/adaptersdk](../pkg/adaptersdk), [pkg/plan](../pkg/plan) | `adaptersdk.Serve` | the `typhon controller` commands |

Each SDK lets you:

- **write a sidecar adapter** for a protocol, database or cloud SDK the
  engine does not run itself. The SDK owns the gRPC stream, credits,
  cancellation, deadlines, stats and sessions, following the Go SDK rule
  for rule, so an adapter reports the same numbers in every language;
- **drive runs on a multi-run controller**: submit a plan, watch it, wait
  for its verdict, list and cancel runs;
- **use the generated code** of every v1 contract (adapter, worker, plan,
  evidence).

The engine itself, the scenario language and the reports are the `typhon`
binary's: the SDKs do not run load.

## How they are checked

- Unit tests per SDK (credits, refunds, cancel, deadlines, outcome
  statuses, request building), lint and strict types: `make sdk-test`.
- Each SDK's echo adapter ([typescript](typescript/examples/echo-adapter.ts),
  [python](python/examples/echo_adapter.py)) is certified by the Go
  conformance host and `pkg/adapterkit`, then driven by `typhon run`:
  `make sdk-e2e` ([scripts/e2e.sh](scripts/e2e.sh)).
- The checked-in generated code matches the protos: `make sdk-proto-check`.

CI runs all three in [.github/workflows/sdk.yml](../.github/workflows/sdk.yml).

## Versions

The SDKs are versioned apart from the `typhon` binary and from each other,
and released from tags `sdk-ts-v<version>` and `sdk-py-v<version>`
([RELEASING.md](RELEASING.md)). What ties them to a Typhon release is the
contract: each SDK implements contract 1.x (`CONTRACT_VERSION`), and the
engine refuses an adapter whose contract major differs. Until Typhon 1.0
the contracts are beta, and so are the SDKs.
