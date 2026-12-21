# Changelog: typhon-sdk (TypeScript)

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versions follow [semantic versioning](https://semver.org/). Until Typhon 1.0
the SDK is beta, like the contracts it implements.

## Unreleased

## [0.1.0]

### Added

- `typhon-sdk/adapter`: serve a sidecar adapter (contract
  typhon.adapter.v1) with `serve` or `createAdapterRoutes`, from an
  `AdapterHandler` or an `AdapterBuilder`. Credits, cancel, deadlines,
  stats, sessions and outcome statuses follow `pkg/adaptersdk`.
- `typhon-sdk/client`: `TyphonClient` (`createRun`, `getRun`, `listRuns`,
  `cancelRun`, `watchRun`, `waitForRun`) and the `RunRequest` builder for a
  multi-run controller.
- `typhon-sdk/proto`: generated code of the adapter, worker, plan and
  evidence v1 contracts.
