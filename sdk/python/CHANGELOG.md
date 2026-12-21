# Changelog: typhon-sdk (Python)

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versions follow [semantic versioning](https://semver.org/). Until Typhon 1.0
the SDK is beta, like the contracts it implements.

## Unreleased

## [0.1.0]

### Added

- `typhon_sdk.adapter`: serve a sidecar adapter (contract
  typhon.adapter.v1) with `run`, `serve` or `add_to_server`, from an
  `Adapter` subclass or an `AdapterBuilder`. Credits, cancel, deadlines,
  stats, sessions and outcome statuses follow `pkg/adaptersdk`.
- `typhon_sdk.client`: `TyphonClient` and `AsyncTyphonClient` (`create_run`, `get_run`, `list_runs`,
  `cancel_run`, `watch_run`, `wait_for_run`) and the `RunRequest` builder for a
  multi-run controller.
- `typhon_sdk.proto`: generated code of the adapter, worker, plan and
  evidence v1 contracts.
