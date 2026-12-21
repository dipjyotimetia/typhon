# typhon-sdk for Python

The Python SDK for [Typhon](https://github.com/dipjyotimetia/typhon), the
load and journey testing tool. It does two things:

- **Adapters** (`typhon_sdk.adapter`): write a sidecar adapter for any
  protocol or cloud SDK the engine does not run itself, in Python. The
  engine starts it, routes the plan's operations to it, and measures each
  one the way it measures HTTP.
- **Run client** (`typhon_sdk.client`): submit, watch and cancel runs on a
  multi-run controller (`typhon controller serve`) from a script, a CI step
  or a platform service. Blocking (`TyphonClient`) and asyncio
  (`AsyncTyphonClient`).

`typhon_sdk.proto` has the generated code of every Typhon v1 contract
(adapter, worker, plan, evidence).

Python 3.10 or later, on Linux or macOS (adapters serve on a Unix socket).
Contract version 1.x (`typhon_sdk.CONTRACT_VERSION`); the package is beta
until Typhon 1.0, as the contracts are. Typed (`py.typed`).

```sh
pip install typhon-sdk
```

## Write an adapter

```python
import httpx

from typhon_sdk.adapter import AdapterBuilder, Operation, OperationContext, Outcome, OutcomeError, encode_json, run

kv = AdapterBuilder("kv")
client: httpx.AsyncClient


@kv.prepare
async def prepare(request):
    global client
    if "url" not in request.config:
        raise ValueError("option url is required")  # the run stops: prepare: option url is required
    client = httpx.AsyncClient(base_url=request.config["url"])


@kv.kind("get")
async def get(op: Operation, ctx: OperationContext) -> Outcome:
    res = await client.get(f"/kv/{ctx.json()['key']}")
    if res.status_code >= 400:
        raise OutcomeError(f"HTTP {res.status_code}", error_class="http_status", native_code=res.status_code)
    return Outcome(captures_json=encode_json({"value": res.text}), native_code=res.status_code)


if __name__ == "__main__":
    run(kv.build())  # serves on the -socket path the engine passes
```

Declare it in the scenario and use its kinds:

```yaml
adapters:
  kv:
    sidecar: {command: [./bin/kv-adapter]}   # or {socket: /run/kv.sock} for one you start yourself
    kinds: [get]
    options: {url: "http://kv.internal:8080"}
scenarios:
  - name: read
    workload: constant:200/s
    steps:
      - {name: get, op: kv, kind: get, payload: {key: user-1}}
```

What the SDK does for you, following the Go SDK (`pkg/adaptersdk`) so
every language reports the same numbers (the differences are listed at
the end):

- **Credits.** At most as many operations run at once as the host has
  granted credits; the rest wait in order.
- **Cancel and deadlines.** When the host cancels an operation, or one
  second after its deadline, the task running your `async def` handler is
  cancelled (`asyncio.CancelledError` at its next `await`). A queued
  operation already past its deadline is answered `TIMEOUT` without
  running. A plain `def` handler (or builder kind) runs on a worker thread,
  which cannot be interrupted: check `ctx.cancelled` (a bool) or call
  `ctx.raise_if_cancelled()` between steps, and use `ctx.wait(seconds)`
  instead of `time.sleep`. Each Execute stream has its own pool of up to
  `max_threads` (default 1024, a `serve` argument) threads, and the
  dispatch stamp is taken on the thread, so waiting for one is not
  latency. The outcome is sent once the handler returns, so one that
  ignores cancellation keeps its credit until the work ends, and what it
  returns is reported as returned.
- **Statuses.** Returning an `Outcome` (or `None`) is `OK`. Raising is
  `ERROR`, `TimeoutError` is `TIMEOUT`, a cancellation is `CANCELLED` (or
  `TIMEOUT` when the deadline caused it; raise `OperationCancelled` to
  answer `CANCELLED` yourself), and an `OutcomeError` carries its
  own status (`OUTCOME_STATUS_REJECTED`, say), error class and native
  code. An operation of a kind the adapter lacks is `REJECTED` with class
  `unknown_kind`.
- **Timing.** Dispatch, first-byte and complete stamps are filled in from a
  monotonic clock when you leave them unset; set
  `first_byte_time_unix_nano` (with `typhon_sdk.clock.mono_nano()`) and
  `phases_nano` when you can measure them, and `bytes_sent` /
  `bytes_received`.
- **The rest.** Stats every second, session pings, `prepare` errors as
  `FAILED_PRECONDITION`, `shutdown` once, and a clean stop on SIGINT and
  SIGTERM.

Where Python differs from Go: returning `None` is `OK` (Go answers a nil
outcome with `ERROR`), and every `TimeoutError` is `TIMEOUT`, including a
socket or `asyncio.timeout` your handler raises (Go maps only a context
deadline).

For more control subclass `Adapter` (override `describe` and `execute`;
`validate`, `prepare`, `open_session`, `close_session`, `subscribe` and
`shutdown` have defaults), and use `add_to_server` to register it on a
`grpc.aio` server of your own.

**Pinning.** A `command:` sidecar runs with the run's secrets, so the engine
runs it only when the program is pinned in `adapters.lock`
(`typhon adapters add`). The pin covers the program, not a script it loads:
pinning `python3` does not pin your code. Build a single executable
(PyInstaller, Nuitka, or a `uv`-built zipapp with a pinned interpreter) and
pin that, or start the adapter yourself and declare it with `socket:`. A
`--lab` run allows an unpinned one, with a warning.

## Drive runs on a controller

```python
import os
import sys

from typhon_sdk.client import RunRequest, TyphonClient, phase_name

request = (
    RunRequest.from_files(["plans/checkout.yaml", "plans/users.csv"])
    .workers(4)
    .min_workers(3)
    .team("payments")
    .register_timeout("2m")
)
with TyphonClient("typhon.internal:9090", token=os.environ["TYPHON_ADMIN_TOKEN"], tls=True) as typhon:
    run = typhon.create_run(request)  # start 4 workers with run.join_token
    for status in typhon.with_token(run.viewer_token).watch_run(run.run_id):
        print(phase_name(status.phase), status.fleet.request_count)
        if status.HasField("exit_code"):
            break
    done = typhon.with_token(run.operator_token).wait_for_run(run.run_id)
sys.exit(done.exit_code)  # 0 pass, 1 an objective failed, 2 invalid, 3 error
```

`create_run`, `get_run`, `list_runs` (follows the pages), `cancel_run`,
`watch_run` and `wait_for_run` wrap the controller's `RunAdminService` and
`WatchRun`; `client.admin` and `client.control` are the generated stubs for
anything else. Errors are `grpc.RpcError`s (`grpc.aio.AioRpcError` from the
async client): `RESOURCE_EXHAUSTED` when the controller is full,
`NOT_FOUND` for an unknown run. TLS and mutual TLS:
`tls=TLS(ca=..., cert=..., key=..., server_name=...)`.

The generated modules live under `typhon_sdk._proto`, so the package does
not claim the top-level `typhon` or `buf` import names. They register
`buf/validate/validate.proto` in protobuf's default descriptor pool; an
application that also loads a different build of that file (another
package's generated protovalidate code) can see a duplicate-file error.

## Develop

```sh
uv sync
uv run ruff check . && uv run mypy && uv run pytest
make sdk-proto           # from the repository root, after a .proto change
bash ../scripts/e2e.sh python   # the echo example against the real engine
```

Releases: see [RELEASING.md](../RELEASING.md).
