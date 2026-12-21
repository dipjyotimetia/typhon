# typhon-sdk for TypeScript

The TypeScript and JavaScript SDK for [Typhon](https://github.com/dipjyotimetia/typhon),
the load and journey testing tool. It does two things:

- **Adapters** (`typhon-sdk/adapter`): write a sidecar adapter for any
  protocol or cloud SDK the engine does not run itself, in TypeScript. The
  engine starts it, routes the plan's operations to it, and measures each
  one the way it measures HTTP.
- **Run client** (`typhon-sdk/client`): submit, watch and cancel runs on a
  multi-run controller (`typhon controller serve`) from a script, a CI
  step or a platform service.

`typhon-sdk/proto` has the generated code of every Typhon v1 contract
(adapter, worker, plan, evidence), built with
[protobuf-es](https://github.com/bufbuild/protobuf-es).

Node.js 22.12 or later. ESM only (`require()` of it works too). Contract version 1.x (`CONTRACT_VERSION`); the package is beta
until Typhon 1.0, as the contracts are.

```sh
npm install typhon-sdk
```

## Write an adapter

```ts
import { AdapterBuilder, encodeJson, OutcomeError, serve } from "typhon-sdk/adapter";

let base = "";
const kv = new AdapterBuilder("kv")
  .kind("get", async (op, ctx) => {
    const { key } = ctx.json<{ key: string }>();
    const res = await fetch(`${base}/kv/${key}`, { signal: ctx.signal });
    if (!res.ok) {
      throw new OutcomeError(`HTTP ${res.status}`, { errorClass: "http_status", nativeCode: res.status });
    }
    return { capturesJson: encodeJson({ value: await res.text() }), nativeCode: res.status };
  })
  .prepare(({ config }) => {
    base = config.url ?? "";
    if (base === "") throw new Error("option url is required"); // the run stops: prepare: option url is required
  })
  .build();

await serve(kv); // on the -socket path the engine passes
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
- **Cancel and deadlines.** `ctx.signal` aborts when the host cancels the
  operation (reason `AbortError`) or one second after its deadline
  (`TimeoutError`). Pass it to `fetch` or your client's call. A queued
  operation already past its deadline is answered `TIMEOUT` without
  running. The outcome is sent once `execute` returns, so a handler that
  ignores the signal keeps its credit until the work ends.
- **Statuses.** Returning (or returning nothing) is `OK`. Throwing is
  `ERROR`, `AbortError` is `CANCELLED`, `TimeoutError` is `TIMEOUT` (and
  any error thrown once `ctx.signal` has aborted takes the signal's
  reason, so a client's own cancel error counts too), and an
  `OutcomeError` carries its own status (`REJECTED`, say), error class and
  native code. An operation of a kind the adapter lacks is `REJECTED`
  with class `unknown_kind`.
- **Timing.** Dispatch, first-byte and complete stamps are filled in from
  a monotonic clock when you leave them unset; set
  `firstByteTimeUnixNano` (with `monoNano()`) and `phasesNano` when you can
  measure them, and `bytesSent` / `bytesReceived`.
- **The rest.** Stats every second, session pings, `Prepare` errors as
  `FAILED_PRECONDITION`, `Shutdown` once, and a clean stop on SIGINT and
  SIGTERM.

Where TypeScript differs from Go: returning nothing is `OK` (Go answers a
nil outcome with `ERROR`), and a result that is not an outcome object, or
does not serialize, is `ERROR` for that operation alone.

For more control implement `AdapterHandler` yourself (`describe`,
`execute`, and optionally `validate`, `prepare`, `openSession`,
`closeSession`, `subscribe`, `shutdown`), and use `createAdapterRoutes` to
mount it on an HTTP/2 server of your own.

**Pinning.** A `command:` sidecar runs with the run's secrets, so the
engine runs it only when the program is pinned in `adapters.lock`
(`typhon adapters add`). The pin covers the program, not a script it
loads: pinning `node` does not pin your code. Build a single executable
(Node's single executable applications, `bun build --compile`, or
`deno compile`) and pin that, or start the adapter yourself and declare it
with `socket:`. A `--lab` run allows an unpinned one, with a warning.

## Drive runs on a controller

```ts
import { phaseName, RunRequest, TyphonClient } from "typhon-sdk/client";

const typhon = new TyphonClient({ controller: "https://typhon.internal:9090", token: process.env.TYPHON_ADMIN_TOKEN });

const request = (await RunRequest.fromFiles(["plans/checkout.yaml", "plans/users.csv"]))
  .workers(4)
  .minWorkers(3)
  .team("payments")
  .registerTimeout("2m");
const run = await typhon.createRun(request); // start 4 workers with run.joinToken

for await (const status of typhon.withToken(run.viewerToken).watchRun(run.runId)) {
  console.log(phaseName(status.phase), status.fleet?.requestCount);
  if (status.exitCode !== undefined) break;
}
const done = await typhon.withToken(run.operatorToken).waitForRun(run.runId);
process.exit(done.exitCode ?? 3); // 0 pass, 1 an objective failed, 2 invalid, 3 error
```

`createRun`, `getRun`, `listRuns` (follows the pages), `cancelRun`,
`watchRun` and `waitForRun` wrap the controller's `RunAdminService` and
`WatchRun`; `client.admin` and `client.control` are the generated clients
for anything else. Errors are `ConnectError`s from `@connectrpc/connect`
(`code` is `Code.ResourceExhausted` when the controller is full,
`Code.NotFound` for an unknown run). TLS and mutual TLS:
`tls: { ca, cert, key, serverName }`.

## Develop

```sh
npm ci
npm run check            # typecheck, lint, unit tests, build, publint
make sdk-proto           # from the repository root, after a .proto change
bash ../scripts/e2e.sh typescript   # the echo example against the real engine
```

Releases: see [RELEASING.md](../RELEASING.md).
