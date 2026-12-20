# refserver — ground-truth latency target

HTTP and gRPC echo server with a **control API** for scripted service times, stalls, errors, slow bodies, and connection resets. Every handled request appends a ground-truth `service_time_ns` row (handler work excluding client read wait where practical).

## Run

```bash
go build -o bin/refserver ./cmd/refserver
bin/refserver -http :8088 -grpc :9088 -truth-log /tmp/refserver-truth.jsonl
```

| Flag | Default | Purpose |
| --- | --- | --- |
| `-http` | `127.0.0.1:8088` | HTTP + control |
| `-grpc` | `127.0.0.1:9088` | gRPC Echo |
| `-truth-log` | (empty) | Optional JSONL append log |

## Control API

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/control/health` | Liveness |
| POST | `/control/script` | JSON behaviour profile |
| GET | `/control/truth?limit=N` | The newest N ground-truth records, oldest first |

Each truth record carries `seq` (1, 2, 3, ... in append order; it keeps
growing after the 10,000-record ring wraps, so take new records by `seq`,
not by position), `service_time_ns` (the scripted work, without queueing),
`queue_ns` (the wait for a worker when `concurrency` is set),
`sojourn_ns` (handler entry to the response written) and `rejected`
(turned away by the `concurrency` limit, never served: its
`service_time_ns` is 0, so leave rejected records out of service-time
percentiles; their `queue_ns` and `sojourn_ns` are real) and `cancelled`
(the client went away while the request queued or was served: no answer,
no service time; recorded so the server's count agrees with the
client's). The
`-truth-log` file is written through a buffer, flushed at least every
100 ms, on each `/control/truth` query and on shutdown.

### Script JSON (examples)

Fixed latency:

```json
{"latency":{"kind":"fixed","fixed_ns":5000000},"rand_seed":42,"error_rate":0}
```

Bimodal:

```json
{"latency":{"kind":"bimodal","low_ns":2000000,"high_ns":20000000,"high_weight":0.1},"rand_seed":1}
```

Heavy-tailed:

```json
{"latency":{"kind":"heavy_tailed","median_ns":5000000,"sigma":0.9},"rand_seed":2}
```

Stall all handlers for 500ms from apply time:

```json
{"latency":{"kind":"fixed","fixed_ns":1000000},"stall_for":"500ms"}
```

`fixed_ns: 0` means no sleep at all (a zero-latency baseline); left out,
the fixed kind sleeps 1 ms.

A server with finite capacity: 4 requests in service at once, 16 more
waiting, the rest rejected with a 429 (gRPC: `RESOURCE_EXHAUSTED`). Off
unless `concurrency` is set:

```json
{"latency":{"kind":"fixed","fixed_ns":20000000},"concurrency":4,"queue_limit":16,"overflow_status":429}
```

Slow response body:

```json
{"slow_body":{"enabled":true,"body_bytes":65536,"bytes_per_sec":32768}}
```

## Data plane

| Method | Path | gRPC |
| --- | --- | --- |
| GET/POST | `/http/echo` | `/typhon.refserver.v1.EchoService/Echo` (`proto/typhon/refserver/v1/echo.proto`) |

Errors: HTTP 500 / gRPC `Internal` at `error_rate`. `reset_connection: true` closes the HTTP connection via hijack.

## Contract and code

The gRPC echo contract, `typhon.refserver.v1.EchoService` (method path
`/typhon.refserver.v1.EchoService/Echo`), lives with the other contracts in
[`proto/typhon/refserver/v1/echo.proto`](../../proto/typhon/refserver/v1/echo.proto).
Its generated Go package is `gen/go/typhon/refserver/v1` (`refserverv1`);
`internal/refserver` and `internal/mockserver` import it.

- The server code is `internal/refserver`. This folder holds only its `main`.
- `typhon demo-server` serves the same server from the main binary.
- The design history is in [SPEC-06](../../docs/specs/SPEC-06.md).

## Accuracy harness

See `bench/accuracy/` — compares open-loop generator percentiles to `/control/truth` plus a measured network baseline.