# Typhon user guide

This guide covers installing Typhon, writing a scenario, choosing a load
model, reading the verdict, and running distributed. For internals see
[architecture.md](architecture.md).

Contents:

- [Install](#install) and [Try it locally](#try-it-locally)
- [A first scenario](#a-first-scenario): [requests with headers and bodies](#requests-with-headers-and-bodies), [secrets](#secrets)
- [Journey flow, data and checks](#journey-flow-data-and-checks)
- [Other protocols](#other-protocols): [your own adapters](#your-own-adapters-databases-cloud-sdks-any-protocol), [adapter options and TLS](#adapter-options-and-tls)
- [Load models](#load-models): [concurrency](#concurrency), [data partitioning](#data-partitioning), [live metrics](#live-metrics), [arrival cap](#arrival-cap)
- [Verdicts and exit codes](#verdicts-and-exit-codes): [SLOs](#slos-error-budgets-and-burn-rate), [failures and checks](#failures-and-checks-in-the-summary), [run options](#run-options), [lab mode](#lab-mode---lab)
- [Distributed runs](#distributed-runs): [one command](#on-one-machine-or-a-few-in-one-command), [controller and workers](#controller-and-workers), [lost workers](#lost-workers-quorum-and-spares), [`controller serve`](#many-runs-on-one-controller-controller-serve)
- [Running at enterprise scale](#running-at-enterprise-scale)
- [Capacity search](#capacity-search), [other commands](#other-commands), [environment variables](#environment-variables), [GitHub Actions](#github-actions)
- [Building plans in Go](#building-plans-in-go), [SDKs for TypeScript and Python](#sdks-for-typescript-and-python)
- [Coming from other tools](#coming-from-other-tools)

## Install

Every release ships the same `typhon` for Linux, macOS and Windows on
amd64 and arm64. Pick one way:

| Way | Command | Gets you |
| --- | --- | --- |
| Homebrew (macOS, Linux) | `brew install --cask dipjyotimetia/tap/typhon` | The binary, man pages and bash, zsh and fish completions. |
| Install script (Linux, macOS) | `curl -fsSL https://raw.githubusercontent.com/dipjyotimetia/typhon/main/scripts/install.sh \| sh` | The binary in `/usr/local/bin` (`--dir` for another), after checking its SHA-256 and, with cosign installed, the signature. |
| Debian, Ubuntu | `sudo apt install ./typhon_<version>_amd64.deb` | The binary, man pages and completions. `.rpm` and `.apk` packages are on the release too. |
| Scoop (Windows) | `scoop bucket add typhon https://github.com/dipjyotimetia/scoop-bucket` then `scoop install typhon` | The binary. |
| Archive | Download `typhon_<version>_<os>_<arch>.tar.gz` (`.zip` on Windows) from [Releases](https://github.com/dipjyotimetia/typhon/releases) | The binary, `man/` and `completions/`. |
| Container | `docker run --rm ghcr.io/dipjyotimetia/typhon:<tag> version` | A distroless image running as nonroot. |
| Go | `go install github.com/dipjyotimetia/typhon/cmd/typhon@latest` | A build from source with Go 1.27.5 or newer. No man pages or completions. |

The install script takes `--version v0.2.0` for a given release and
`--require-signature` to refuse to install unless cosign verified the
signature. The sidecar adapters that are not in the core binary
(`typhon-kafka`, `typhon-pubsub`, `typhon-temporal`) are in the
`typhon-adapters_<version>_<os>_<arch>.tar.gz` archives, for Linux and
macOS; pin them with `typhon adapters add --lock`.

Check what you have with `typhon version`. A release binary, the image and
`go install` of the same tag all report the same version, so a controller
and workers installed different ways can share a run:

```console
$ typhon version
typhon 0.2.0 (abc1234, 2026-12-21T10:00:00Z) linux/amd64 go1.27.5
$ typhon version --short
0.2.0
$ typhon version --json
```

### Verify a download

`checksums.txt` lists the SHA-256 of every archive, package and SBOM of a
release, and `checksums.txt.sigstore.json` is a keyless
[Sigstore](https://www.sigstore.dev/) signature over it, made by the
release workflow. Check both, then the archive:

```bash
tag=v0.2.0
cosign verify-blob --bundle checksums.txt.sigstore.json \
  --certificate-identity "https://github.com/dipjyotimetia/typhon/.github/workflows/release.yml@refs/tags/$tag" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com checksums.txt
sha256sum --ignore-missing -c checksums.txt
gh attestation verify typhon_${tag#v}_linux_amd64.tar.gz --repo dipjyotimetia/typhon
```

Each archive also has an SPDX SBOM (`<archive>.spdx.sbom.json`). The image
is signed on its digest: `cosign verify ghcr.io/dipjyotimetia/typhon@sha256:...`
with the same identity and issuer.

### Shell completion

The archives and packages carry completion scripts; Homebrew and the
packages install them. Otherwise generate one from the binary:

```bash
typhon completion bash > /etc/bash_completion.d/typhon   # or ~/.local/share/bash-completion/completions/typhon
typhon completion zsh > "${fpath[1]}/_typhon"
typhon completion fish > ~/.config/fish/completions/typhon.fish
typhon completion powershell >> $PROFILE
```

### Build from source

Build from a checked-out revision with the version declared in [go.mod](../go.mod):

```bash
git clone https://github.com/dipjyotimetia/typhon.git
cd typhon
go build -o ./typhon ./cmd/typhon
./typhon version
```

A build in a clone reports the pseudo-version Go stamps from git, which
names the commit (with `+dirty` for local changes); `go run` and a
`docker build` without build arguments report `dev`. The
local lab needs no registry image or release archive. Put the compiled
binary on your PATH (or use its full path) for the `typhon` commands below.

## Try it locally

`typhon mock-server` is a local system under test: a small shop over
several protocols with configured latency and error rates. It serves an
HTTP API (login, products, cart, checkout) and a WebSocket chat on port
8080, gRPC unary and bidi echo and a server-streaming feed on 50051, the
Pub/Sub REST API on 8085 and the Temporal HTTP API on 7243, on all
interfaces. `--http`, `--grpc`, `--pubsub` and `--temporal` change an
address; an empty one turns that protocol off. `--https ADDR` also serves
the shop over TLS with HTTP/2 (off by default, see
[HTTPS, HTTP/2 and gRPC over TLS](#https-http2-and-grpc-over-tls)). `--config FILE` (YAML or JSON) changes each endpoint's
latency and error rate over the defaults that `--print-config` prints.

Latency is `fixed`, `uniform` (min..max), `lognormal` (median and p99) or
`mixture`: a weighted list of the others, for a service with a fast path
and a slow one. Each endpoint draws from its own stream of the config's
seed, so one endpoint's sequence does not depend on traffic to the others.
By default the mock serves every request at once. `capacity` gives an
endpoint a finite number of workers, so a ramp finds a knee:

<!-- fragment -->
```yaml
endpoints:
  http.product:
    latency:
      kind: mixture
      components:
        - {weight: 0.95, latency: {kind: lognormal, median: 20ms, p99: 60ms}}
        - {weight: 0.05, latency: {kind: fixed, fixed: 800ms}}
    # 8 requests in service at once, 64 more wait (at most 1s), the rest
    # get a 503 at once.
    capacity: {workers: 8, queue: 64, overflowStatus: 503, queueTimeout: 1s}
```

A real service also slows down as it gets busier, well before it turns
requests away: `contention` stretches each service time by
`1 + factor x u^exponent`, where `u` is the share of the workers busy
(this request included) when the request gets one. With factor 1 and
exponent 2 a request takes 25% longer at half the workers, 64% at 80% and
twice as long with all of them busy, so latency bends before the knee.
`factor` is 0 to 1000 and `exponent` 1 to 16.

<!-- fragment -->
```yaml
endpoints:
  http.product:
    capacity: {workers: 16, queue: 64, queueTimeout: 1s, contention: {factor: 1, exponent: 2}}
```

`/mock/stats` reports, per endpoint, the service time of the requests it
served (the top-level percentiles and mean; time waiting for a worker is
not in it, nor are rejected requests, which were never served), `queue`
(the wait for a worker), `total` (handler entry to the response written;
both over every request, rejected ones included), `rejected` (requests
the capacity turned away; they count in `count` and as errors too) and
`cancelled` (requests whose client went away before the answer, while
queued or served; also in `count` and errors, not in service time).
`/metrics` has `outcome="rejected"`, `outcome="cancelled"` and
`typhon_mock_queue_seconds_total`;
`typhon_mock_service_seconds` counts served requests only.
With a capacity on, a client's latency follows `total`, so
`typhon mock-server verify` compares an endpoint that made requests wait
for a worker, or turned them away, with its `total` time instead of its
service time (the row says so), and every other endpoint with its service
time. [examples/mocks/saturation.yaml](../examples/mocks/saturation.yaml)
and [examples/scenarios/saturation.yaml](../examples/scenarios/saturation.yaml)
ramp past such a service's knee.

### Make the mock realistic

A production service does more than take a drawn time per request: it
pauses, starts cold, fails in several ways and in bursts, sends payloads
of very different sizes, and closes connections. The sections below add
that. Each is off unless the config has it, so a config without them
behaves as before; [examples/mocks/realistic.yaml](../examples/mocks/realistic.yaml)
turns them all on.

<!-- fragment -->
```yaml
# Process-wide stalls (GC, a noisy neighbour): every 12s, give or take 4s,
# the server stops for a drawn time. A request that starts or would end
# inside a pause waits for it to end.
pauses: {every: 12s, jitter: 4s, duration: {kind: lognormal, median: 40ms, p99: 250ms}}
# Service time x3 at start, falling linearly to x1 over 30s.
warmup: {duration: 30s, factor: 3}
# Product descriptions: lognormal length in bytes, a pure function of the
# seed and the product id. A page of 20 is then 3-40 KB.
payload: {descriptionMedian: 180, descriptionP99: 2500}
# The shop listener (--http): close connections idle 5s, answer every
# 100th request on a connection with Connection: close, accept at most
# 2000 connections (more are closed at once). gzip compresses an answer
# of at least minBytes for a client that sends Accept-Encoding: gzip.
http: {idleTimeout: 5s, maxRequestsPerConn: 100, maxConns: 2000, gzip: {minBytes: 1024, level: 5}}
# gRPC transport limits: streams per connection, GOAWAY after a
# connection's age, the shortest keep-alive ping interval allowed.
grpc: {maxConcurrentStreams: 100, maxConnectionAge: 30s, maxConnectionAgeGrace: 5s, keepaliveMinTime: 10s}
# WebSocket sessions: server pings (no pong in time closes 1001), close
# 1001 after 60s without a client message, close 1012 after a drawn
# lifetime, push other users' messages ({"type":"msg",...}, 200 bytes)
# every 2-8s, and answer an upgrade past 10000 sessions with 503. A client
# that does not read fills its session's queue of 16 and is closed 1008.
ws:
  pingInterval: 10s
  idleTimeout: 60s
  maxSession: {kind: lognormal, median: 120s, p99: 300s}
  push: {every: {kind: uniform, min: 2s, max: 8s}, size: 200}
  maxConns: 10000
endpoints:
  http.checkout:
    # Several error kinds, each at its own rate, instead of errorRate.
    errors:
      - {rate: 0.006, kind: status, status: 503}
      - {rate: 0.004, kind: status, status: 429, retryAfter: 1s}
      - {rate: 0.002, kind: status, status: 504, after: 3s}   # a slow failure
      - {rate: 0.001, kind: reset}                            # TCP RST, no answer
      - {rate: 0.0005, kind: hang, for: 10s}                  # hold, then close
      - {rate: 0.0005, kind: truncate}                        # half the body, then close
    # Every 90s (give or take 20s), the rates x30 for 4s.
    burst: {every: 90s, jitter: 20s, duration: 4s, factor: 30}
```

Error kinds by endpoint: HTTP endpoints take `status`, `reset`, `hang`
and `truncate`; `ws.connect` takes `status`, `reset` and `hang`;
`ws.message` takes `status` (an error frame), `close` (with `code` 1011,
1012 or 1013) and `reset`; `grpc.echo` takes `status` (with `code`
UNAVAILABLE, RESOURCE_EXHAUSTED, DEADLINE_EXCEEDED or INTERNAL) and
`hang` (until the client's deadline, or `for`); `grpc.talk` takes those
and `reset` (the frame is answered, then the stream ends UNAVAILABLE);
Pub/Sub and Temporal take `status`. Typhon reports a reset or a hang
that ends in a close as an error and does not resend the request, so the
server's count matches the run's. Other HTTP clients may resend an
idempotent request (a GET) that was reset or hung up on, which the server
then counts twice. Each feature draws from its own stream of the
seed, so turning one on does not change the latency an endpoint draws.
Pauses, bursts and warm-up run on a clock that starts with the server and
restarts at `POST /mock/reset`, with the same schedule each time.

`GET /api/products` takes `page`, `per_page` (1-100, default 20) and `q`
(part of a category name: books, garden, kitchen, music, outdoor, toys),
and answers with `next`, the link to the following page (absent on the
last), when the config has `payload` or the request names `per_page` or
`q`.

`/mock/stats` reports each effect. Per endpoint: `errorsByKind`, the
errors by kind (`status_503`, `code_UNAVAILABLE`, `reset`, `hang`,
`truncate`, `close_1013`, `error_frame`, `refused`, `rejected`,
`cancelled`; they sum to `errors`), and `stalled` (`count`, `totalMs`,
`maxMs` of requests a pause held; the stall is in their service time);
with `http.gzip`, `compressed` (answers sent gzip-compressed; `bytes_out`
counts their compressed bytes) and `outUncompressed` (what `bytes_out`
would be without compression); with a capacity, `utilisation` (`mean` and `max` share of the workers
busy when a request got one) and, with `contention`, `contention`
(`count` and `totalMs` it added; in the service time).
At the top: `events`, the pause and burst windows begun since the reset
(`kind`, `endpoint`, `startMs`, `endMs`, at most 1000);
`connections.http` (`accepted`, `active`, `peak`, `closedIdle`,
`closedMaxRequests`, `refused`) and, with the grpc section,
`connections.grpc` (`accepted`, `active`, `peak`, `closed`); `ws`
(`active`, `peak`, `refused`, `closesByCode`: 1001, 1008, 1011-1013,
`ping_timeout`, `reset`, `client`, `dropped`: the side whose close came
first, whatever code the other answered with, the server's when the two
crossed on the network); and `subscriptions`, per
Pub/Sub subscription `published`, `delivered`, `acked`, `dropped` and
`backlog` (published = delivered + backlog + dropped). The endpoint
`ws.push` counts the pushed messages. An endpoint with hung requests
also gets `except_hung`: its service and total times without them.
`ws.message` gets `except_error_frames` when it answered any message with
an error frame (`errorFrames`: scripted ones and rejections): its times
without them.
`grpc.talk` and `ws.message` have `unanswered`: messages the server read
but ended the stream or session on instead of replying (always present,
0 included; `verify` allows for unread messages only where it is).
`typhon mock-server verify` compares latency on such an endpoint without
the hung requests (the client's histogram without its slowest that many,
from the evidence beside summary.json), and requires the server's request
and error counts to equal the run's: Typhon does not resend a request the
server may have seen, so an extra server request is a mismatch.

A `ws_receive` with `match` and no `failOn` drops the server's error frame
and waits on, usually to its timeout, so four such frames can put 7 ms on
the mean of 3,000 requests that the server answered as fast as ever. Both
sides are right about different spans, as with a hang. The run counts
failed receives that had dropped messages and had no `failOn` in
`messages.<scenario>.<step>.unrecognised`, their exact latencies summed in
`.unrecognised_nano` and as a histogram in the evidence
(`unrecognised_nano:<scenario>.<step>`). `verify` takes exactly those
latencies out of the client's, at most as many as the server sent error
frames, and the error frames out of the server's times (unless the client
knew most of them for answers). Without the evidence directory beside
summary.json it compares the mean alone, and when it cannot tell what to
leave out the row is a mismatch. Every other request is compared
to the same tolerances, and the row says how many were left out. Give the
step `failOn` (`payload: {match: '"ack"', failOn: '"error"'}`) and it ends on
the error frame, with nothing to leave out.

### HTTPS, HTTP/2 and gRPC over TLS

The features in this and the next sections are off unless the config has
them too; [examples/mocks/realistic-tls.yaml](../examples/mocks/realistic-tls.yaml)
turns them all on beside those of `realistic.yaml`.

`listen.https` (or `--https ADDR`) serves the shop API and `/ws/chat` a
second time, over TLS, offering HTTP/2 and HTTP/1.1 in ALPN, so a test
pays for handshakes and runs over h2 as against a production service. The
`http` section shapes it as it does the cleartext listener; on h2,
`maxRequestsPerConn` closes a connection gracefully (GOAWAY), and the
scripted errors `reset`, `hang` and `truncate` reset the stream
(RST_STREAM; `truncate` after the headers and half the body) instead of
the connection.

<!-- fragment -->
```yaml
listen: {http: 127.0.0.1:8080, https: 127.0.0.1:8443, grpc: 127.0.0.1:50051}
tls:
  # Without certFile and keyFile, a CA and a server certificate it signs
  # (ECDSA P-256, valid 10 days) are generated at start and written to
  # dir (or --tls-dir; default a new temporary directory, printed, and
  # removed on exit) as ca.pem, server.pem and server-key.pem (0600). A
  # dir that does not exist is created for this user only (0700).
  dir: ./mock-tls
  hosts: [localhost, 127.0.0.1]   # the certificate's names (default these and ::1)
  http2: true                     # default; false offers only http/1.1
  maxConcurrentStreams: 100       # h2 streams per connection (default 250)
  grpc: true                      # gRPC (listen.grpc) over TLS too
```

A setting that nothing would use is an error, so a test cannot believe it
runs over TLS when it does not: a `tls` section (or `--tls-dir`) with
neither `listen.https` nor `grpc: true` and `listen.grpc`, `http2` or
`maxConcurrentStreams` without `listen.https`, `maxConcurrentStreams` with
`http2: false`, and `dir` or `hosts` beside `certFile`.

Point a plan at the CA with `adapters.http.tls.caFile: mock-tls/ca.pem`
(and the gRPC adapters' TLS settings at the same file). `/mock/stats`
then has `connections.https`: the `connections.http` counts, plus
`handshakes` (connections whose handshake completed and that then sent a
request), `handshakeFailures` (such as a client that does not trust the
CA), `resumed` (handshakes that resumed a session) and `requestsByProto`
(`h2`, `http/1.1`).

### A gRPC server-streaming feed

Beside the bidi `Talk`, the gRPC listener serves
`/typhon.stream.v1.EchoService/Feed`, a server-streaming method on the
grpcstream adapter's raw codec: a step with `mode: server` and that
`method` reads it. It reads one request frame (JSON `{"frames": N}`
asks for N frames), then sends a drawn number of frames of drawn sizes
(`{"seq":N,"pad":"..."}`), a drawn gap apart. Each frame takes the
service time of endpoint `grpc.feed`, whose capacity, pauses and errors
(`status`, `hang`, `reset`: the stream ends UNAVAILABLE) apply per frame.

<!-- fragment -->
```yaml
grpc:
  feed:
    frames: {kind: lognormal, median: 20, p99: 200}    # per stream, at least 1 (plain numbers)
    size: {kind: lognormal, median: 300, p99: 8000}    # bytes per frame, at most 4 MiB
    every: {kind: uniform, min: 20ms, max: 200ms}      # the gap between frames
```

Without `feed` a stream sends 10 frames of 256 bytes back to back.
`/mock/stats` counts each frame in `grpc.feed` (bytes out are the
frame's), and has `feeds`: streams `opened`, `completed` (every frame
sent), `cancelled` (the client went away), `failed` (a scripted error or
a rejection) and `frames` sent. For completed streams Typhon's messages
received equal the frames sent.

### Expiring tokens

`auth` makes the shop's tokens expire, so a long test exercises the
journey a real client runs when its session ages: a 401, a refresh, the
request again.

<!-- fragment -->
```yaml
auth: {tokenTTL: 45s, refreshTTL: 30m}   # refreshTTL defaults to 30m
```

`POST /api/login` then answers `token`, `refresh_token`, `expires_in` and
`refresh_expires_in` (seconds, from the moment of the answer). The cart and checkout answer a token past
its time with 401, `WWW-Authenticate: Bearer error="invalid_token"` and
`{"error":"token_expired"}`, and one the server did not issue with
`{"error":"token_invalid"}`. `POST /api/refresh` with
`{"refresh_token":"..."}` answers a new pair, or 401 (endpoint
`http.refresh`, with its own latency). Tokens are signed, not stored, so
checking one costs no shared state. A plan accepts the 401
(`expectStatus: [201, 401]`), captures `/error` from the body, and when
it is `token_expired` refreshes and sends the request again in an `if`
step. `/mock/stats` counts the 401s in
the endpoint's `errorsByKind` (`status_401`), which the run, having
expected them, does not count as errors: give the truth map's entry
`expected: [status_401]` for `mock-server verify`. Only 4xx statuses can be
expected, and the row says how many errors were left out. 401s for a token
that is missing or that the server did not issue are never left out, so a
plan whose token capture is broken fails the check; the endpoint counts
them in `tokenInvalid`. `/mock/stats` also has `auth`: `issued` (by
a login), `refreshed`, `expired` and `invalid` (401s answered for each
reason). Without `auth` any `Bearer tok_...` token passes and there is no
`/api/refresh`.

### At-least-once Pub/Sub and workflows that finish

The real Pub/Sub delivers at least once. With the `pubsub` section a
pulled message is outstanding until acknowledged; when its ack deadline
passes it goes back to the head of the queue and is delivered again (its
ack ID changes, so a late ack of the old delivery is ignored), an ack is
now and then lost (the message is delivered once more), and a message
whose deadline passed `maxDeliveryAttempts` times is dropped
(dead-lettered). A pull waiting on an empty queue (up to 1 s) answers as
soon as a message comes back.

<!-- fragment -->
```yaml
pubsub: {ackDeadline: 10s, duplicateRate: 0.002, maxDeliveryAttempts: 5}
```

Each subscription in `/mock/stats` then also has `redelivered`
(deliveries after a message's first; `delivered` counts them too),
`duplicates` (lost acks), `expired` (deliveries whose deadline passed),
`deadLettered` and `outstanding` (waiting for their ack), and
published = acked + backlog + outstanding + dropped + deadLettered.

With the `temporal` section a workflow runs for a drawn time and then
completes, or fails with probability `failRate`; its status (`RUNNING`,
then `COMPLETED` or `FAILED`) is what a query answers. A start on a
finished id begins a new run; on a running one it is 409, as before. A
finished workflow answers a signal with 404. The temporal sidecar has
only start, signal and query, so a plan polls the query in a `loop`
until the status changes.

<!-- fragment -->
```yaml
temporal: {runTime: {kind: lognormal, median: 2s, p99: 20s}, failRate: 0.01}
```

`/mock/stats` then has `workflows`: runs `started`, `completed` and
`failed` since the reset, `open` (running now) and `rejectedDuplicate`
(starts refused with 409).

`typhon init DIR` writes a starter `scenario.yaml` (a shopper journey
against `mock-server` on 127.0.0.1:8080), a `.typhon/allow` allowlist and a
`.gitignore` that keeps evidence out of Git. `--target URL` writes a
scenario that sends one GET per second to your own service instead. Files
that already exist are kept, and init says so.

```bash
typhon mock-server &
typhon init demo && cd demo
typhon run scenario.yaml --html report.html
```

The run takes 30 seconds. On a quiet machine it exits 0; if it exits 2,
read the validity reasons (a busy laptop can fail `p99_scheduler_lag` or
`p99_wake_delay`; `--gate ci` loosens the timing gates). The mock server records every
request's service time (`/mock/stats`, `/metrics`), and
`typhon mock-server verify` checks a run's `summary.json` against that
record. Counts must be equal, except for the requests the run's end cut
off: each step's `cut_off.<scenario>.<step>` counters bound how far the
server may differ, and in which direction, and the row says when it used
them. So do the messages a run wrote to a stream or session that the server
was ending: the server drops what arrives after that without reading it.
The run counts them in `messages.<scenario>.<step>.unconfirmed`, together
with those the server read and did not answer (`unanswered` in
`/mock/stats`), and the server may have fewer messages by at most the
difference, and fewer errors by at most the messages it is missing. Endpoints no step reached are listed as not exercised. [deploy/demo](../deploy/demo/README.md) runs it in Docker with a
Kafka broker, a mixed-protocol scenario, Prometheus, Grafana and Jaeger.

Every HTTP request Typhon sends carries the header `X-Typhon-Synthetic: 1`,
so a target, a WAF or a log pipeline can tell test traffic from real users.
It cannot be turned off from the scenario.

## A first scenario

```yaml
name: checkout
hardEnd: 60s
allowHosts: [api.example.test]
scenarios:
  - name: browse
    workload: constant:50/s
    overload: Drop          # Drop (default), Queue or Abort
    inFlight: 64            # concurrent journeys this scenario may have
    steps:
      - name: list
        op: http
        kind: get
        url: https://api.example.test/items
        timeout: 2s
thresholds:
  # Latency limits need a unit (250ms, 2s): a bare number is refused.
  # Counts take numbers, rates 0.01 or 1%.
  - {step: browse/list, p99: "<=250ms", window: "10s.."}
  - {step: browse/list, error_rate: "<1%"}
```

```bash
typhon validate checkout.yaml
typhon run checkout.yaml --out evidence --html report.html
```

Every op step is measured: reports, `summary.json` and Prometheus show
latency, rate and errors for each step without a `metrics:` entry. List a
step under `metrics:` to set a threshold on it or to measure something other
than `latency_nano` (`service_nano`, `ttfb_nano`). An unnamed op step is
reported as `L<line>_<kind>`, such as `L31_post`; name steps to get readable
reports.

Scenario and step names become evidence file names (`<scenario>.<step>.latency_nano`),
so `validate` refuses (PF009) a name with `/`, `\` or a control character, a
scenario and step name pair too long for one file name (238 bytes
together, less a threshold window), and two steps whose `<scenario>.<step>`
coincide (scenario `api.v2` step `list` and scenario `api` step `v2.list`).
Write `GET /items` as `GET_items`; the importers already do.

A journey ends after its last step; `end: true` ends it earlier (before a
`fork` branch's steps, say). A trailing `loop` or `jumpIf` that could run
past the last step is refused with PF002. Each scenario needs `workload`,
`stages` or `users` (PF016). `seed` defaults to 1.

Fields you rarely need:

- `entry: STEP` on a scenario starts each journey at that named step
  instead of the first one.
- `slots: N` on a scenario sets how many numbered slots (`{{0}}`, `{{1}}`)
  a journey has. Named variables size this for you.
- `phases: [warmup, peak]` on a scenario is stored in the plan as labels.
  Nothing reads them yet.
- `labelCardinality: N` at the top level (default 32) caps how many step
  and measure pairs `metrics:` and thresholds may name; more is refused
  with PF007. Steps that are measured without a `metrics:` entry do not
  count.
- `capabilities:` at the top level lists the adapters the plan uses, each
  with `adapter` and optional `operationKinds`, `minContractVersion` and
  `imageDigest`. The compiler adds an entry for every adapter the steps
  and the `adapters:` block use, so you do not need to write it. If you
  do, a built-in adapter such as `http` must come first. The run does not
  check `minContractVersion` or `imageDigest` yet.

Only hosts in `allowHosts` (or `--allow`) are reachable. Before a run
starts, an HTTP or WebSocket URL whose host is written out (not filled
from a slot) and not listed stops the run, loopback included: list
`127.0.0.1` or `localhost` too (the `typhon init` starter does, in
`.typhon/allow`). While the run goes, the HTTP adapter refuses an unlisted
localhost or loopback host; the gRPC and WebSocket adapters let localhost
and loopback through unlisted. Every run stops
scheduling at `hardEnd`; see [Concurrency](#concurrency) for what happens to
journeys still in flight.

A threshold names its step as `scenario/step` (or `scenario:` and `step:`;
a step name unique in the plan needs no scenario) and one statistic with
its limit: `p50`, `p75`, `p90`, `p95`, `p99`, `p999`, `min`, `max`,
`mean`, `count`, `errors`, `error_rate` or `rate` (the pass fraction of
[checks](#journey-flow-data-and-checks)), written `"<250ms"`, `"<=1%"`,
`">100"`.
`measure: service_nano` (or `ttfb_nano`) judges another measure. The long
form, `{metric: N, statistic: p99, comparison: lte, limit: 250ms}` with
`N` an index into `metrics:`, still works. A threshold on a step that ran
no operation fails (`errors`, `error_rate` and the latency statistics
alike) rather than passing on nothing.

`abortOnFail: true` stops the run as soon as the threshold fails, checked
every second, rather than at the end; `abortGrace: 30s` waits that long
into the run before it may abort. An aborted run exits 1 and its summary
says which threshold stopped it.

### Requests with headers and bodies

<!-- fragment -->
```yaml
      - name: add_to_cart
        op: http
        kind: post            # get, post, put, patch, delete, or request + method
        url: https://api.example.test/cart
        headers:
          Content-Type: application/json
          Authorization: "Bearer {{0}}"
        body: '{"sku": "{{1}}", "qty": 1}'
        timeout: 2s
```

`{{name}}` inserts a variable: a data column, a capture's `as:` name, a
`set: {var: ...}` or a name under the scenario's `vars:`. The numbered
form `{{N}}` (session slot N) still works. Every request also carries an
`Idempotency-Key` header unique to the run and operation.

Typhon sends each request once. When a reused connection is reset or
closed by the server before the response starts, the op fails with error
class `transport` and the request is not sent again, whatever its method
and headers: a browser-like client resends it (Go's HTTP client does so
for GET, HEAD, OPTIONS and TRACE, and for any request with an
`Idempotency-Key`), so the target counts it twice and the client reports
a success. Only a request that provably never reached the server is
sent again on another connection: one none of which was written, one the
server closed the connection on (FIN) without acknowledging any of it
(Linux), or one an HTTP/2 server refused unprocessed. That is what
happens when a server closes a keep-alive connection just as Typhon
reuses it; each such resend is one request to the target and is counted
in `http.retried_unsent` (shown as `resent unsent` in the summary). A
request that moves on from an HTTP/2 connection with no stream left before
any of it was sent is waiting (`blocked`), not resent. A
request written before such a close can still fail with a reset, which
looks the same on the wire as a server that read it, so it stays an
error. Over HTTP/1.1 the idempotency headers go out with lower-case
names (`idempotency-key`), which servers read the same way (names are
case-insensitive; HTTP/2 lower-cases every name). Setting
`idleConnTimeout` below the server's keep-alive timeout avoids the race
altogether.

Values that come from slots or data are often not safe to paste into a
URL or a JSON body: a search term with `&` splits a query parameter, and a
name with a quote breaks `body: '{"name": "{{0}}"}'`. Three fields encode
the substituted value for where it goes:

<!-- fragment -->
```yaml
      - name: search
        op: http
        kind: get
        url: https://api.example.test/search?page=1
        query: {q: "{{0}}", tag: [new, "{{1}}"]}   # appended, URL-encoded; a list repeats the name
      - name: login
        op: http
        kind: post
        url: https://api.example.test/login
        form: {user: "{{0}}", password: "{{secret.PASSWORD}}"}   # application/x-www-form-urlencoded
      - name: order
        op: http
        kind: post
        url: https://api.example.test/orders
        json: {sku: "{{1}}", qty: 2, gift: false}   # application/json, strings escaped
```

`form` and `json` set `Content-Type` unless `headers` does, and a step has
at most one of `body`, `form` and `json`. In `json`, numbers and booleans
written in the YAML stay numbers and booleans; a substituted value is
always a string.

`multipart` sends `multipart/form-data`: text fields and files read from
beside the scenario (relative paths inside its directory, at most 1 MiB
each, embedded in the plan when it compiles):

<!-- fragment -->
```yaml
      - name: upload
        op: http
        kind: post
        url: https://api.example.test/documents
        multipart:
          title: "Report for {{user}}"
          file: {file: report.pdf, filename: q3.pdf, contentType: application/pdf}
```

A status of 400 or above fails the operation (and the journey) unless the
step lists it, as in `expectStatus: [200, 404]`. `onError: continue` keeps
the journey going after a failed operation.

### Secrets

Declare secrets once and use them in URLs, headers and bodies with
`{{secret.NAME}}`. Values are read when the run starts, never stored in the
plan or the evidence, and a secret that cannot be read stops the run with
exit 3 before any request is sent.

<!-- fragment -->
```yaml
secrets:
  - secret://env/API_TOKEN        # from the environment
  - secret://file/db-password     # from $TYPHON_SECRETS_DIR (default: the scenario's directory)
...
        headers:
          Authorization: "Bearer {{secret.API_TOKEN}}"
```

In a distributed run each worker reads its own environment or secrets
directory, so on Kubernetes mount the Secret into the worker pods.
`secret://env/` refuses names starting with `TYPHON_` (any case): those
hold Typhon's own credentials, such as the worker join token.

## Journey flow, data and checks

A journey runs its steps top to bottom. Each step has exactly one verb, plus
an optional `name` that other steps can target and that labels the step in
the failure breakdown. Expressions are [CEL](https://cel.dev) over the
journey's variables by name.

Variables are declared, never guessed: a data source's columns (`user`
from a CSV header, `n` from a generator), a capture's `as:`, a
`set: {var: ...}`, or a name listed under the scenario's `vars:`. They are
strings. A misspelled name is refused when the scenario compiles. Under the
hood each name is a numbered session slot, and the older `slot0`/`{{0}}`
spelling still works.

```yaml
name: flow
seed: 1
hardEnd: 30s
allowHosts: [api.example.test]
dataSources:
  - {location: "range:1-1000", format: generator, selection: sequential}
scenarios:
  - name: shop
    workload: constant:5/s
    vars: [visits]
    steps:
      - name: login
        op: http
        kind: post
        url: https://api.example.test/login
        json: {user: "u{{n}}"}
        expectStatus: [200]
        captures:
          - {type: json_pointer, rule: /token, as: token}
        checks:
          - 'token != ""'
          - {name: has_token, expr: 'size(token) > 10'}
      - set: {var: visits, value: "0"}
      - name: browse
        loop:
          count: 3
          steps:
            - name: item
              op: http
              kind: get
              url: https://api.example.test/items/{{n}}
              headers: {Authorization: "Bearer {{token}}"}
              onError: continue
            - pause: 1s-3s
      - if: 'n == "1"'
        then:
          - name: first_user
            op: http
            kind: get
            url: https://api.example.test/welcome
        else:
          - pause: 100ms
      - jumpIf: {expr: 'n == "2"', target: done}
      - fork: {entry: audit}
      - name: cart
        check: 'token != ""'
      - join: true
      - name: done
        assert: 'token != ""'
      - end: true
      - name: audit
        op: http
        kind: get
        url: https://api.example.test/audit
      - end: true
thresholds:
  - {metric: checks, statistic: rate, comparison: gte, limit: 99%}
  - {metric: checks.has_token, statistic: rate, comparison: gte, limit: 0.95}
```

| Step | What it does |
| --- | --- |
| `op` | Sends a request (`http`, `grpc`, ...). `kind`, `url`, `headers`, `body`, `timeout`, `expectStatus`, `onError: continue`, `captures`, `checks`. |
| `set` | `{var: name, value: "text"}` or `{var: name, expr: "cel"}` (`slot: N` in place of `var`). |
| `if` | Run `then:` steps when the CEL expression is true, else the optional `else:` steps. |
| `assert` | A CEL expression; false fails the journey (named steps show in the failure breakdown). |
| `check` | A soft assertion: counted, never fails the journey. `checks:` on an `op` step adds checks after the request. |
| `jump` / `jumpIf` | Go to the named step, always or when `expr` is true. |
| `loop` | Run `steps` `count` times. |
| `fork` / `join` | Start a branch at the named `entry` step (it runs to its own `end`); `join: true` waits for the branches (`policy: abort` cancels them instead). |
| `pause` | Wait a duration (`500ms`) or a uniformly drawn time in a range (`1s-3s`). |
| `end` | Finish the journey. |

Expressions can use CEL's standard operators and string functions plus
`sha256`, `hmac_sha256(key, msg)`, `base64_encode`/`base64_decode`,
`hex_encode`/`hex_decode`, `url_encode` (a query value or form field),
`url_path_escape` (one path segment, as in
`set: {var: path, expr: 'url_path_escape(user)'}` before `url: .../users/{{path}}`),
`format_time_unix_nano(ns, layout)`, `uuid_from_seed(a, b, c)` and
`seeded_random(a, b, c)`, and the variables `seed`, `shard` and
`arrival_index`.

Each evaluation has a cost budget: 256 plus 2 per byte of the longest
variable it can read, which is about 20 passes over it (`contains`,
`startsWith`, `matches`, `size`, comparisons, `sha256` and the encoders
each cost one pass over what they read and write, at 0.1 per byte). So a
check such as `assert: 'page.contains("next")'` on a captured 64 KB body
runs, and a loop or an expression that builds strings faster than its
input grows is stopped. `typhon validate` checks every expression against
that budget for variables up to 1 MiB and reports one that could exceed
it (PF010, "cost limit"), so an expression it accepts does not fail on
its budget at run time.

**Captures** copy part of a response into a variable (`as: name`): `json_pointer` (`/token`),
`header` (`X-Request-Id`), `regex` (first group) or `body`. A capture that
does not match fails the journey as `capture_missing`.

**Data sources** fill slots before the journey starts: the columns of every
source, in order, take slots 0, 1, 2 and so on. `csv` needs a header row;
`jsonl` uses the keys of the first line; `generator` with `range:A-B` yields
one column (`n`), made on demand, so a range of any size costs no memory.
`selection` is `cycle` (default), `sequential`, `unique` (each row once;
journeys that find none fail as `data_exhausted`, and a closed-loop user
that hits it stops rather than loop on the same failure) or
`random`; `partition` (`shard`, `unique`, `none`, `shared`) controls how
distributed workers split the rows. CSV and JSONL files are read row by
row, and each process keeps only its own shard's rows, so a worker of an
N-way fleet holds about 1/N of a partitioned file.

<!-- fragment -->
```yaml
dataSources:
  - {location: users.csv, format: csv, selection: unique}
includes: [common/hosts.yaml]   # merged into this file; paths stay inside the scenario root
hooks:
  setup: ["./seed-db.sh"]
```

`typhon run` and `typhon local` run `hooks.setup` before the load and
`hooks.teardown` after it, each as a shell command in the scenario's
directory with `TYPHON_RUN_ID` set. A failing setup stops the run with
exit 3; teardown runs even when the load fails. Every teardown hook runs,
even after an earlier one fails. A failed teardown hook is printed as
`teardown hook failed`, and a run that would otherwise exit 0 exits 3, since
the next run would start from an environment this one did not clean up. A
run that already failed keeps its exit code. The verdict and the evidence
bundle are written before teardown and do not change. To ignore a hook's
failure, end its command with `|| true`. `typhon controller` does not run
hooks and warns that it skipped them.

**Checks** are reported as `checks 98.5% (985/1000)` with one line per check
in the run summary. Use the `checks` metric (all checks) or `checks.<name>`
(one named check) in thresholds, with `statistic: rate` (pass fraction) or
`count`. A run whose `checks` threshold is not met exits 1.
A window such as `window: '30s..'` selects checks by their journey's intended
start time. Named checks store counts in `checks.<name>.total` and successes in
`checks.<name>.pass`. The names `pass` and `total` are safe to use.

## Other protocols

| Op | Kinds | Backend |
| --- | --- | --- |
| `http` | get, post, put, patch, delete, request | HTTP/1.1, and HTTP/2 over TLS by default |
| `grpc` | unary | gRPC unary calls: raw bytes (`body`, `message_b64`) or protobuf JSON (`json`) |
| `grpcstream` | bidi | gRPC streams: `mode: bidi` (default), `server` (read until the server ends) or `client` |
| `websocket` | websocket, ws_connect, ws_send, ws_receive, ws_close | WebSocket: one-shot, or a connection kept for the journey |
| `kafka` | produce, consume | Kafka, run in-process. Brokers from `adapters.kafka.brokers` or `TYPHON_KAFKA_BROKERS` |

Google Cloud Pub/Sub (publish, pull) and Temporal (start_workflow, signal,
query) are sidecar adapters in `extensions/`, not part of the core binary:
build them with `make adapters` and declare them under `adapters:`, as
[adapters.md](adapters.md#adapters-in-this-repository) shows. For Pub/Sub,
`group` is the subscription ID.

The Kafka host must be in `allowHosts` like any target. A plan that uses
Kafka without brokers configured stops with exit 3 before any load; with
[`--lab`](#lab-mode---lab) it uses an in-memory stand-in instead and prints
a warning. `cmd/kafka-adapter` builds the same adapter as a separate sidecar
binary (`make adapters` writes it to `bin/typhon-kafka`); `op: kafka` does not need it
([adapters.md](adapters.md#adapters-in-this-repository)).

Fields beyond `url`, `headers` and `body` go in `payload`. String values
are templates like `url`:

<!-- fragment -->
```yaml
      - {op: kafka, kind: produce, payload: {topic: orders, key: "{{0}}", value: '{"sku":"{{1}}"}'}}
      - {op: kafka, kind: consume, payload: {topic: orders, group: checker, count: 1, match: "{{1}}"}, timeout: 5s}
      - {op: grpc, kind: unary, url: '{"target":"api:443","method":"/shop.Cart/Add","json":{"sku":"x"}}'}
      - {op: grpcstream, kind: bidi, url: '{"target":"api:443","method":"/chat.Chat/Talk"}', payload: {messages: [hi, there, bye], pause: 200ms-1s}}
```

A gRPC stream sends its `messages` back to back unless `pause` (a duration
or a range such as `200ms-1s`, drawn per pause and seeded by the op) waits
before each message after the first, so it is paced like a chat or a
telemetry feed instead of one burst; the pauses are part of the stream's
latency. Streams and WebSocket ops count their messages: the
`messages.sent` and `messages.received` counters (per step as
`messages.<scenario>.<step>.sent` and `.received`) are in `summary.json`
and the report, so frame counts can be checked against the server's. A
message counts as sent once it is handed to the connection. When the stream
or session then ends with no reply to it, the server may never have read
it: `messages.<scenario>.<step>.unconfirmed` counts those (for WebSocket,
on the `ws_receive` that was waiting for the reply, and only when it got no
message at all, since one it dropped may have been the reply). Only steps that had
any have the counter.

`consume` captures the first record's `topic`, `partition`, `offset`, `key`
and `value`, plus `messages` and `count`. Consume ops on one topic and
group share a single group member for the run, so an op does not wait for a
group join; each record goes to one op, and only records an op took are
committed.

A produce that times out may still be written: once the Kafka client has
put a record in a produce request (one it holds back while a broker
throttles it for a quota), cancelling the op cannot take it back. Such an
op stays a `timeout` error, and when the broker acknowledges the record
later (also when the acknowledgement came after the op's deadline but
before Typhon gave up on it) the run counts it in
`ops.completed_after_timeout` (and `ops.completed_after_timeout.kafka`);
the summary shows `done late` and a warning. At the end of the run Typhon
waits up to the graceful stop for timed-out ops still unanswered, then
counts the rest in `ops.timeout_unanswered`: whether they were written is
unknown, and an acknowledgement after that point is not counted, so no op
is in both counts. `ops.ok` plus `ops.completed_after_timeout` is what the
topic gained, plus up to `ops.timeout_unanswered` more. Broker
throttles are counted in `kafka.throttle` (`kafka.throttle_nano` sums the
intervals) and shown as `kafka quota` in the summary. `--gate
ops.completed_after_timeout=lte:0` makes a run in which any timed-out
work was done after all invalid.

The step's `timeout` (60s when it sets none) is the produce's whole
deadline, retries included: it stands in for a producer's
`delivery.timeout.ms`, which is 120 s in the Java client. With a short
timeout, a broker failover or a quota fails records that a producer with
default settings would have retried and delivered. That is right when the
application gives up that early, and overstates the failures when it does
not. To model a default producer, set `timeout: 120s` on the produce step,
and `gracefulStop: 120s` on the scenario so the last records get the same
time; use your application's own `delivery.timeout.ms` if it sets one.

A gRPC `json` request needs the
method's schema: from `adapters.grpc.protoset` (a `FileDescriptorSet` from
`buf build -o x.binpb` or `protoc --include_imports --descriptor_set_out`)
or, by default, the server's reflection service. The response is then in
the `json` capture (`/json/<field>`); `message_b64` keeps the raw bytes.

WebSocket sessions keep one connection per journey (or per `conn` name)
until `ws_close` or the end of the journey:

<!-- fragment -->
```yaml
      - {op: websocket, kind: ws_connect, url: 'wss://chat.example.com/ws', headers: {Authorization: "Bearer {{0}}"}, payload: {subprotocols: [chat.v2]}}
      - {op: websocket, kind: ws_send, body: '{"type":"join"}'}
      - {op: websocket, kind: ws_receive, payload: {match: '"joined"'}, timeout: 5s}
      - {op: websocket, kind: ws_close}
```

`ws_receive` waits for `count` messages (default 1) that contain `match`
(any message without it); `match` may be a list, and a message that
contains any of its entries counts. Messages that match nothing are
dropped. `failOn` (a string or a list) names error replies: a message that
contains any of them ends the receive at once as failed, with error class
`error_frame` and the message as its `body` capture, instead of waiting out
the timeout and reading as a timeout:

<!-- fragment -->
```yaml
      - {op: websocket, kind: ws_receive, payload: {match: ['"ack"', '"pong"'], failOn: '"type":"error"'}, timeout: 5s}
```

`ws_connect` reports the upgrade's `blocked`, `dns`, `connect`, `tls`,
`sending`, `waiting` and `receiving` phases, like an HTTP request; `ws_receive` reports the time since the last send as
`rtt`, and completes when its message reached the host (on Linux the
kernel's receive time), not when a busy generator got round to reading it.
The first `ws_receive` after a `ws_send` is that send's reply, so its
latency runs from when the send began, as an HTTP request's does; a later
receive with no send in between (a server push) runs from when the journey
reaches it. `ws_send` takes `binary: true` or `message_b64` for binary frames;
binary messages are captured base64-encoded with `body_encoding: base64`.

Failures get the same error classes and status codes whatever the
protocol, so `ops.failed.<class>` and `ops.status.<code>` gates read them
alike:

| Failure | Class | Native code (`ops.status.<code>`) |
| --- | --- | --- |
| HTTP status the step did not expect; a refused WebSocket upgrade; a Pub/Sub or Temporal HTTP error | `http_status` | the HTTP status |
| No answer: refused, reset, broken pipe (http, WebSocket, Pub/Sub, Temporal) | `transport` | none |
| WebSocket closed by the server, while receiving or found at the next send | `closed` | the close code (1011, 1012, ...) |
| WebSocket message over the read limit, or a frame the protocol forbids | `protocol` | none |
| WebSocket reply matching `failOn` | `error_frame` | none |
| gRPC `UNAVAILABLE` / `RESOURCE_EXHAUSTED`, unary or stream | `unavailable` / `resource_exhausted` | the gRPC code |
| Out of time | `timeout` | |

A 429 or 503 with a `Retry-After` header also reports the server's
requested wait as the `retry_after` phase (in `summary.json` phases and
the report): its count is how many refusals carried a hint. It is the
wait the server asked for, not time the request spent, so like a
WebSocket receive's `rtt` it is shown beside the other phases but left out
of the phase total, the largest-phase note and the stacked bars, and has
no `per_request_ms` in `summary.json`.

### Your own adapters: databases, cloud SDKs, any protocol

Anything not listed above is an adapter you declare in the scenario, a
sidecar in any language that the run starts and routes ops to:

<!-- fragment -->
```yaml
adapters:
  orders-db:
    sidecar: {command: [./bin/typhon-sql]}   # pinned in adapters.lock
    kinds: [query, exec, tx]
    options: {driver: spanner, dsn: 'secret://env/ORDERS_DSN'}
```

Ops then use `op: orders-db, kind: query, payload: {sql: ..., args: ...}`.
A ready-made adapter for any `database/sql` driver (Spanner, PostgreSQL,
MySQL and their managed versions on every cloud) is in
`extensions/sql-adapter`. See [adapters.md](adapters.md) for declaring,
pinning and writing adapters.

### Adapter options and TLS

The `adapters` block sets per-protocol options. Each protocol takes a `tls`
block (for `http`, `grpc`, `grpcstream`, `websocket`, `kafka`), and
`tls.hosts.<host>` overrides it for one host:

<!-- fragment -->
```yaml
adapters:
  http:
    http2: true              # default; false keeps HTTP/1.1 over TLS
    proxy: http://proxy.internal:3128   # with a password: secret://env/NAME
    defaultTimeout: 30s      # for steps without a timeout (default 60s)
    maxBody: 10485760        # bytes kept for captures (default 1 MiB)
    maxConnsPerHost: 200     # default: the run's concurrency; 0: no limit
    maxPendingDials: 16      # dials in progress per host (default: adaptive, TLS only); 0: no bound
    maxIdleConnsPerHost: 512 # default: the run's concurrency
    idleConnTimeout: 30s     # default 10s
    transportShards: 8       # connection pools (default: grows with load)
    connectionMode: shared   # or perUser: each user's own connections
    localAddrs: [10.0.0.11, 10.0.0.12]   # source IPs to rotate over
    idempotencyKey: true     # random Idempotency-Key on a request that has none
    tls:
      caFile: certs/ca.pem   # relative to the scenario file
      certFile: certs/client.pem   # mutual TLS
      keyFile: certs/client-key.pem
      minVersion: "1.3"      # default 1.2
      sessionResumption: perClient   # default; or shared, off
      keyExchange: [X25519MLKEM768, X25519]   # what the handshake offers (default: Go's choice)
      hosts:
        legacy.example.com: {serverName: legacy.internal, insecureSkipVerify: true}
  grpc:
    connsPerTarget: 8
    defaultTimeout: 5s
    protoset: protos/api.binpb
    reflection: false        # default true: ask the server for schemas it lacks
    tls: {caFile: certs/ca.pem}   # or tls: true for system roots
  grpcstream: {connsPerTarget: 4, defaultTimeout: 30s, tls: true}
  websocket: {defaultTimeout: 30s, maxMessage: 4194304}
  kafka:
    brokers: [kafka-1:9093, kafka-2:9093]
    clientId: loadtest       # the client ID the brokers see
    compression: zstd        # none, gzip, snappy, lz4, zstd (default: snappy, none if the broker lacks it)
    linger: 5ms              # wait to fill a batch (default 10ms; 0s sends at once)
    batchMaxBytes: 262144    # per partition batch (default 1000012)
    maxBufferedRecords: 10000   # client buffer before produce blocks (default 50000)
    acks: all                # all (default), leader or none
    idempotent: true         # default with acks all; leader and none turn it off
    startOffset: latest      # where a new consumer group starts: earliest (default) or latest
    tls: {caFile: certs/kafka-ca.pem}
    sasl: {mechanism: SCRAM-SHA-512, username: loadtest, password: secret://env/KAFKA_PASSWORD}
```

Of these options only `http.proxy` and `kafka.sasl.password` take a
`secret://` reference (the password must be one); it is refused for any
other, which the adapter would not see. A sidecar's `options` take one
anywhere.

The run already gives every HTTP and WebSocket request an `Idempotency-Key`
unique to the run and operation, unless the step sets its own.
`idempotencyKey: true` is a fallback: a request that reaches the adapter
with no key gets a random one. With `reflection: false` a gRPC `json`
request needs its method in `protoset`. `clientId` defaults to the Kafka
client library's own ID.

The Kafka options without a value keep the client library's (franz-go)
defaults, given in the comments above. `compression` names one codec and
does not fall back: a broker that cannot take it fails the produces. `acks`
is the producer's for the whole run; a produce payload's `acks` must be
empty or the same. With `acks: none` the broker does not answer, so a
produce is done when the record is sent and its captured `offset` is -1.
`idempotent: true` needs `acks: all`. `startOffset` applies only to a group
with no committed offsets: Kafka's own consumers start such a group at the
latest offset, Typhon (franz-go) at the earliest, so a first run reads the
topic's old records unless you set `latest`.

A response body over `maxBody` is not an error: the op keeps its status,
the capture holds the first `maxBody` bytes with `truncated: true`, and up
to 64 MiB more is read and discarded so the connection is reused (a longer
body closes it). A non-UTF-8 body is captured base64-encoded with
`body_encoding: base64`. A `Host` header sets the request's Host (virtual
hosts).

HTTP connections:

- **`transportShards`**: the HTTP adapter keeps several connection pools
  and pins each journey (or each closed-loop user, for the run) to one, so
  its connections are reused. Without the option, requests start on one
  pool and spread over one more per 64 requests in flight, never
  shrinking, up to the CPUs the process uses: a low-rate run reuses its
  connections, and a busy one does not contend on one pool's lock. An
  HTTP/2 target sees about one connection per pool in use. A number sets
  that many pools from the start; with `maxConnsPerHost` and no
  `transportShards` one pool is kept, so the cap is exact.
- **`connectionMode: perUser`** gives every closed-loop user (and every
  open-loop journey) connections of its own, like separate browsers. Use
  it for HTTP/2 or gRPC-over-HTTP/2 targets behind a connection-level load
  balancer, where multiplexing every user over a few connections pins the
  load to a few backends. An open-loop journey's connections close when it
  ends (expect a handshake per journey); a user's close when it ramps down
  or finishes. `shared` is the default.
- **`localAddrs`** lists source IP addresses (configured on the
  generator's interfaces) that new connections rotate over, per address
  family. One source IP has about 28,000 ephemeral ports per destination
  with the default Linux range; more addresses hold more connections to
  one target. An invalid address fails the run at start.
- **`maxConnsPerHost`**: by default the adapter opens at most one
  connection per host for each journey or user the run can have in flight
  (the scenarios' `inFlight` ceilings plus closed-loop users), split over
  the pools. HTTP/1.1 cannot use more at once. Without the cap, a stall
  released its overdue arrivals together, each dialled, and the surplus
  stayed open: a run with `inFlight: 12500` held 17,000 sockets and 1 GB.
  A request that waits for a connection at the cap reports the wait as its
  `blocked` phase, and its latency still counts from its intended start.
  A plan with a `fork` gets no default cap, because its branches send at
  the same time as the journey that forked them and a cap sized by
  journeys made them wait for each other's connections. A number caps the
  connections per host as written, on one pool; `0` removes the cap.
- **`maxPendingDials`** bounds the dials in progress per host, not the
  connections. A handshake costs about a millisecond of CPU on each side,
  so a load that starts at full rate on an empty pool used to open
  thousands of TLS connections in its first seconds where a few dozen are
  enough, and stalled the generator. By default Typhon now paces TLS
  dials: it starts with one in progress per CPU (at least 2), and a
  request whose dial waits takes the first connection another request
  frees, in which case its dial is given up (`dials abandoned`). The bound
  doubles every 20 ms while requests keep waiting and the dials are held
  up by the network rather than a CPU, up to what keeps a quarter of the
  CPUs busy with handshakes; once a dial has waited 250 ms it keeps growing,
  slowly, whatever the reason. It also doubles every 100 ms (or two round
  trips) while hardly any waiting request gets a connection another one
  freed: a target that closes each connection after its response is soon
  not paced at all. And while no waiting request has been served that way,
  all of them dial at once as long as their handshakes leave a quarter of the
  CPUs free. **The wait is Typhon's, not the target's**, and it is in the
  request's `blocked` phase and its latency. The `paced` phase says how much
  of it there was and in how many requests, run-wide and per step, in the
  summary, the report and `summary.json` (like `retry_after` it is not added
  to the phase total). When it comes to 5% or more of a step's p99 or mean
  latency, and a millisecond, the run gets a warning. **A distant target** still gets every
  connection it needs: at 1,000 requests/s on 2 cores with a round trip of
  50 ms, or 900/s to a target that takes 600 ms, the p99 of a short run is
  about 10 ms above the unpaced one. A rate whose handshakes do not fit waits
  longer: 2,000/s to a target that takes 200 ms, 20 ms away, waited 130 ms on
  average for 1,700 of its first requests, and was warned about. At 6,000/s,
  where the unpaced start missed a quarter of the arrivals, the paced one
  missed none (6% with 150 ms), though either overran the 2 cores for a
  moment. An SLO's `window: "2s.."` leaves the start out.
  **This changes what the target sees**: a cold start opens fewer
  connections, more gradually, than a crowd of new clients would. To test
  the target's own handshake capacity, use `connectionMode: perUser`
  (nobody can wait for another's connection there, so nothing is paced)
  or `maxPendingDials: 0`, which turns pacing off. A number is a fixed
  bound, for cleartext connections and `perUser` too: dials that hang then
  hold their places until they time out (30 s to connect, 10 s to shake
  hands). Cleartext connections are not paced by default. TLS through a
  proxy is, per target: the handshakes cost the same there, and an HTTPS
  proxy's own come on top.
- **`proxy`** is an `http`, `https`, `socks5` or `socks5h` URL (without the
  option, the usual `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY` variables
  apply). If the proxy wants a user name and password, give the whole URL
  as a secret: `proxy: secret://env/LOAD_PROXY`, with
  `LOAD_PROXY=http://user:password@proxy.internal:3128` in the environment
  of every worker (`secret://file/NAME` works too, see "Secrets"). A password
  written into the scenario is stored in the plan and in the evidence
  bundle, and `run` warns about it; a secret's value is in neither, nor in
  errors or `--http-debug`. An empty or malformed secret stops the run
  (exit 3) rather than sending the load past the proxy. An `https://`
  target gets a tunnel, over which HTTP/2 works as without a proxy; the time
  the proxy takes to open it is in the `connect` phase. An HTTPS proxy is
  verified by its own name with the target's `tls` settings; its handshake
  is in the `tls` phase and is counted, so such a connection counts one
  opened and two handshakes.
- **`tls.sessionResumption`** says which new connections resume an earlier
  TLS session (a cheaper handshake) and which make a full one. A session
  is one client's memory of the server. With `perClient`, the default, the
  `shared` pools and an adapter's gRPC connections are one client whose
  later connections resume; with `connectionMode: perUser` each user is a
  client: its reconnects resume, its first connection never does, because
  the server has not seen it before. Every WebSocket and Kafka connection
  makes a full handshake. `shared` lets every connection of the adapter
  resume any session, which models returning visitors; `off` makes every
  handshake a full one.
- **`tls.keyExchange`** is what a handshake offers the server, one name or
  a list: `X25519MLKEM768`, `SecP256r1MLKEM768`, `SecP384r1MLKEM1024`,
  `X25519`, `P-256`, `P-384`, `P-521` (the order does not matter). By default
  Go's current choice applies, which sends a key share for the post-quantum
  `X25519MLKEM768` and one for `P-384`; making them is a large part of a
  handshake's cost. **This changes what the target sees and does**, so set it
  to match your real clients: `[X25519MLKEM768, X25519]` sends the key
  shares Chrome does and is cheaper than the default; `X25519` alone, as
  clients without post-quantum support send, costs the least. A server that
  supports none of the names refuses the handshake.
- **`maxIdleConnsPerHost`** overrides how many idle connections the adapter
  keeps per host, split over the pools (by default, the run's concurrency).
- **`idleConnTimeout`** closes a connection idle that long (default 10s).
  The pool reuses the most recently used connection first, so a steady
  load keeps its connections; the surplus of a burst closes within the
  timeout instead of staying open for the rest of the run. A journey that
  waits longer than this between requests to a host reconnects (its
  `connect` phase shows it); raise the timeout for such low-rate runs.

The summary's `connections` line, the report's Connections table and the
`counters` of `summary.json` say what the run opened, per adapter (`http`,
`grpc`, `grpcstream`, `websocket`): `<adapter>.connections_opened`,
`.tls_started`, `.tls_handshakes` (completed, resumed ones included),
`.tls_resumed`, `.tls_failed` and `.dials_abandoned`. A handshake started
but neither completed nor failed is shown as `unfinished`: the target had
not finished it when the run ended (a handshake fails only after 10 s), or
it was given up with its request. A few are normal; as many as connections
opened means the target accepts connections and does not answer. They count every connection, used or
not. `http.tls_cpu_nanos` (Linux; "s of CPU" in the summary) is the CPU time
the generator spent in handshakes, without the time they waited for the
target or for a free CPU. When it is at least half of the CPU the run used
and a CPU gate failed, the reason says so and names what the scenario can
still change. Other adapters, and evidence from before this counter, have no
measurement: the reason then gives a range and calls it an estimate. The `connect` and `tls` phases count something else: the requests that
waited for a dial of their own ("tls ... in 332 requests"), which can be far
fewer.

HTTP responses are kept for captures only on steps that need them (their
own captures, or a later `bind:` can read them). gRPC streams spread a
target's streams over `connsPerTarget` connections (1 to 1024, default 4;
a journey's streams share one), like unary gRPC.

## Load models

| Workload | Model | Like |
| --- | --- | --- |
| `constant:N/s` | Open loop, evenly spaced arrivals | k6 constant-arrival-rate, JMeter Throughput Shaping |
| `poisson:N/s` | Open loop, random (seeded) gaps | Realistic independent users |
| `ramp:A-B/s` | Open loop, rate moves from A to B across the arrival budget | |
| `stages:` | Open loop, rate follows a piecewise-linear curve over time | k6 ramping-arrival-rate |
| `vus:N[,think=DUR][,rampUp=DUR][,iterations=K]` | Closed loop: N users repeat the journey, optionally started evenly over `rampUp`, each at most K times when `iterations` is set; `think` may be a range such as `1s-3s` | Locust users, JMeter thread groups with ramp-up and a loop count, k6 constant-vus and per-vu-iterations |
| `users:` with `stages` | Closed loop: the user count follows a piecewise-linear target | k6 ramping-vus, Locust load shapes |
| `closed:N` | A fixed batch: all N arrivals are due at t=0 (a burst), none after. Not a closed loop; `run` warns. For N repeating users use `users: {count: N}` | k6 shared-iterations |

Any open-loop workload takes `,weight=W` to scale its rate. Rates and
weights must be greater than 0 (`ramp:0-50/s` is refused; use `stages:` with
`startRate: 0/s` to ramp up from zero).

In a distributed run each worker of a `poisson:` scenario draws its own
seeded stream at the rate divided by the worker count, so a worker's cost
grows with its own arrivals only. The arrival law is the same, but the
per-arrival times differ from a standalone run with the same seed (and
from earlier releases): compare such runs statistically, not arrival by
arrival. `arrival_index` stays unique across the fleet but can have gaps.
A standalone run is unchanged.

Staged profile: ramp from 0 to 200/s over 2 minutes, hold for 10 minutes,
ramp down over 1 minute.

<!-- fragment -->
```yaml
scenarios:
  - name: peak
    startRate: 0/s
    stages:
      - duration: 2m
        target: 200/s
      - duration: 10m
        target: 200/s
      - duration: 1m
        target: 0/s
    inFlight: 512
    steps: [...]
```

A run lasts `hardEnd` (30s when the plan sets none, or `--duration`), not
the length of its stages, so give this plan `hardEnd: 13m` or more. When a
scenario's stages or user ramp last longer than the run, `run`, `local`,
`controller` and `provision` print a warning that names the scenario, and
the arrivals designed after the end are counted as `arrivals.beyond_end` in
the evidence and the summary. A short smoke run of a long profile still
passes; to fail it in CI instead, add `--gate arrivals.beyond_end=lte:0`.

A standalone run's clock starts after setup (setup hooks, data loading,
secrets, adapter start-up), so a slow setup does not eat into `hardEnd`.
Setup is still bounded by the run's length (hard end plus graceful stop),
and `run.json` records how long it took as `setup_nano`. A run with an
absolute `hardEnd`, and a fleet worker, keep the deadline they were given,
so setup comes out of it. A run that offered no load at all is invalid
(`no_load_offered`).

Closed-loop users with a ramp: a fixed count started over a ramp-up, or a
user target that follows stages. Users above a falling target finish their
current iteration and stop.

<!-- fragment -->
```yaml
scenarios:
  - name: shoppers
    users: {count: 50, rampUp: 30s, think: 1s}
    steps: [...]
  - name: wave
    users:
      start: 0
      think: 500ms
      stages:
        - {duration: 1m, target: 100}
        - {duration: 5m, target: 100}
        - {duration: 30s, target: 0}
    steps: [...]
```

`iterations` caps how many times each user runs the journey:
`users: {count: 50, iterations: 10}` runs each of the 50 users 10 times
and then stops it, so the run ends when every user is done or at
`hardEnd`, whichever comes first. A failed iteration counts as one. The
cap is per user, and in a distributed run each worker caps its own users.
The evidence records `vu_iterations_planned`, and `vu_iterations_not_run`
when the run ended before every iteration started. The summary shows how
many of the planned iterations the capped users ran. A run cut short this
way is not invalid by default; add `--gate vu_iterations_not_run=lte:0` to fail it.
`iterations` goes with `count`, not with `stages`
([ADR-021](adr/ADR-021.md)).

Think time and pauses may be ranges: `think: 1s-3s` on users, or a step
`pause: 1s-3s`, waits a uniformly drawn time in the range (Locust's
`between(1, 3)`). The draws are seeded by the plan's `seed`, so a rerun
waits the same way.

Open-loop arrivals are scheduled whether or not earlier ones finished, so a
slow target shows up as latency and missed arrivals instead of quietly
lowering the load (no coordinated omission). Closed-loop users measure what N
concurrent users experience; their iterations do not count toward the
missed-arrival or scheduler-lag gates.

### Concurrency

Open-loop journeys run on an elastic executor pool. It starts at the sum
of the scenarios' `inFlight` ceilings (at most 256) and adds an executor
whenever an arrival waits with none idle, up to the sum of the `inFlight`
ceilings, plus, for a scenario without one, a limit from the memory limit
(the Go memory limit / 64 KiB, between 1,024 and 100,000; 100,000 when no
limit is known). Executors idle for 5 seconds are retired. `--executors N`
on `run`, `worker` or `local` fixes the pool at N instead. Closed-loop
users each run on their own goroutine and do not use the pool.

How long a handed-over arrival waits for an executor is the
`queue_wait_nano` series, and the `p99_queue_wait` gate (5 ms) makes a run
invalid when it is too long: the target then saw less than the plan. With
the elastic pool that happens only when the pool reached a scenario's
`inFlight` (raise it to about rate x latency) or the generator is short of
CPU (add workers).

At `hardEnd` no new arrival or user iteration starts. Journeys in flight
(and arrivals already handed to the executor queue) get a **graceful stop**,
30s by default, to finish; the run ends as soon as nothing is left. Set it
per scenario with `gracefulStop: 10s` (the run uses the largest) or for the
run with `run --graceful-stop 10s` (`0s` cancels at once). When it expires,
journeys still running are counted as `interrupted` and queued arrivals that
never started as missed (`missed_arrival.hard_end`).

An interrupted journey was cut either while it waited for the target (a
request in flight, or an `await` for a reply), or after a last request that
got no answer (a timeout, a connection refused or reset, with `onError:
continue`), or between requests, in think time or a pause. Only the last
kind says nothing about the target. It does not count towards
`interrupted_journey_rate`; it is counted in
`interrupted.between_requests` and shown in the reasons. Closed-loop
sessions with long think times usually end with many of that kind.
To let sessions finish instead, set `gracefulStop` above the journey's p95
duration.

A request still waiting for its answer when the graceful stop expires
(sent before the hard end, unanswered through the whole graceful stop) is
a failed request of error class `cut_off`: it counts in `ops.total`,
`ops.failed`, the step's errors and `error_rate`, Prometheus, OTLP and
`--out-requests`, and its latency is recorded as the time until the cut,
a lower bound. So a target that hangs requests cannot pass with 0%
errors. Every other request the end cuts (with no graceful stop, sent late
in it, or when the run was stopped early by `abortOnFail`, an overload
abort or a signal) is counted only in `ops.cut_off`, outside the request
totals and latency, and shown in the summary as `cut off .. N in flight at
the end, not counted as requests`. `--gate ops.failed.cut_off=lte:N`
bounds the first kind. Per step, `cut_off.<scenario>.<step>.counted` and
`.uncounted` count the two kinds. The bytes and messages a cut request or
stream had exchanged count in `bytes.*` and `messages.*` in both. A distributed run
(`controller`, `worker`, `local`) behaves the same: workers stop new arrivals
at the fleet's hard end, journeys in flight get the plan's graceful stop, and
the controller waits that long after the hard end before it expects uploads.
Only an absolute plan hard end (a Unix-nanosecond `hardEnd`) leaves no graceful
stop.

An op step without a `timeout` gets its adapter's `defaultTimeout` when the
plan sets one (`adapters.http.defaultTimeout`, and so on), else 60s, so a
target that never answers fails the op as `timeout` instead of holding the
journey.

Under `overload: Queue`, an arrival that has to wait for the `inFlight`
ceiling is sent late and counted in `in_flight_ceiling_hit` (a validity
gate), as a drop at the ceiling is under `Drop`.

### Data partitioning

A data source's `partition` decides what each shard of a distributed run
sees: `shard` (the default) deals rows round-robin so shards get disjoint
rows, `unique` splits by the first column's hash after removing duplicates,
and `none` (or `shared`) gives every shard every row. A partitioned source
with fewer rows than shards is loaded with a warning, since some shards get
no rows. `selection: unique` cannot be combined with `partition: none`. A
`generator` range is split by position (value i goes to shard i mod N)
under both `shard` and `unique`: its values are distinct, so the parts are
disjoint and cover the range.

### Live metrics

`run --metrics-listen 127.0.0.1:9464` (and `worker --metrics-listen`) serves
Prometheus metrics during the run: `typhon_requests_total` by scenario,
step, status and error class, the `typhon_request_duration_seconds`
histogram, journeys by outcome, VUs, in-flight ops, bytes sent and received,
dropped arrivals and scheduler lag. Each step's error series exist from the
start at 0, so `rate()` and alerts see the first errors. `--metrics-linger 30s` keeps the endpoint
up after the run so the last scrape sees final values (default 0 for `run`,
15s for `worker`). `--prom-remote-write URL` pushes the same series every 5s
and once at the end. Every run also writes `summary.json` into its evidence
directory; `--junit FILE` writes thresholds and validity signals as JUnit, and
`--out-requests FILE.csv|.jsonl` writes one row per request.
`--otel-endpoint host:port` sends OTLP traces (and metrics, unless
`--otel-metrics=false`) and puts a W3C `traceparent` on requests. Releases
before the current metric set exported `typhon_<counter>_total` and a
`typhon_latency_seconds` summary; those series are gone. Details:
[observability.md](observability.md). `--log-format json` turns stderr into
structured JSON records ([logging.md](logging.md)).

### Arrival cap

A run whose profile schedules more than 100,000,000 arrivals in all (or
whose `--max-arrivals` is above 100,000,000) is refused before any load is
sent, with the number it would schedule, unless you pass
`--allow-high-load`. The cap is a typo guard, not a size limit: a one-hour
soak at 20,000/s (72,000,000 arrivals) runs without the flag, while an
extra zero or two, as in `constant:5000000/s` for 30 seconds, is caught.
In a fleet the cap counts the whole fleet's arrivals. Closed-loop users do
not count toward it. An explicit `--max-arrivals N` caps each scenario at N arrivals:
below what the profile schedules it is honoured, with a warning, and the
arrivals it cuts are counted as `arrivals.truncated` in the evidence and the
summary, so a short run never passes for a full one.

## Verdicts and exit codes

| Code | Meaning |
| --- | --- |
| 0 | Valid run, every objective passed |
| 1 | Valid run, an objective (threshold, enforced SLO) failed, or journeys that no SLO covers failed |
| 2 | Invalid run: the generator could not keep its promises (missed arrivals over 0.1%, p99 scheduler lag over 2 ms, p99 executor queue wait over 5 ms, requests that failed for lack of open files or local ports, more than 5% of journeys cut off at the end with a request in flight or unanswered, no load offered, a worker lost, and so on) |
| 3 | Tool or configuration error, or a setup or teardown hook failed |

The default validity gates are:

| Signal | Limit | Invalid when |
| --- | --- | --- |
| `missed_arrival_rate` | 0.1% (`--gate ci`: 1%) | arrivals due inside the window that never started |
| `p99_scheduler_lag` | 2 ms (`--gate ci`: 10 ms) | the scheduler handed arrivals over late |
| `p99_queue_wait` | 5 ms (`--gate ci`: 20 ms) | handed-over arrivals waited for a free executor |
| `p99_wake_delay` | 5 ms (`--gate ci`: 10 ms) | the generator was too short of CPU to see responses when they arrived (below) |
| `in_flight_ceiling_hit` | 0 | an arrival met a scenario's `inFlight` ceiling |
| `adapter_backpressure_time_fraction` | 1% | arrivals waited because an adapter (Kafka, a sidecar) had its whole credit window of operations in flight and unanswered, usually because the target answered more slowly than the plan sends (a broker quota, a saturated service) |
| `interrupted_journey_rate` | 5% | journeys were cut off at the end with a request in flight, or after a last request that got no answer (journeys cut in think time or a pause after an answered one do not count) |
| `generator_resource_faults` | 0 | a request failed because this machine ran out of open files or local ports (error class `generator_fault`) |

Beyond the gates there is
`no_load_offered` (the plan meant to send load and
nothing was scheduled or started; check that setup does not take the whole
run) and, in a fleet, the worker records below. Those are not gates: a run
that sent nothing cannot pass, so `--gate` cannot turn them off.

Scheduler lag is measured from an arrival's intended time to when the
scheduler hands it to the executor queue; the wait for a free executor is a
separate series, `queue_wait_nano`. With fewer than 100 samples the p99 is
just the largest one, so the lag and queue-wait gates then tolerate a
single sample over the limit (two or more still fail); the reported value
is always the true p99. `interrupted_journey_rate` ignores a single
journey cut with a request in flight or unanswered, and makes a run against a target
that never answers invalid instead of passing. It is the larger of two
rates: journeys cut with a request in flight or unanswered over started journeys for the
whole run, and, with a graceful stop, journeys cut with a request
unanswered through all of it over those started in the last op timeout plus
graceful stop, so a long run's early journeys do not dilute it. Evidence
from before `interrupted.between_requests` existed counts every interrupted
journey ([ADR-038](adr/ADR-038.md)).

**Adapter backpressure.** Kafka and sidecar adapters take at most a credit
window of operations at once. An operation the run timed out is answered
`timeout` at once, but if the adapter cannot stop its work (a Kafka record
already in a produce request that a broker holds back for its quota) the
work keeps its credit until it finishes, because it still occupies the
adapter's client; releasing it would let the run pile unbounded work onto
an adapter that cannot shed it. New operations then wait in the adapter's
queue and may time out without being sent. So a high
`adapter_backpressure_time_fraction` with many timeouts points at the
target (see the `done late`, `unanswered` and `kafka quota` lines), not at
the generator's CPU.

**Generator wake delay.** Latency runs from a request's intended time to
the moment its executor sees the response, so a response that sits
readable on its socket while the generator's goroutines wait for a CPU is
counted as the target's time. Scheduler lag and queue wait only cover the
time before a request is sent. Every run on Linux therefore measures its
wake delay: a kernel timer that becomes readable at a known time through
the network poller that delivers responses, read by one goroutine and
handed to another, as an HTTP or gRPC response is; the series
`wake_delay_nano` records how late the second one ran. It runs for
closed-loop runs too. The summary shows its p99, max and p50 under
GENERATOR (`wake delay`), the HTML report under Generator health, and
`summary.json` under `metrics.wake_delay_nano`. Read it as a lower bound
of what the generator added to the latency tail: on 2 cores at 15,000
req/s its p99 was 0.8-1.9 ms while the reported p99 was 3.4-9.5 ms above
the server's own. On an otherwise idle machine it stayed at 0.1-0.7 ms
from 1,000 to 15,000 req/s; with the generator saturated it reached
37-55 ms.

A p99 over 5 ms makes the run invalid (`p99_wake_delay`, [ADR-037](adr/ADR-037.md));
`--gate ci` allows 10 ms. Between 2 and 5 ms the run stays valid and the
summary warns ("Generator wake delay p99 was ..."): the tail carries a
little of the generator's own delay. The gate sits above the scheduler
lag's 2 ms because other processes on the machine move the wake delay
more: a healthy generator on a busy machine (Typhon's own test suite
running beside it) read up to about 3 ms, where a 2 ms gate made eight
valid runs invalid, while a saturated generator reads 37 ms and more. In
a fleet the gate is judged per worker like scheduler lag, and the warning
reads each worker's own p99 and names the worst worker, since one
saturated worker is diluted in the merged series.

The probe runs in the Typhon process, so it covers the HTTP, gRPC,
WebSocket and Kafka adapters built into it, and not the separate processes
of sidecar adapters (Pub/Sub, Temporal, SQL and your own). A sidecar short
of CPU adds its delay to the latency of its operations while
`p99_wake_delay` stays low: at 1,000 to 1,500 operations a second on two
cores, the reported p99 of Pub/Sub and Temporal was 5 to 6 ms above the
server's own with a wake delay p99 of 1.2 ms. For such steps watch the
sidecar's CPU, leave it spare cores, and compare with the target's own
timing where you can.

It is Linux only: elsewhere (or where the probe's kernel timer cannot be
created) the series is absent. The default gate then passes and the
validity table says "not measured"; a gate you set with `--gate
p99_wake_delay=lte:LIMIT` fails as not measured instead, which makes the
run invalid with a reason that says so rather than passing on no
samples. In a fleet a worker that measured nothing is judged the same
way. `--gate p99_wake_delay=off` drops the gate.

A failed request whose cause is the generator (`EMFILE`, `ENFILE`,
`EADDRNOTAVAIL` or `EADDRINUSE` from Typhon's own dial, socket or file
call) never counts against the target: the run is invalid instead. A
target's error text that says "too many open files" is the target's
failure.

Invalid does not mean the target was fine. A target that hangs keeps its
connections open until this machine has none left, and the run ends with the
same `generator_resource_faults` as an overloaded generator. The timing
gates tell them apart: when scheduler lag, queue wait and wake delay were
all healthy, the reason says so and points at the target's latency.

A latency objective (p50 to p999, min, max, mean) on a step whose every
request failed fails, even when the failures were fast: it timed failures
only, so the reason says a latency objective needs successful requests.
With at least one success it reads every sample, failures included. The
summary adds a `└ succeeded only` row with the successful requests'
percentiles under a step with errors, and the HTML report has `p95 ok` and
`p99 ok` columns. A `count` threshold counts every operation of the step,
including failures that never got a latency sample.

The JSON verdict that `run` and `report` print, and `summary.json`, carry
`exit_code`, `invalid`, `objective_fail` (an objective failed) and
`journey_fail` (journeys that no SLO covers failed a run whose objectives
all passed). Read `exit_code` to gate CI. A run stopped by `abortOnFail` is
an objective failure.

The evidence directory holds the plan, counters, HDR histograms per metric,
`validity.json`, `objectives.json` and `summary.json`. `typhon report
<dir>` recomputes the verdict from it and prints it as JSON, `--text`
prints the readable summary again (on stderr), and `report <dir> --html
out.html` writes a self-contained HTML report (charts over time, per-step
latency table, status codes, thresholds; `--apdex-t` sets the APDEX
threshold, default 500ms, and `--title` the page title). It works on a
single-run directory and on a distributed run's
`<evidence-dir>/<plan>-<time>-<suffix>` (or its `merged/`) directory. See
[reporting.md](reporting.md) for everything the report holds and
[observability.md](observability.md#summaryjson) for `summary.json`.

Durations and rates are over the **send window**: from the start to the
hard end (or to the natural finish when every user was done earlier). The
graceful drain after it, while journeys in flight finish, is shown
separately (`+ 2s drain` in the summary header, a "Drain" row in the
report) and is not in any rate. `run.json` records `send_window_nano` and
`drain_nano`, and `summary.json` `send_window_s` and `drain_s`;
`duration_s` stays the whole collection window. Peak in flight and peak
VUs are true high-water marks within each interval, not the readings at
its end.

While a run executes, stderr shows a progress line: elapsed / total,
requests per second and p95 over the last window, errors so far, journeys
in flight and missed arrivals. It refreshes in place on a terminal and
prints every 5 seconds otherwise; `--quiet` turns it off. The last line,
printed when the load ends, shows the run's mean rate (`req/s mean`)
instead of the last fraction of a second.

Request rates (the progress line's mean, the summary's TRAFFIC line, the
report's Throughput, `typhon history compare`) count requests that left
the generator. A request that failed on this machine (error class
`generator_fault`, such as no free file descriptor) never reached the
target: it still counts in `ops.total` and the errors, and the summary
lists it as `not sent`.

### SLOs, error budgets and burn rate

Thresholds judge one statistic. `slos:` states service level objectives
the SRE way: an SLI (good events over valid events), an objective, and
the error budget the objective leaves.

<!-- fragment -->
```yaml
slos:
  - name: pay-availability
    scenario: checkout
    step: pay              # omit to judge the scenario's journeys
    sli: availability      # good: the op (or journey) succeeded
    objective: 99.9%
  - name: pay-latency
    scenario: checkout
    step: pay
    sli: latency           # good: succeeded within threshold
    threshold: 300ms
    objective: 99%
    window: "30s.."        # optional, step SLOs only (skip the warm-up)
  - name: checkout-journeys
    scenario: checkout
    sli: availability
    objective: 99.5%
    enforce: false         # report only
```

Each SLO is an **SLA** by default: missing its objective fails the run
(exit 1) in a standalone and a distributed run alike. `enforce: false`
keeps it as a reported SLO that never fails the run.

Rules the compiler checks:

- `name` is 1 to 64 letters, digits, `_`, `.` or `-`, unique in the plan.
- `scenario` names a scenario; `step`, when set, names one of its op steps.
  Without `step` the SLO judges the scenario's journeys.
- `objective` is above 0% and below 100% (100% leaves no budget), as a
  percentage or a fraction (`0.999`).
- `threshold` is required for `sli: latency` and refused for
  `sli: availability`.
- `window` (such as `30s..` to skip the warm-up) is for step SLOs only.

What counts:

- Valid events are a step's operations, or a scenario's completed and
  failed journeys (interrupted journeys are left out).
- A failed event is never good. For a latency SLI the run counts the
  operations that succeeded within the threshold exactly, in the counter
  `<scenario>.<step>.latency_nano.slo_good.<threshold ns>`.
- An enforced SLO with no valid events fails the run (nothing showed the
  objective was met); a report-only one shows "no data" and passes.

**The error budget replaces "any failure fails the run".** Without SLOs a
single failed journey fails a passing run (exit 1). A scenario that has an
SLO (on itself or on one of its steps, enforced or not) is judged by it
instead: failures within the budget pass. Failed journeys of a scenario
without an SLO still fail the run.

The end-of-run summary, the HTML report and `summary.json` (`slos`) show
for each SLO the attained SLI, the **error budget** ((1 - objective) x
valid events), how much of it the run consumed and when it ran out, and
the **burn rate** (the error rate over the rate the budget allows: 1x spends
exactly the budget over the run) over time.

Two **multi-window burn-rate alerts** follow the Google SRE workbook. An
alert fires when the burn rate over a long window and over a short window
(1/12 of the long one) are both at least its factor:

| Alert | Factor | Long window | Means |
| --- | --- | --- | --- |
| fast | 14.4x | 1/36 of the run | in production this rate pages: it spends a 30-day budget in about 2 days |
| slow | 6x | 1/12 of the run | in production this rate opens a ticket: a 30-day budget in 5 days |

The factors are the workbook's; the windows are fractions of the run (the
workbook's are hours of a 30-day period). So an alert can fire on a run
whose SLO is met: a fast alert that fires has spent at least 40% of the
run's budget in its window, a slow one at least 50%. A window needs at
least 10 valid events to be judged. Alerts are reported, never gates.

### Failures and checks in the summary

The summary splits failed journeys by reason and step, for example:

```text
failures     assert=3, data_exhausted=1
               assert at done (scenario.yaml:42): 3
checks       98.5% (985/1000)
  ok   has_token 100.0% (500/500)
  FAIL slot1 != "" 97.0% (485/500)
```

Reasons are `assert`, `capture_missing`, `op_failed`, `await_timeout`,
`expr_error`, `data_exhausted` and a few engine-level ones; the evidence
counters are `journey.failed.<reason>[@<step>]` and `checks.*`. `op errors`
counts failed requests, including ones a step allowed with
`onError: continue`.

In the evidence counters (and `summary.json`'s `counters`), `ops.total`,
`ops.ok` and `ops.failed` count requests; `started`, `completed`,
`interrupted` and `journey.failed` count journeys. `ops.completed` and
`ops.errors` are older names that, despite the prefix, count completed and
failed journeys. They keep that meaning in `summary/v1`; use `completed`
and `journey.failed` instead.

### Run options

| Flag | Effect |
| --- | --- |
| `--duration 2m` | Override the plan's `hardEnd`. |
| `--gate ci` | Loosen the timing gates for shared CI runners: p99 scheduler lag 10 ms, p99 queue wait 20 ms, p99 wake delay 10 ms, missed arrivals 1%. |
| `--gate signal=lte:LIMIT` / `--gate signal=off` | Change or drop one validity gate (`missed_arrival_rate`, `p99_scheduler_lag`, `p99_queue_wait` and `p99_wake_delay` in ns, `in_flight_ceiling_hit`, `adapter_backpressure_time_fraction`, `interrupted_journey_rate`, `generator_resource_faults`), or add one on a counter such as `arrivals.truncated`, `arrivals.beyond_end`, `vu_iterations_not_run`, `ops.cut_off`, `ops.failed.cut_off`, `interrupted.between_requests` or `ops.completed_after_timeout`; the others keep their defaults. `no_load_offered` and the fleet records (`missing_worker_evidence`, `worker_failover`, `late_worker_start_seconds` and so on) are not gates and cannot be changed this way. |
| `--executors N` | Fix the executor pool at N journeys instead of the elastic default. |
| `--allow-high-load` | Run past the 100,000,000-arrival typo guard. |
| `--allow-low-fd-limit` | Run even when the journeys that each hold a connection do not fit under the open-files limit (see [Running at enterprise scale](#running-at-enterprise-scale)). |
| `--history DIR` | Append the run's summary to `DIR/history.jsonl`; `typhon history list DIR` prints them. |
| `--out DIR` | Evidence directory. A directory that is not empty is refused unless `--force`, so earlier evidence is never mixed in. |
| `--http-debug[=N]` | Print the first N (default 10) HTTP exchanges to stderr, with secrets, credential headers, query parameters and JSON or form fields redacted and bodies cut at 2 KiB. |

Gate limits must be finite. Use `ops.status.<code>` with a nonzero native
status code, `ops.failed.<class>` with a known error class, or
`missed_arrival.<cause>` with a known miss cause. Custom sidecar error classes
outside the built-in list remain in evidence but cannot be used as gates.
`socket_errors` counts failures classified as `transport`, `socket` or
`generator_fault`. The backpressure gate measures the fraction of worker time
spent waiting for adapter credits. Overlapping waits on a worker count once.

Use a dedicated evidence directory. With `--force`, Typhon checks the
previous bundle's file digests and refuses unrelated files. Keep custom reports
outside that directory.

`run`, `validate`, `plan` and `capacity` also accept a compiled `plan.pb`
(from `typhon compile`); its digest is checked before it runs, and it
cannot be combined with YAML files. When a step's URL names a host that is
missing from `allowHosts` and stdin is not a terminal, the run stops with exit
3 before any load:
`targets not allowlisted: HOST (use --allow HOST or add it to allowHosts)`.
This covers every HTTP and WebSocket step whose URL has a literal host,
whatever else the step sets (headers, body, `json`, `query`, `form`). A host
that comes from a slot is only known per request: an unlisted one fails that
request with error class `rejected`.

### Lab mode (`--lab`)

`--lab` is for a laptop or a test lab, never for a run against a shared
environment. It does three things, and only these:

- **Lab targets.** Typhon always refuses link-local addresses (such as
  `169.254.x.x`) and cloud metadata addresses, even when they are in
  `allowHosts`. With `--lab`, a host that is also allowlisted may resolve
  to one. Unspecified and multicast addresses stay refused. Loopback and
  `localhost` never need `--lab`.
- **Stand-ins.** Kafka with no brokers configured, and the Pub/Sub and
  Temporal sidecars without their backend option (`project`, `http`), get
  an in-memory stand-in and a warning instead of stopping the run with
  exit 3.
- **Unpinned sidecars.** A sidecar adapter binary that is not pinned in
  `adapters.lock` runs, with a warning. A binary whose digest differs from
  its pin is still refused ([adapters.md](adapters.md#pinning-adapterslock)).

`run`, `debug`, `capacity`, `worker` and `local` take `--lab`; `local --lab`
passes it to every worker process.

## Distributed runs

### On one machine, or a few, in one command

`typhon local` is the lightweight way to go distributed: no Kubernetes,
no secrets to manage. It starts a controller in-process and worker
processes on this machine (one per core, up to 8, by default), shards the
plan across them, merges their evidence and exits with the fleet verdict:

```bash
typhon local checkout.yaml --processes 4
```

Separate processes spread the load over cores and each gets its own
connection pools and garbage collector, as Locust's `--processes` does.
The processes share the cores rather than each sizing its Go runtime for
all of them: each gets `GOMAXPROCS` = its share of the usable cores (at
least 1), and adds one P for its timing thread while the load runs, as
every run does (see [Sizing one generator](#sizing-one-generator)).
Usable cores are the CPU affinity (`taskset`, cpusets) capped by the
cgroup CPU quota, which also sets the default `--processes`. With 3
processes on 3 cores each gets 1, and 2 while the load runs; before, each
got 3, and the 9 runtimes made GC pauses several times longer. A `GOMAXPROCS` you set in the
environment is passed to every worker unchanged. More processes than cores
is warned about: they compete for the cores and the run may go invalid on
scheduler lag. Remote workers size their own runtime.
To add other machines, give them slots with `--remote`; the command prints
what each machine runs, with a join token good for this run only:

```bash
typhon local checkout.yaml --processes 4 --remote 2 --listen 0.0.0.0:9090 --advertise 10.0.0.5:9090
# printed for you, run on each remote machine from a copy of the scenario files:
typhon worker --controller 10.0.0.5:9090 --token '<join token>' --subject <unique name> checkout.yaml
```

The printed line is shell-quoted (the join token contains `|`), so paste it
as is and replace only `<unique name>`.

`worker` takes [`--lab`](#lab-mode---lab) like `run`, and `local --lab`
passes it to every worker process. A plan with a sidecar adapter (see
[adapters.md](adapters.md)) needs the adapter binary and `adapters.lock` on
every worker machine too.

Remote machines need the same scenario and data files and the same
Typhon build; the controller refuses a worker whose build or data
digest differs from the rest of the fleet. A worker process that dies after
the start leaves the others to finish, and the verdict is invalid (exit 2)
unless `--max-lost-share` tolerates it (see [Lost workers, quorum and
spares](#lost-workers-quorum-and-spares)).
Local worker processes talk to the controller over loopback only. With
`--remote` (or `--listen` on a non-loopback address) the controller is
reachable from the network: pass `--tls-cert`/`--tls-key` (and
`--tls-client-ca` for mutual TLS), or `local` prints a loud plaintext
warning. The printed join token expires after `--join-ttl` (24h). `local`
also prints a viewer token to paste into the dashboard.

Each run's evidence goes to a directory of its own under `--evidence-dir`
(default `evidence`): `<plan>-<UTC time>-<suffix>/`, with the worker
bundles under `workers/` and the merged evidence under `merged/`, for
example `evidence/checkout-20261219T101500Z-3fa2c01b/merged`. The path is
printed as `merged evidence: ...`. A second run of the same plan never
touches the first one's, and nothing is ever removed, so prune old
directories yourself. Merged `run.json` and `fleet.json` carry that id as
`run_id` and the plan name as `run_name`; `--history` records the id.

`local` takes `run`'s `--duration`, `--gate`, `--allow`, `--lab`, `--html`,
`--apdex-t`, `--history`, `--executors`, `--allow-high-load`,
`--allow-low-fd-limit`, `--out` (a copy of the
merged evidence) and `--force`: as with `run`, a non-empty `--out` is
refused before the run starts unless `--force` replaces an earlier run's
evidence there; `--max-arrivals 0` schedules what the profile needs, as in
`run`. `--metrics-listen-base 127.0.0.1:9465` gives worker process i its own
`/metrics` on port 9465+i, and `--otel-endpoint` (with the other `--otel-*`
flags) is handed to every worker process. Ctrl-C or SIGTERM stops the
load, merges what the workers measured and exits 2 (an interrupted run is
invalid); a second signal quits at once. Worker processes run in their own
process group and die with `local`, even if it is killed outright (Linux).

### Controller and workers

One controller shards the plan across workers; each worker runs its shard
and uploads evidence; the controller merges histograms and computes one
fleet verdict.

Try it on one machine first. This copy-paste form runs over loopback
without TLS, with the [starter scenario](#try-it-locally) and
`typhon mock-server` running:

```bash
# terminal 1: the controller waits for 2 workers, runs, and exits with the verdict
export TYPHON_SECRET=$(openssl rand -hex 32)
typhon token --role worker --subject worker-1 > worker-1.token
typhon token --role worker --subject worker-2 > worker-2.token
typhon controller scenario.yaml --workers 2 --auto
# terminal 2 and terminal 3, from the same directory; workers never hold the secret
TYPHON_TOKEN=$(cat worker-1.token) typhon worker scenario.yaml --controller 127.0.0.1:9090
TYPHON_TOKEN=$(cat worker-2.token) typhon worker scenario.yaml --controller 127.0.0.1:9090
```

The controller listens on `127.0.0.1:9090` by default, so only this
machine can reach it. For workers on other hosts, listen on a reachable
address and turn on TLS, since tokens and evidence cross the network:

```bash
export TYPHON_SECRET=$(openssl rand -hex 32)
typhon controller checkout.yaml --workers 4 --auto \
  --listen 0.0.0.0:9090 --max-arrivals 200000 \
  --tls-cert server.crt --tls-key server.key
# where the secret lives, mint one token per worker, so workers never hold it
typhon token --role worker --subject worker-1 > worker-1.token
# on that worker host
TYPHON_TOKEN=$(cat worker-1.token) typhon worker checkout.yaml \
  --controller ctrl:9090 --tls-ca ca.crt
```

`server.crt` and `server.key` are a PEM certificate and key for the name
workers dial (`ctrl` here), and `ca.crt` is the CA that signed it. Use your
own CA or a tool such as cert-manager or `openssl`; `typhon provision`
makes them for you on Kubernetes. When the certificate's name differs
from the address workers dial, pass `worker --tls-server-name NAME`.
`--tls-client-ca` on the controller, with `worker --tls-cert` and
`--tls-key`, adds mutual TLS. A worker retries registration for two
minutes, silently, while the controller is not up.

`--max-duration` caps the plan's hard end and `--max-vu` caps the sum of
its scenarios' `inFlight` ceilings; the controller refuses a plan over
either.

Workers speak ConnectRPC to the controller over HTTP/2 (h2c without TLS).
A worker whose connection drops reconnects with the same identity, and
every heartbeat acknowledgement repeats the run state (started, paused,
stopped), so a command lost with the old connection still takes effect
within a heartbeat.

A worker's lease lasts `--lease-ttl` after its last heartbeat (default:
three heartbeats, at least 5s, plus 1s per 100 workers past 100, at most
15s, so 9s for 500 workers); then its slot fails over and the verdict is
invalid unless `--max-lost-share` tolerates it. `--workers` must be at
least 1. Pausing skips arrivals (and
closed-loop users' iterations, counted as `vu_paused_nano`), so a run that was
paused is invalid (`paused_arrival_rate`) unless the controller runs with
`--allow-pause`. SIGINT/SIGTERM stops the load, merges the
uploads and exits 2; interactive input that ends while the run is live
aborts it. `--gate`, `--html`, `--apdex-t` and `--out` apply to the merged evidence;
`--out` must be empty or new unless `--force` replaces an earlier run's
evidence there, as in `run`, and is checked before the run starts. The
auth secret must be at least 32 bytes. Controller state is in memory: a
controller restart loses the run, unless it was started with `--resume`
(strict executions: see [strict executions](strict-execution.md#controller-restart---resume);
other runs: below).

`controller --resume --evidence-id ID` (without `--execution-id`) makes a
run survive a controller restart (ADR-032). The run keeps a small journal
under `<evidence-dir>/<ID>/journal/`: the plan digest and every option the
verdict depends on (`open.json`), the start instant and the started roster
with each worker's fencing token (`start.json`, written before any worker
is told to start), the run state (paused, interrupted, aborted), each
controller outage, and a receipt beside every stored bundle. Start the
controller again with the same `--evidence-id`, `--evidence-dir`,
`--secret`, plan and options and it carries on: workers keep their load
through the outage until the hard end and its graceful stop (they wait out an outage of up to the
hard end plus 10 minutes), reconnect, and upload; uploads made before the
outage count. The verdict records `controller_outage_seconds` and
`fleet.json` `controller_outages` and `"resumable": true`. A restart with
another plan, options, build or secret, or of a run that never started,
finished or was aborted, is refused (exit 3); so is an `--evidence-id`
whose directory has no journal. The price: a resumable run never hands a
started slot to another worker. Every slot must be held at the start; a
worker that registers after it, spares included, is told `run is started`
(a spare exits 0); and a worker lost after the start is not failed over,
its slot is missing (`missing_worker_evidence`, and `lost_load_share` is
stated). A worker whose lease lapsed while the controller stayed up (a
network partition between the two, not the target) keeps its load too:
when it reaches the controller again it renews its lease at its own
fencing token and uploads, and its slot counts. A slot that never
uploads may therefore have sent its whole share, so the run is invalid
(`autonomous_slot_unaccounted`, with the slots under `fleet.json`
`autonomous_unaccounted_slots`) whatever `--max-lost-share` says; strict
executions with `--resume` are judged the same way, and `collect` agrees.
A controller that resumes with `--auto` waits for uploads at least the
lease TTL plus 10 seconds after it is back, even past `--finish-grace`
(never past the workers' own upload window). The same build must resume
a run: a binary that does not report its build is refused. `typhon local`
and `controller serve` do not resume runs.

After the hard end and the graceful stop the controller waits
`--finish-grace` for the uploads (default 2 minutes plus 250 ms per
worker; `local`: 1 minute plus 250 ms per worker), then finishes with what
arrived and the verdict is invalid. It reads `--max-concurrent-uploads` at
a time (default one per CPU, 4 to 16); the others queue and keep their
place for up to 30 minutes while their workers keep their leases.
Workers upload in 4 MiB chunks, each checked by SHA-256; the controller
checks the worker's lease first and writes the chunks to disk as they
arrive (a strict execution then reads the complete bundle back to check
it). `--max-upload-mib` (256),
`--max-bundle-mib` (1024, decompressed) and `--max-bundle-series` (4096)
bound one worker's bundle. With `--shared-upload-dir DIR` on the
controller and `worker --shared-upload-dir DIR` on workers that mount the
same volume at the same path, a worker writes its bundle there and sends
only a `file://` reference and its SHA-256; the controller reads nothing
outside `DIR`.

Heartbeats also measure each worker's clock against the controller's, NTP
style. Workers shift the scheduled start and hard end onto their own clock,
so shards line up even when host clocks disagree. The controller schedules
the start 2 s after Start (500 ms for a single worker), and each worker
runs its setup (hooks, data loading, adapter start-up) in that lead and
then waits for the shared start. A worker whose setup runs past the start
sends the arrivals already due at once, with their lag from the intended
time counted in scheduler lag; one more than a second late skips them and
the verdict reports `late_worker_start_seconds`. The offsets show in the
dashboard, `/api/status`, `/metrics` and `merged/fleet.json`; pass
`--max-clock-skew 20ms` to make the verdict invalid when a worker's offset
is unmeasured or uncertain by more than that.

On Kubernetes, render Jobs instead:

```bash
kubectl create secret generic typhon-auth --from-literal=secret=$TYPHON_SECRET
typhon provision checkout.yaml --image ghcr.io/dipjyotimetia/typhon@sha256:<digest> \
  --workers 4 --namespace load --mint-join-token --out run.yaml
kubectl apply --server-side -f run.yaml
```

Use `kubectl apply --server-side`: client-side apply copies each object into
an annotation capped at 256 KiB, so a larger scenario ConfigMap fails
(`provision` warns above 256 KiB). `provision` also warns when the image is
not pinned by digest. Warnings and the cleanup command go to stderr and into
the manifest's comment header.

A plan that schedules more than 100,000,000 arrivals in all needs
`provision --max-arrivals N` (with `--allow-high-load` above 100,000,000)
or `--allow-high-load`; without them `provision` warns, because every
worker would refuse its shard.

`provision --min-workers K` and `--spare-workers k` render a quorum start
and standby worker pods (see [Lost workers, quorum and
spares](#lost-workers-quorum-and-spares)); with `--min-workers` the worker
pods are sized for a K-way share. With `--strict`, `--min-workers` seals
the fleet before the workers prepare and spares only fill a slot before the
start. `provision --max-lost-share F` passes the tolerance to the
controller, and `--prepare-timeout` a strict quorum's preparation bound. A
strict render with spares, a quorum or `--max-lost-share` runs every worker
pod with `--spare` and lets the worker Job outlive a failed pod, so one lost
pod does not stop the rest of the fleet.

Only the controller pod holds the secret. Worker pods hold a join token,
which can do nothing but register workers of this one run; each pod
registers under its pod name and gets a worker token of its own back.
`--mint-join-token` writes the join Secret into the manifests. To keep it out
of them, create it yourself and leave the flag off:

```bash
kubectl create secret generic typhon-<run id>-join \
  --from-literal=token=$(typhon token --role join --subject <run id>)
```

Join tokens expire (`--ttl`, default 24h; one from `--mint-join-token`
lasts the run's `hardEnd` plus 2h when that is longer, so a replacement pod
can still join a long soak) and carry a per-run nonce that
`typhon token` prints on stderr (`--nonce` sets it instead of a random
one); give it to the controller as
`--join-nonce` (or `TYPHON_JOIN_NONCE`) so a token minted for an
earlier run of the same name cannot join. `--mint-join-token` does this for
you. Registrations stop at the expected worker count; a replacement gets a
slot only after a holder's lease is lost. `typhon token --ttl` also
gives viewer, operator and worker tokens an expiry.

The run id is the scenario's `name:` field. Object names carry it
(`typhon-<run id>-controller`, `-worker`, `-scenarios`), so several runs
can share a namespace.

The manifests read three Secrets they do not create: the auth secret
(`--secret-name`, default `typhon-auth`, key `secret`), the join token
(`--join-secret-name`, default `typhon-<run id>-join`, key `token`; written
for you with `--mint-join-token`) and, with `--correlator`,
its bearer token (`--correlator-secret`, default `typhon-correlator`, key
`token`, given to the correlator as `TYPHON_CORRELATOR_TOKEN`).

Workers do not use the standalone correlator yet: each worker keeps its own
in-process correlator, so a callback delivered to the `--correlator` Service
never reaches a waiting journey, and its await step times out. Deliver
callbacks to the worker instead until this is wired. `--correlator` renders a
Service and a Job, and `--strict` refuses it.

For CI, `provision --strict` renders a *strict execution* instead: an
opaque execution id replaces the scenario name as the run id, the
controller claims the execution once on a volume of its own, commits each
worker's bundle and the final verdict there, and `typhon collect` reads
the verdict back even after every pod is gone. Rerunning the same scenario
never clears an earlier execution's evidence.
`collect --expect-execution-id ID` refuses evidence of any other
execution. See [strict executions](strict-execution.md).

Security defaults:

- **TLS.** `provision` generates a throwaway CA and a certificate for
  `typhon-<run id>-controller.<namespace>.svc` into the Secret
  `typhon-<run id>-tls` (the CA key is discarded). The manifest then
  holds a private key, so `--out` writes it owner-only; render a fresh one
  per run. Bring your own with `--tls-secret` (cert-manager layout:
  `tls.crt`, `tls.key`, `ca.crt`). `--insecure-plaintext` keeps the old h2c
  transport and prints a loud warning. Workers mount only `ca.crt`.
- **NetworkPolicy.** The controller and correlator admit only this run's
  worker pods. Workers admit nothing, except metrics scrapers named with
  `--metrics-namespace monitoring` and/or `--metrics-pod-labels
  app.kubernetes.io/name=prometheus` (which may also scrape the controller).
  `--correlator-allow-namespace <ns>` lets the system under test deliver to
  the correlator. Egress is not restricted. `kubectl port-forward` to the
  dashboard still works.
- **Pods** run as the image's nonroot user under the "restricted" Pod
  Security Standard with a read-only root filesystem and no service-account
  token.
- **Resources.** Every container has requests and limits, sized from the
  load. A worker asks for 250m CPU plus 2m per journey in flight or user
  plus 1m per 5 arrivals/s of its share (closed-loop users with a think
  time add their most iterations/s), and memory for its users, journeys,
  arrival rate and interval histograms, up to 8 CPUs and 8Gi; its limit is
  twice the request. The controller's memory grows with the worker count,
  the series and the run length (it merges every worker's evidence), and
  its CPU limit is 2 up to 50 workers, 4 up to 200, 8 beyond. Each Job's
  deadline grows with the run, the worker count and the estimated merge
  time. Override with
  `--worker-resources requests.cpu=2,limits.memory=4Gi` and
  `--controller-resources ...`.
- **Placement and identity.** `--node-selector pool=load`, `--tolerations
  dedicated=load:NoSchedule` (repeatable) and `--priority-class` apply to
  every pod. `--service-account` sets the worker pods' service account for
  IRSA, GKE or Azure Workload Identity (the token is not automounted; the
  identity webhooks project their own).
- **Logs.** Controller and worker pods log JSON records
  (`--pod-log-format text` keeps the human lines); see
  [logging.md](logging.md).
- **Health and metrics.** The controller has TCP readiness and liveness
  probes on its port. Workers serve Prometheus metrics on port 9464 (port
  name `metrics`, label `app.kubernetes.io/name=typhon`).
  `--service-monitor` adds a headless worker metrics Service and a
  Prometheus Operator ServiceMonitor for workers and controller.

Lifetime and cleanup: a PodDisruptionBudget holds off node drains for the
controller and worker pods (both Jobs with a deadline, so a drain is never
blocked for longer than the run). Worker pods lost to a disruption are
replaced without using their crash budget. The correlator is a Job that is
stopped at the run's deadline (it then shows `DeadlineExceeded`, which is
expected). Finished Jobs are removed after an hour (workers, correlator) or
a day (controller). Static YAML cannot point an ownerReference at a Job, so
every object carries `typhon/run-id=<run id>`; delete a run with:

```bash
kubectl delete -n load job,service,configmap,secret,poddisruptionbudget,networkpolicy -l typhon/run-id=<run id>
```

(`provision` prints the exact command, including any claim or ServiceMonitor
it rendered.)

Evidence: the controller writes evidence to an emptyDir, which is gone the
moment the controller container exits. So by default the controller lingers
for `--linger 10m` after the verdict (its dashboard and `/metrics` stay up;
the Job completes, with the verdict code, when the linger ends or the pod
gets SIGTERM). To keep evidence beyond the pod, render a per-run claim with
`--evidence-size 1Gi` or name an existing one with `--evidence-claim`, and
read it from a helper pod that mounts the claim. The image is distroless
(no `tar`), so `kubectl cp` from the controller container does not work.

The scenario files ship in a ConfigMap together with the files they
include and their csv and jsonl data sources, laid out as they are on disk,
so relative paths resolve the same way in the pods (1 MB in all; build
larger data into the image).

While a run is live, the controller's address also serves a dashboard at
`/` (paste a token from `typhon token --role viewer --subject you`), `GET /api/status` as JSON, and Prometheus gauges at
`/metrics`. Operators can stream the same status with the `WatchRun` RPC
from any Connect or gRPC client. Each message is a `WatchRunResponse` with
the status under `status`; the request's `interval` is a Duration (`"1s"`,
the default; at least 50ms), for example:

```bash
buf curl --protocol grpc --header "Authorization: Bearer $TOKEN" \
  --data '{"interval": "1s"}' \
  http://ctrl:9090/typhon.worker.v1.WorkerControlService/WatchRun
```

`/api/status` (and each `WatchRunResponse.status`) is
`typhon.worker.v1.RunStatus` in protojson form, with every field present:
`phase` is an enum name such as `RUN_PHASE_RUNNING`, times are RFC
3339 strings (`startTime`, `hardEndTime`, each worker's `leaseExpireTime`
and `lastHeartbeatTime`), each worker's lease is `leaseState`
(`LEASE_STATE_ACTIVE`, `LEASE_STATE_EXPIRED`, `LEASE_STATE_RELEASED`), a
worker's `slot` is absent when it holds none, an unset time is `null`, a
worker without a lease has `leaseState` `LEASE_STATE_UNSPECIFIED`, and
`exitCode` is absent until the verdict exists. Counts end in `Count`
(`slotCount`, `uploadedSlotCount`, `preparedSlotCount`, `failoverCount`,
`fleet.requestCount`, `fleet.errorCount`, a worker's
`progress.completedOpCount`) and 0-based positions in `Index`
(`shardIndex`, `vuShardIndex`).

The dashboard shows the fleet's true p50, p95 and p99 over the last 10
seconds, merged from latency histograms the workers send with their
heartbeats (within 1.6% of the exact value), next to the worst worker's
p95, and the same per step for the `--live-steps` steps with the most
requests (default 10, at most 100, 0 turns it off). `/api/status` has them
under `fleet` (`p50Nano`, `p95Nano`, `p99Nano`, `steps`), and `/metrics`
as `typhon_controller_fleet_latency_seconds` and
`typhon_controller_fleet_step_latency_seconds`. Until a worker has sent a
histogram the fleet percentiles show `-`. The status is
at most 250 ms old. The verdict always uses the exact merged evidence.

The controller Job exits with the fleet verdict code. A worker that dies
mid-run is replaced, but the run is judged invalid (exit 2), because part of
the load was not offered as planned, unless `--max-lost-share` tolerates
it.

### Lost workers, quorum and spares

By default every lost worker makes a fleet invalid: a slot that failed
over after the start (`worker_failover`) or never uploaded
(`missing_worker_evidence`). Three options trade that for availability on
large fleets. `--max-lost-share` and `--min-workers` are on `controller`,
`local` and `provision`; spares are `worker --spare`, or
`--spare-workers` on `local` and `provision`:

- **`--max-lost-share F`** (0 to below 1) tolerates lost workers while the
  share of the plan's load they owned over the windows with no evidence,
  `lost_load_share` (the worst scenario's), is at most F. A slot that
  never uploaded lost its whole share; one that failed over lost it from
  the start until its replacement took over. The verdict prints
  `tolerated: lost_load_share observed=... limit=...`, and `fleet.json`
  lists the lost windows under `lost`. Nothing measured is scaled up: the
  counts are what the target received from the workers that reported. In
  a strict execution the rest of the fleet then keeps running instead of
  stopping.
- **`--min-workers K`** starts a quorum: when `--register-timeout` passes
  with at least K workers registered, the run starts with them and the
  controller re-shards the whole plan over them (arrivals, users, data
  rows), so the target still sees the full load from fewer generators.
  The verdict records `workers_started` and `fleet.json` `quorum`. Size
  each worker to carry the plan divided by K. With `--execution-id` the
  controller seals the fleet first: the workers register but do not
  prepare; when every slot is held, or the register timeout passes with at
  least K, it writes `fleet-seal.json` (the started slot count and roster,
  with new fencing tokens) and only then tells each sealed worker its
  share. They prepare once, within `--prepare-timeout` (5m; each sealed
  worker is told to wait that long plus the start lead and a minute for
  its start, so a longer value works), and the run starts with exactly
  the sealed roster. Fewer than K, or a sealed worker
  that does not prepare, aborts the run before any load (exit 3). In
  interactive mode type `seal`, then `start` (see [strict
  executions](strict-execution.md#strict-quorum---min-workers)).
- **Spare workers**: `worker --spare` keeps retrying registration until a
  slot fails over, takes it over as soon as the lease lapses, and exits 0
  when the run ends without it. `local --spare-workers k` and `provision
  --spare-workers k` start k of them. A takeover is still a failover in the
  verdict, so pair spares with `--max-lost-share`. In a strict execution
  or a resumable run (`controller --resume`) a spare only takes a slot
  before the start (a free one, or one whose holder's lease lapsed; before
  the seal in a strict quorum), since such a run never hands a started slot
  on; once the run starts it exits 0.

Each worker is also judged on its own against the generator-health gates,
so one saturated worker cannot hide in the merged numbers. A worker that
fails one adds a validity record `worker:<id>:<signal>` (shown as
"Worker <id>: <signal>") and the fleet is invalid. Any open-files or port
fault (`generator_resource_faults`), `inFlight` ceiling hit or
backpressure over its limit fails a worker. For `missed_arrival_rate`,
`p99_scheduler_lag` and `p99_queue_wait` a worker fails only when its
count over the limit is too large to be chance for a worker at the
allowed share (a binomial test at 0.1% for the whole fleet), because one
worker of a large fleet holds only a small sample. The merged gates are
judged as well.

A worker checks its share against its own open-files limit right after it
registers, before the start, and leaves with the reason if its share does
not fit (`worker --allow-low-fd-limit` runs anyway); `local` then stops
before the start with exit 3.

### Many runs on one controller: `controller serve`

`typhon controller serve` hosts many runs, for many teams, behind one
listener. Each run is an ordinary single-run controller with its own plan,
run id, secret, tokens, evidence directory and fleet, driven as
`controller --auto` drives one, with the same verdict.

```bash
export TYPHON_SECRET=$(openssl rand -hex 32)
typhon controller serve --listen 0.0.0.0:9090 --tls-cert server.crt --tls-key server.key \
  --evidence-dir /evidence --max-runs 16 --memory-budget-mib 8192
# the admin token: an operator token signed with serve's secret
export TYPHON_ADMIN_TOKEN=$(typhon token --role operator --subject admin)
typhon controller submit checkout.yaml users.csv --controller ctrl:9090 --tls-ca ca.crt \
  --workers 20 --team payments --wait
```

`submit` uploads the scenario and the files it reads (a data source's
`location` must be a relative path among them: an absolute one, or one
that leaves the uploaded files, is refused, and only regular files are
read), and prints the run's
`run_id`, `evidence_id`, `join_token`, `viewer_token` and
`operator_token`. Start the workers with the join token
(`typhon worker --token <join_token> ...`); a token of one run is refused
on every other. `--wait` waits for the verdict and exits with its code.
`typhon controller runs [run-id]` lists runs and `typhon controller cancel
<run-id>` cancels one (the admin token, or the run's operator token). The
run's dashboard is at `/runs/<run-id>/`. `serve --max-plan-mib` (64)
bounds one submitted plan with its data files, and `--state-dir` (default
`<evidence-dir>/.typhon-serve`) is where submitted plans are kept while
their run is listed.

A run does not fit past `--max-runs` (16) runs in progress, past its
team's quota, or past the budgets: each run reserves its upload buffers
(`--max-concurrent-uploads`, default 2, times `--max-upload-mib`), 64 MiB
for its merge and 256 KiB per worker from `--memory-budget-mib` (8192),
and, with `--evidence-budget-mib`, workers times `--max-upload-mib` of
evidence. By default a run that does not fit is refused (exit 3). A run
over `--max-workers-per-run` (1000), or one that could never fit a whole
budget or its team's quota, is always refused at once. Finished runs stay listed for
`--retain-for` (24h), at most `--retain-finished` (100); their evidence
stays on disk. `/metrics` has `typhon_serve_*` gauges and each listed run's
controller gauges with a `run` label; because it names every team's runs
it needs a bearer token, the admin token or `--metrics-token` (or
`TYPHON_METRICS_TOKEN`) for a Prometheus scrape. A run's
`/runs/<run-id>/metrics` and `/runs/<run-id>/api/status` need that run's
viewer or operator token (or the admin token); an unknown run gets the
same 401 as a bad token, so run ids cannot be probed. A worker call with a
forged token gets the same `bad token` answer whether its run is active,
queued or unknown. SIGTERM ends the
queued runs and cancels the runs in progress (a started run is finished
partially, invalid). `serve` does not resume runs after a restart.

#### Queueing and team quotas

With `--max-queued N` (default 0, off) a run that does not fit now waits
in a queue of at most N runs instead of being refused, for at most
`--queue-timeout` (1h; `submit --queue-timeout` may ask for less).
`submit --no-queue` refuses it instead.

```bash
typhon controller serve --evidence-dir /evidence --max-runs 4 \
  --max-queued 20 --queue-timeout 2h --quota-file quotas.yaml
typhon controller submit checkout.yaml users.csv --workers 20 --team payments --wait-admitted
```

A queued run is listed in phase `queued` (`controller runs` shows its
expected place, what it waits for, `runs`, `memory`, `evidence` or
`team_quota`, and when it times out). It already has its run id, evidence
id and tokens, whose lifetime covers the queue wait, but no evidence
directory, strict claim or reservation: those are taken when it leaves the
queue, and its `--register-timeout` counts from then. Workers started for
a queued run are told `run is queued` and ask again about every second
until it is admitted (a spare waits the same way); `submit --wait-admitted`
instead returns once the run is admitted (exit 0) so the workers can be
started after, or exits 3 if it left the queue unadmitted.

Each team's runs leave the queue in the order they were submitted.
Between teams, the team with the fewest runs in progress for its weight
goes first. A run that the memory or evidence budget keeps out when its
turn comes is never overtaken: until it is admitted no run submitted
after it is, whatever its team's share, so a large run is not starved by
small ones. A run that `--max-runs` holds waits like every other, and when
a run ends the fair order picks the next. A run that only its own team's
quota keeps out holds up only its team. A queued run ends unadmitted (phase `aborted`, no
verdict, `submit --wait` exits 3) at its queue timeout (`queue timeout:
waited 1h0m0s for memory`), when it is cancelled (`cancelled while
queued`), or when the controller stops. A strict execution is checked
against the evidence volume when it is submitted and claimed when it
leaves the queue; if its directory appeared meanwhile it ends `failed`
rather than run twice; one that ended in the queue (cancelled or timed
out) claimed nothing and may be submitted again. The queue is in memory:
a controller that restarts loses it.

`--quota-file` holds per-team quotas, read strictly (an unknown key, a
value that is not a whole number of at least 0, a quoted number, an empty
value, more than one YAML document, or a file that sets no `default` and
lists no team, such as an empty one, is an error, so a file caught half
rewritten never lifts the quotas) and reloaded on SIGHUP (a file that does not load keeps the quotas
in force and logs `serve.quotas_reload_failed`):

<!-- fragment -->
```yaml
default: {max_runs: 2, max_workers: 200, memory_mib: 2048, evidence_mib: 20480, max_queued: 5}
teams:
  payments: {max_runs: 4, max_workers: 1000, weight: 2}
  search: {max_runs: 0}
```

`max_runs`, `max_workers` (worker slots), `memory_mib` and
`evidence_mib` (the reservations above) hold a team's runs in progress;
`max_queued` its queued runs; `weight` (default 1) its fair share. An
omitted limit is unlimited and 0 allows none. `default` applies to every
unlisted team on its own, and to runs submitted without `--team`. A
lowered quota never touches runs in progress; a queued run the new quotas
could never admit ends (`quotas reloaded: ...`). The team is the label the
submitter sets: anyone with the admin token can submit as any team, so
quotas share capacity between trusted callers and are not a security
boundary.

## Running at enterprise scale

A wrong number is worse than a missing one, so Typhon reports its own
limits as an invalid run (exit 2) rather than blaming the target. When a
large run comes back INVALID, the reasons name the resource that ran out.
The figures below were measured on a 4-vCPU VM with the target on the same
machine, so they are on the cautious side; measure your own generator
against `typhon mock-server` before a big test.

### Sizing one generator

- **CPU.** The open-loop scheduler sleeps precisely and spins for the last
  few microseconds before each arrival, so above about 30,000 arrivals/s
  per process it holds one core by itself. Plain HTTP costs about one more
  core per 10,000 to 15,000 requests/s. Plan on cores = 1 + rate / 12,000
  for plain HTTP, more with TLS, large bodies, captures or checks (2,000
  users against a 100 ms endpoint sent about 18,000 requests/s with about
  1.4 cores busy). When `p99_scheduler_lag` or `p99_queue_wait` trips at a
  high rate, the generator is out of CPU: add processes or workers.
- **New TLS connections.** A full handshake costs the generator about 1 ms
  of CPU (on a 2.1 GHz Xeon; about 1.4 ms with the connection and its
  request), as much as ten plain requests. With `connectionMode: perUser`,
  or a target that closes connections, plan on two cores per 900 new
  connections/s with the default `tls.keyExchange`, or per 1,200 with
  `[X25519MLKEM768, X25519]` or `X25519`. A bare Go client that does nothing
  else already sends late at 1,200/s on two cores with the default. When
  handshakes take most of an INVALID run's CPU, the reason says so.
- **The timing thread's P.** While an open-loop scheduler runs, Typhon
  raises `GOMAXPROCS` by one (on top of the default, a value you set, or
  the share `typhon local` gives a worker) and puts it back when the load
  ends. The timing thread gives its P up while it sleeps between arrivals;
  without a spare one it waited on waking for an executor to yield, and
  runs went invalid on scheduler lag with a third of the CPU still idle
  (1 core at 6,500 req/s is now valid). On 2 cores at 10,000 req/s the spare
  P halves queue wait and costs about 10% more CPU. On Linux 6.12 and later
  the thread also asks for short CPU turns, so that a busy core runs it soon
  after it wakes.
- **Memory.** About 25 KiB per closed-loop user or journey in flight, plus
  data rows and histograms (sparse: a series costs what its buckets hold).
  In a container with a memory limit, Typhon sets the Go memory limit to
  90% of it unless `GOMEMLIMIT` is set; on a VM or bare host, set
  `GOMEMLIMIT` to about 90% of the memory you give the process. The
  elastic executor pool also takes its ceiling from it (64 KiB per
  journey). Unless `GOGC` is set or the memory limit is under 1 GiB, a
  run also holds a 32 MiB heap reserve that is never written (no resident
  memory), so the garbage collector does not run several times a second
  on a small heap and add to scheduler lag; it counts against
  `GOMEMLIMIT`.
- **Open files.** One per connection: per closed-loop user and per journey
  in flight (rate x latency for an open-loop scenario), plus about 80.
  Every Typhon process raises its soft limit to the hard limit at start
  (macOS: at most 24,576), so raise the hard limit (`ulimit -Hn`, systemd
  `LimitNOFILE`, the container's `nofile`). A run whose users and
  `inFlight` journeys that each hold a connection (WebSocket, HTTP/1.1,
  `connectionMode: perUser`) cannot fit is refused before it starts
  (exit 3) unless `--allow-low-fd-limit`; HTTP that may share HTTP/2
  connections only gets a warning. A request that still hits the limit is a
  `generator_resource_faults` failure and makes the run invalid. The run
  holds back a few descriptors so it can always write its evidence.
- **Local ports.** A source IP has about 28,000 ephemeral ports per
  destination with the default Linux range. `run` warns when the run's
  concurrency is past the range. Widen `net.ipv4.ip_local_port_range`, list
  more source addresses in `adapters.http.localAddrs`, or add generators.
- **Set `inFlight`** on open-loop scenarios to about rate x worst latency
  with headroom: it bounds the executor pool and memory, and the preflight
  can only count what it knows.

Constant 20,000/s against a 100 ms endpoint on one 4-vCPU machine is
INVALID (scheduler lag, queue wait and `generator_resource_faults` at
20,000 open files), not FAIL: the result says the generator, not the
target, ran out.

### When to go distributed

Go wider when one process needs more than its share of a machine: more
cores than the rule above leaves, more connections than its open files or
ports, or more users than its memory. On one large machine, `typhon local
--processes N` first: each process gets its own connection pools and
garbage collector. Past one machine, run a fleet (`typhon local --remote`,
`typhon controller` with workers, or `typhon provision` on Kubernetes) and
size each worker by the rules above for its share of the load. The fleet's
verdict judges every worker on its own as well as the merged evidence, so
one overloaded worker cannot hide.

### Sizing the controller

- **Memory.** About 512 MiB plus, per worker, 4 MiB, 4 KiB per series and
  0.1 KiB per interval, plus room for the bundles it reads at once
  (`--max-concurrent-uploads`, two bundles each). `typhon provision` sizes
  the controller pod this way.
- **CPU and time.** The merge costs about 35 microseconds per interval
  histogram (workers x series x intervals) on one core and runs in
  parallel over the controller's cores (about 13 microseconds on 4
  cores): 500 workers x 46 series x 360 intervals is about 2 minutes on 4
  cores. Give a large fleet's
  controller 4 to 8 cores; `provision` does.
- **Uploads.** `--finish-grace` and the lease TTL grow with the worker
  count by default. For very large bundles, give the controller and the
  workers a shared volume (`--shared-upload-dir`) so only references
  travel.
- **Disk.** Each run adds its worker bundles plus the merged evidence to
  the evidence volume, and nothing is pruned.
- **Losses.** On hundreds of workers, decide up front what a lost worker
  means: `--max-lost-share` with a few `--spare-workers`, or
  `--min-workers` to start without stragglers (see [Lost workers, quorum
  and spares](#lost-workers-quorum-and-spares)).
- **Live view.** `--live-steps` bounds how many steps the dashboard and
  `/metrics` show per-step fleet percentiles for (default 10).

### Many teams

A platform team can run one `typhon controller serve` for everyone: each
submitted run gets its own credentials, evidence directory and fleet, and
admission is refused when `--max-runs`, `--max-workers-per-run`,
`--memory-budget-mib` or `--evidence-budget-mib` would be exceeded, so one
team's test cannot starve the controller for another's. See [Many runs on
one controller](#many-runs-on-one-controller-controller-serve).

## Capacity search

`typhon capacity scenario.yaml --low 10 --high 400 --rounds 6 --window 20s`
finds the knee: the highest constant arrival rate at which the scenario still
passes its thresholds. Each probe runs every scenario at the probed rate for
`--window`, writes its evidence to `--out/probe-NN-RATE`, and halves the
interval. It prints one line per probe and then `knee  A/s passes; B/s
fails`; when every probe passed, `--high` itself was never probed, so it says
no probe failed up to `--high` instead (raise `--high` to find the knee).
Exit 0 when a rate passed, 1 when none did, 2 when a probe was
invalid (the generator could not offer the rate, so the result says nothing
about the target), 3 on a configuration error. `--allow`,
[`--lab`](#lab-mode---lab), `--gate`, `--force` and `--allow-high-load` work
as in `run`.

## Other commands

| Command | What it does |
| --- | --- |
| `typhon compare BASE CANDIDATE` | Compares two evidence directories (latency percentiles per metric, error rate run-wide and per step, throughput over each run's send window, objectives). Exit 1 on a regression: latency or throughput beyond `--tolerance` (10% relative) and `--min-delta` (1ms), or an error rate that rose by more than `--error-tolerance` (one point) or, once it rose by at least 0.1 point with 5 or more errors, more than `--error-relative-tolerance` (1: it doubled); 2 when either run is invalid. |
| `typhon debug FILE` | Runs one journey on one executor and prints each step as `FILE:LINE:COL: OPCODE[: DETAIL]`. Takes `run`'s flags. |
| `typhon validate FILE` / `plan FILE` | Static checks only; `plan` also prints the digest and table sizes. |
| `typhon compile FILE -o plan.pb` | Writes the compiled plan, which `run`, `validate`, `plan` and `capacity` accept. |
| `typhon adapters add\|list\|verify` | Pins sidecar adapter binaries by digest in `adapters.lock` (`--lock` picks another file). |
| `typhon mcp` | Serves `validate_scenario`, `compile_scenario` and `digest_plan` as MCP tools over stdio, for AI assistants. |
| `typhon report DIR` | Prints the verdict as JSON and exits with the bundle's verdict code (1 for a failed run, 2 for an invalid one), so it can gate CI on old evidence too. See [Verdicts and exit codes](#verdicts-and-exit-codes). |
| `typhon mock-server` | A local system under test: see [Try it locally](#try-it-locally). The hidden `demo-server` is the reference echo target of the accuracy harness, not a target for trying Typhon. |

The JSON verdict that `run` and `report` print says
`"schema_version": "evidence/v0"`. That is the version of this JSON
object's layout, not of the evidence contract (`typhon.evidence.v1`);
`summary.json` has its own, `summary/v1`. See
[reporting.md](reporting.md).

## Environment variables

| Variable | Read by | Meaning |
| --- | --- | --- |
| `TYPHON_SECRET` | `controller`, `controller serve`, `token`, `worker`, `provision --mint-join-token` | The auth secret (`--secret`), at least 32 bytes. Keep it off workers: give them tokens. |
| `TYPHON_TOKEN` | `worker` | A worker or join token (`--token`). |
| `TYPHON_SUBJECT` | `worker` | The worker's identity (`--subject`); needed with a join token. |
| `TYPHON_JOIN_NONCE` | `controller` | The join tokens' per-run nonce (`--join-nonce`). |
| `TYPHON_EXECUTION_ID` | `controller`, `worker`, `controller submit` | A strict execution's id (`--execution-id`). |
| `TYPHON_ADMIN_TOKEN` | `controller submit`, `runs`, `cancel` | The admin token for `controller serve`. |
| `TYPHON_METRICS_TOKEN` | `controller serve` | The bearer token for its `/metrics` (`--metrics-token`). |
| `TYPHON_CORRELATOR_TOKEN` | the correlator | The bearer token the correlator requires; `provision --correlator` sets it from `--correlator-secret`. |
| `TYPHON_SECRETS_DIR` | every command that sends load | Where `secret://file/NAME` is read (default: the scenario's directory). |
| `TYPHON_KAFKA_BROKERS` | every command that sends load | Kafka brokers when `adapters.kafka.brokers` is not set. |
| `TYPHON_LOG_FORMAT`, `TYPHON_LOG_LEVEL` | every command | `--log-format` and `--log-level` ([logging.md](logging.md)). |
| `TYPHON_RUN_ID` | your hooks | Set by Typhon for `hooks.setup` and `hooks.teardown`; not read. |

A flag wins over its variable.

## GitHub Actions

The repository is also a GitHub Action ([action.yml](../action.yml)). It
downloads the release binary for the runner and checks its SHA-256 against
the release's `checksums.txt` (a version with no release, such as a branch,
is built with `go install`), runs one scenario with
`--out DIR --force --junit FILE --html FILE`, and fails the step with
Typhon's exit code.

<!-- fragment -->
```yaml
- uses: dipjyotimetia/typhon@v0.1.0
  with:
    scenario: load/checkout.yaml
    args: --duration 2m
```

| Input | Default | Meaning |
| --- | --- | --- |
| `scenario` | (required) | Path to the scenario file. |
| `version` | `latest` | Typhon version to install: a release tag or `latest`. Anything else is built with `go install`. |
| `gate` | `ci` | Passed as `--gate`; `ci` loosens the timing gates for shared runners. Empty passes none. |
| `args` | | More `typhon run` arguments, split on spaces. |
| `out` | `typhon-evidence` | Evidence directory. |
| `junit` | `typhon-junit.xml` | JUnit XML file. |
| `html` | `typhon-report.html` | HTML report. |
| `go-version` | `1.27.5` | Go version used when Typhon is built with `go install`. |

The output `exit-code` is Typhon's exit code. Upload the evidence, JUnit
and HTML files with `actions/upload-artifact` (with `if: always()`) to keep
them.

## Building plans in Go

`pkg/plan.NewPlan` builds the same plan as the YAML, with the same digest:

```go
p := plan.NewPlan("checkout").HardEnd(30 * time.Second).AllowHosts("api.example.test")
s := p.Scenario("browse").Workload("constant:20/s").Slots(1)
s.HTTP("login", "POST", "https://api.example.test/login").
	Header("Content-Type", "application/json").
	Body(`{"user":"demo"}`).
	ExpectStatus(200).
	CaptureJSON("/token", 0).
	Check("has_token", `slot0 != ""`)
s.HTTP("items", "GET", "https://api.example.test/items").Header("Authorization", "Bearer {{0}}")
p.Threshold("browse", "items", plan.StatP99, plan.CmpLTE, "250ms").ChecksThreshold("", plan.CmpGTE, "99%")
built, err := p.Build()
```

`Build` returns a `*planv1.Plan` (`github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1`),
or every diagnostic the compiler found; `YAML()` returns the equivalent
scenario file. The engine that runs a plan is internal to the Typhon
module, so code outside it cannot run the built plan directly: write
`YAML()` to a file and run it with `typhon run`. `ExampleNewPlan` in
`pkg/plan` runs a plan in-process, which works only inside this
repository.

Fixed vocabularies are typed: `Statistic` (`StatP99`, `StatErrorRate`, ...),
`Comparison` (`CmpLTE`, `CmpGTE`, ...), `OverloadPolicy`, `DataFormat`,
`Selection` and `CaptureKind`. Their values are the YAML tokens, so an
untyped literal such as `"p99"` still compiles, and swapping two arguments
no longer does. The older `plan.New` / `Builder` is deprecated: it emits
opcode-level plans that cannot run.

## SDKs for TypeScript and Python

The [TypeScript](../sdk/typescript) (`npm install typhon-sdk`) and
[Python](../sdk/python) (`pip install typhon-sdk`) SDKs let you write an
adapter in those languages and drive runs on a multi-run controller from
code. They do not run load: the `typhon` binary does.

An adapter for a protocol the engine does not run itself, in TypeScript:

```ts
import { AdapterBuilder, encodeJson, serve } from "typhon-sdk/adapter";

await serve(
  new AdapterBuilder("kv")
    .kind("get", async (op, ctx) => {
      const res = await fetch(`http://kv.internal/kv/${ctx.json<{ key: string }>().key}`, { signal: ctx.signal });
      return { capturesJson: encodeJson({ value: await res.text() }), nativeCode: res.status };
    })
    .build(),
);
```

and in Python:

```python
from typhon_sdk.adapter import AdapterBuilder, Outcome, encode_json, run

kv = AdapterBuilder("kv")


@kv.kind("get")
async def get(op, ctx):
    value = await store.get(ctx.json()["key"])
    return Outcome(captures_json=encode_json({"value": value}))


run(kv.build())
```

Declare it under `adapters:` as in [your own adapters](#your-own-adapters-databases-cloud-sdks-any-protocol).
The SDK serves on the `-socket` path the engine passes and handles credits,
cancellation, deadlines and outcome statuses as the Go SDK does, so the
run's numbers mean the same whatever language the adapter is in. The pin in
`adapters.lock` covers the program the engine starts, not a script it
loads, so build the adapter into a single executable (or start it yourself
and declare it with `socket:`).

Submitting a run to `typhon controller serve` and waiting for its verdict,
in Python (the TypeScript client has the same calls in camelCase):

```python
from typhon_sdk.client import RunRequest, TyphonClient

with TyphonClient("127.0.0.1:9090", token=admin_token) as typhon:
    run = typhon.create_run(RunRequest.from_files(["checkout.yaml", "users.csv"]).workers(2))
    # start two workers: typhon worker checkout.yaml --token <run.join_token> ...
    done = typhon.with_token(run.operator_token).wait_for_run(run.run_id)
    print(done.exit_code)  # 0 pass, 1 an objective failed, 2 invalid, 3 error
```

See [sdk/README.md](../sdk/README.md) for what each SDK offers and how
they are versioned.

## Coming from other tools

Most concepts map one to one. The names on the right are described in
[Load models](#load-models), [Journey flow](#journey-flow-data-and-checks)
and [Distributed runs](#distributed-runs).

| k6 | Locust | JMeter | Typhon |
| --- | --- | --- | --- |
| `scenarios` | User classes | Thread groups | `scenarios:` list in one scenario file |
| `constant-vus` | Users (`-u`) | Threads | `vus:N` or `users: {count: N}` (closed loop) |
| `ramping-vus` | `LoadTestShape` | Ramp-up period | `users:` with `rampUp` or `stages` |
| `per-vu-iterations` | | Loop count | `iterations` on `vus:` or `users:` |
| `shared-iterations` | | | `closed:N` |
| `constant-arrival-rate` | | Throughput Shaping Timer | `constant:N/s` (open loop) |
| `ramping-arrival-rate` | | | `stages:` with rates, or `ramp:A-B/s` |
| `duration` | `--run-time` | Scheduler duration | `hardEnd`, or `--duration` |
| `sleep()` | `wait_time = between(1, 3)` | Timers | `pause: 1s-3s`, or `think` on users |
| `check()` | `response.failure()` | Assertions | `checks:` (soft), `assert` (fails the journey), `expectStatus` |
| `thresholds` (`abortOnFail`) | | | `thresholds:` (`abortOnFail`), `slos:` |
| `res.json()` into a variable | | Extractors | `captures` |
| `SharedArray` over CSV | | CSV Data Set Config | `dataSources:` |
| `setup()`, `teardown()` | `on_start`, `on_stop` | setUp, tearDown thread groups | `hooks.setup`, `hooks.teardown`: shell commands, not request steps |
| Distributed (k6 operator) | `--processes`, master and workers | Remote servers | `typhon local --processes N`, `controller` and `worker`, `provision` |

What Typhon does not have: step logic in JavaScript or Python (use
[CEL](#journey-flow-data-and-checks) expressions, `if`, `loop` and
`jumpIf`), and browser testing.

`typhon import <format> <file>` writes a scenario to stdout:

| Format | Input | Notes |
| --- | --- | --- |
| `jmeter` | JMeter `.jmx` | Thread groups become `vus` scenarios (with their ramp-up) and the scheduler duration as the hard end. HTTP samplers keep defaults, header managers in scope, query/form arguments or raw bodies. User Defined Variables and `${__P(name,default)}` resolve to their values; CSV Data Set Config becomes a `csv` data source bound to slots; regex and JSON extractors become captures; response-code and duration assertions become `expectStatus` and checks; Loop Controllers become `loop` steps; constant timers become pauses and uniform/Gaussian random timers pause ranges. Other controllers are flattened with a note. |
| `har` | Browser HAR capture | Replays document and API calls with methods, headers and bodies, and the recorded status as `expectStatus`. Tokens that a later request sends back (bearer tokens, CSRF values) are captured from the response that issued them. WebSocket entries are listed as notes. `--include-assets` keeps images, CSS, fonts and scripts; `--keep-pauses` replays recorded gaps. Cookies and pseudo-headers are dropped. |
| `k6` | k6 script | `http.get/post/put/patch/del/head/options/request` calls with template literals, string concatenation, `const` values, params objects (headers, `tags.name`) and `JSON.stringify` bodies; `res.json('a.b')` and `res.headers[...]` become captures; the `vus`, `duration` and `stages` options. Anything it cannot evaluate is listed as a note. |
| `vegeta` | Vegeta targets | `METHOD url` lines, the header lines under them, and `@file` bodies (read relative to the targets file). |
| `postman` | Postman collection v2.1 (or v2.0) | Requests in order, folders flattened, with headers, bodies and collection variables substituted. Variables a test script sets from the response (`pm.environment.set("token", jsonData.token)` or a response header) become captures, `pm.response.to.have.status(N)` an `expectStatus`, and bearer, basic and API-key auth become headers. Other script code is listed as a note. |
| `openapi` (or `oas`, `swagger`) | OpenAPI 3 (JSON or YAML) | One step per operation against the first server URL, with path, query and header parameters from their examples or defaults, a body from the example (or built from the schema), and the first 2xx response as `expectStatus`. Security requirements and values without an example are listed as notes. |

Review imported files before running them: recorded auth headers are copied
as-is. The importer lists anything it could not map as comments at the top
of the file.
