# Typhon timing and measurement model (normative)

This document defines timestamps, derived measures, overload policies, validity signals, and objective accounting for plan-driven runs. It is referenced by `typhon.plan.v1` thresholds ([proto/typhon/plan/v1](../proto/typhon/plan/v1/plan.proto)) and `typhon.evidence.v1` validity counters ([proto/typhon/evidence/v1](../proto/typhon/evidence/v1/evidence.proto)).

**Clocks**

| Clock | Use |
| --- | --- |
| Host **monotonic** | All per-operation timestamps and latency measures in this document |
| Wall (Unix) | **Start barrier** alignment across workers and **hard end** (`Header.hard_end_offset_nano` from the start, or an absolute `Header.hard_end_unix_nano`) only |

Monotonic timestamps are opaque `int64` nanoseconds from the recording host's steady clock (see ADR-007). They are not comparable across hosts. A distributed run never compares them: each worker records deltas into histograms, and the controller merges the histograms.

## Per-operation timestamps

Every **scheduled operation** (one unit of adapter work issued by the scheduler for a scenario) carries four monotonic timestamps on the **generator host**:

| Field | Recorded when |
| --- | --- |
| `intended` | The scheduler commits this operation to the arrival timetable (it is now counted as **scheduled**). This is the first operation of a journey; a later operation's `intended` is when the journey reaches it (see below) |
| `dispatched` | The adapter host accepts the operation (credits consumed, frame queued to adapter) |
| `first_byte` | The first response byte or first inbound stream chunk for this operation |
| `completed` | The outcome is final (`SUCCESS`, error, timeout, cancel, or drop) |

`first_byte` may equal `completed` for zero-body outcomes. If no response is expected, `first_byte` is set when the adapter reports acceptance consistent with adapter contract semantics.

## Derived measures

| Measure | Formula | Evidence series | Role |
| --- | --- | --- | --- |
| **Scheduler lag** | hand-over − `intended` | `scheduler_lag_nano` | The scheduler's own delay: from an arrival's intended time to when it hands the arrival to the executor queue. One sample per open-loop arrival that is handed over; missed arrivals (dropped, cancelled, past the end) record none, and closed-loop users record none |
| **Queue wait** | executor pick-up − hand-over | `queue_wait_nano` | Time a handed-over arrival waited for a free executor (ADR-022) |
| **Wake delay** | probe goroutine runs − probe timer expires | `wake_delay_nano` | How late a goroutine runs after a kernel timer it waits on in the network poller expires and is handed to it over a channel, as a response is to its executor. About 500 samples a second for the whole run, open or closed loop, Linux only (ADR-036). A lower bound of the delay the generator adds to response timing |
| **Arrival latency** (headline) | `completed − intended` | the step's metric series | End-to-end from the operation's intended time to its outcome (ADR-009) |
| Service latency | `completed − dispatched` | metric `measure: service_nano` | Adapter and in-host execution after dispatch |
| First-byte service latency | `first_byte − dispatched` | metric `measure: ttfb_nano` | Time to the first adapter byte |
| Response transfer | `completed − first_byte` | (not recorded as a series) | Tail read or stream drain |

Scheduler lag and queue wait are separate series, with separate gates (`p99_scheduler_lag`, `p99_queue_wait`). Neither includes the time the adapter call itself takes.

**`intended` within a journey.** The first operation of a journey is due at the scheduler's intended arrival time. A later operation of the same journey is due when the journey reaches it, because the steps run one after another: measuring it from the arrival would fold every earlier step's time into its latency. So the headline latency of the first step includes scheduler lag and queue wait, and the headline latency of later steps does not. One exception: an operation that waits for the reply to a request an earlier operation of the journey sent (the first `ws_receive` after a `ws_send` on its connection) is due when that request went out, if that is earlier. Its reply is dated by its arrival, so measuring it from when the journey reached it would take the generator's own delay between the two operations off the target's latency. A built-in adapter reports the request time in process (`opmeta.SetRequested`); the adapter protocol has no field for it.

**Headline latency** for objectives and dashboards is **arrival latency** unless a `MetricDef.measure` explicitly names another column.

**Clamping.** Samples are recorded into an HDR histogram with a range of 1 µs to 1 h; a value below 1 µs is recorded as 1 µs and one above 1 h as 1 h. Scheduler lag and queue wait are floored at 0 first. An operation whose `completed` is before its `intended` time (or that has no `intended`) gets no latency sample in any series (arrival, service or first-byte), but still counts in the step's totals. Typhon does not treat either case as a clock fault. Service and first-byte samples are also skipped when the adapter reported no dispatch time or a time before dispatch.

Percentiles (p50, p95, p99, …) are taken over the samples in the series a threshold reads.

## Phases (per-operation breakdown)

Besides the four timestamps, an adapter may report where an operation's time went, as named durations in
`typhon.adapter.v1` `Outcome.phases_nano` (nanoseconds). The canonical names are k6-aligned and defined in
`internal/engine/opmeta` (`opmeta.Phases`, in this order):

| Phase | Time spent |
| --- | --- |
| `blocked` | Waiting for a connection or stream slot before the request could start (HTTP connection-pool wait, gRPC connection ready, a new HTTP/2 connection's stream limit not yet known, the HTTP adapter's bound on TLS dials) |
| `dns` | Resolving the target's name for a new connection; 0 when the connection was reused |
| `connect` | TCP connect of a new connection; 0 when reused |
| `tls` | TLS handshake of a new connection; 0 when reused |
| `sending` | Writing the request (headers and body) onto the wire |
| `waiting` | Request fully written to the first response byte (TTFB) |
| `receiving` | First response byte to the last byte read |

Rules:

- An adapter reports every canonical phase that applies to its protocol, **zeros included**. Phases that do not
  apply to a protocol are left out, not sent as 0. The Prometheus and OTLP phase histograms count the zeros, so
  their mean is over all requests (k6 parity). The evidence does not sample a `dns`, `connect` or `tls` of 0: on a
  reused connection that phase did not happen, and recording it at the 1 µs floor made a run of reused connections
  read as connect 0.001 ms. Its evidence histogram covers the requests that opened a connection, and its count says
  how many.
- Protocol-specific extra names are allowed when they match `^[a-z][a-z0-9_]{0,31}$` (for example WebSocket
  `handshake`). Other names are dropped. The HTTP adapter's `paced` is the part of `blocked` that a request waited
  because the adapter bounds the TLS dials in progress: the generator's own time, reported only where it is not 0,
  and never added to the other phases. A negative duration is recorded as 0.
- The engine keeps at most **16 distinct phase names per run** (`opmeta.MaxPhaseNames`): the 7 canonical names
  always, plus the first 9 extra names it sees. Later extra names are ignored everywhere (evidence, metrics, OTLP).
  The cap is per process: a fleet whose workers see different extras can merge more.
- Phases are adapter measurements and are informative: they need not add up to the service latency
  (`completed − dispatched`). Adapter overhead outside every phase is not attributed, and the headline arrival
  latency also holds scheduler lag.
- Phases are recorded for every operation not cut off by the hard end, the same population as the `ops.total`
  counter, so failed operations are included.

Evidence (nanosecond HDR histograms; values below the 1 µs floor are recorded as 1 µs and render as 0 ms):

| Series | Population |
| --- | --- |
| `phase_nano:<phase>` | Every operation of the run (for `dns`, `connect` and `tls`, those where it was not 0) |
| `phase_nano:<phase>:<scenario>.<step>` | Operations of one step, named like the metric labels (`step_<index>` / `scenario_<index>` when the plan has no metric for them) |

The per-step key joins scenario and step with `.`, like plan metric keys: a run-total histogram is stored as
`histograms/<series>.pb`, so a series key cannot contain `/`. A per-step key longer than 252 bytes is not recorded
(the run-wide series still is). Phase histograms merge across workers like every other histogram.

**Bytes.** Built-in adapters report application-level bytes (payload plus the protocol headers they can see)
through `opmeta.AddBytes`; out-of-process adapters set `Outcome.bytes_sent` / `bytes_received`. For each direction
the engine uses the Outcome field only when `opmeta` reported 0. Counters: `bytes.sent` and `bytes.received`
(run-wide) and `bytes.<scenario>.sent` / `bytes.<scenario>.received`. They, and the message counters
(`messages.sent`, `messages.<scenario>.<step>.sent` and the `received` ones), also include what an operation cut
off by the end of the run had exchanged up to the cut, whether or not it counts in `ops.total`: it crossed the wire.
`messages.<scenario>.<step>.unconfirmed` counts the sent messages that got no reply before their stream or connection
failed, which the peer need not have read; an operation cut off by the end of the run adds none.
`messages.<scenario>.<step>.unrecognised` counts failed receives that dropped messages matching neither pattern and had
no `failOn`: their latency is how long they waited, which can be longer than the peer took to answer. Only receives with
a sample in the step's latency series count; `messages.<scenario>.<step>.unrecognised_nano` is the exact sum of those
samples and the histogram `unrecognised_nano:<scenario>.<step>` holds them a second time (it is no metric of its own).

## Objective accounting (ADR-010)

Percentage and rate thresholds apply to **scheduled** operations—the count of operations with a recorded `intended` timestamp in the measurement window—not to attempted-after-drop or completed-only counts.

| Counter | Definition |
| --- | --- |
| `scheduled` | Operations with `intended` in window |
| `dispatched` | Subset with `dispatched` recorded |
| `completed` | Subset with terminal `completed` |
| `dropped` | Scheduled, never dispatched (overload **Drop**) |
| `queued_max_wait_exceeded` | Removed from bounded queue without dispatch |
| `missed` | `intended` late vs arrival process target beyond tolerance |
| `timeout` | Terminal outcome `TIMEOUT` |
| `error` | Terminal adapter/engine error excluding timeout/cancel |

**Error rate** = `(timeout + error) / scheduled` (unless plan names a narrower numerator).

**Success rate** = `success / scheduled`.

When drops dominate, `attempted / scheduled` may be ≪ 1; objectives still use `scheduled` as denominator. Evidence **validity** counters explain gaps.

**How Typhon implements this today.** The model above is the ADR-010 design. The implementation reaches the same goal, that drops cannot hide, by a different route:

- `scheduled`, `dispatched` and `dropped` count **arrivals** (journeys offered by the scheduler), not operations. `completed` and `interrupted` count journeys. Operations are counted per step and per run as `ops.total`, `ops.failed` and `ops.failed.<class>`.
- Every dropped arrival, and every arrival due inside the run that never started, also counts in `missed`. So drops fail the `missed_arrival_rate` validity gate above 0.1%, and the run is **invalid**, before any objective is read.
- Threshold statistics are computed over the operations a step ran: `error_rate` is failed operations over all operations of the step, and percentiles are over the step's samples. There is no `success_rate` statistic and no `success`, `timeout`, `error` or `queued_max_wait_exceeded` counter.

## Overload policies

When open-loop arrivals exceed adapter capacity, in-flight limits, or bounded queue depth, the scenario `overload_policy` applies:

### Drop

New operations at `intended` are **not dispatched**. Record `dropped` at `completed` (often `completed == intended`). Scheduled count still increments. Queue depth unchanged.

### Queue (bounded)

The scheduler bounds the arrivals each executor lane holds, queued or running (64 a lane in a run, plus the lane's share of elastic executor growth), and a scenario's `inFlight` sets a ceiling. Under **Queue**, when an arrival's lane is full or its scenario is at the ceiling, the scheduler waits for room and then hands the arrival over late: the wait shows in `scheduler_lag_nano` and the `p99_scheduler_lag` gate, not as a drop. A wait at the `inFlight` ceiling also counts one `in_flight_ceiling_hit`. An arrival still waiting when the hard end comes is missed (`missed_arrival.queue_blocked`) and counts towards `missed_arrival_rate`. Once handed over, the time an arrival waits for a free executor is queue wait (`p99_queue_wait`). There is no separate queue-saturation signal.

### Abort

On overload breach (queue full, in-flight ceiling, or explicit saturation signal), the worker **stops scheduling** new operations, cancels in-flight work per adapter cancel rules, and marks the scenario **aborted**. Scheduled count is frozen at abort; partial windows are invalid unless the plan defines a short ramp-down exception.

## Validity signals (default limits)

A run is **valid** only if every validity gate is within its limit. The gates are judged over the whole run. These are the implemented defaults (`DefaultGates` in `internal/engine/verdict/verdict.go`). `--gate ci` loosens four of them for shared CI runners. `--gate signal=lte:LIMIT` or `--gate signal=off` changes or drops one gate; a plan cannot change them.

| Signal | Default limit | `--gate ci` | Observed value |
| --- | --- | --- | --- |
| `missed_arrival_rate` | **0.1%** | 1% | `missed / scheduled`: arrivals due inside the run that never started (dropped, refused at an in-flight ceiling, still queued at the hard end, and so on). A late arrival is not missed; it counts in scheduler lag |
| `p99_scheduler_lag` | **2 ms** | 10 ms | p99 of `scheduler_lag_nano` (intended time to hand-over) |
| `p99_queue_wait` | **5 ms** | 20 ms | p99 of `queue_wait_nano` (hand-over to executor pick-up) |
| `p99_wake_delay` | **5 ms** | 10 ms | p99 of `wake_delay_nano` (how late a goroutine ran after a kernel timer in the network poller expired, as a response waits for its executor; Linux only, ADR-036, ADR-037) |
| `in_flight_ceiling_hit` | **0** | 0 | Count of arrivals that met a scenario's `inFlight` ceiling: refused under Drop or Abort, or made to wait under Queue |
| `adapter_backpressure_time_fraction` | **1%** | 1% | Time the generator waited for sidecar adapter credits, over the worker's run time (`credit_wait_nano / credit_window_nano`) |
| `interrupted_journey_rate` | **5%** | 5% | The larger of journeys cut with a request in flight or unanswered over started journeys for the whole run and, with a graceful stop, journeys cut with a request left unanswered through all of it over those started in the final window (see [Interrupted journeys](#interrupted-journeys)) |
| `generator_resource_faults` | **0** | 0 | Count of operations that failed with error class `generator_fault` (the generator ran out of open files or local ports) |

`p99_wake_delay` became a default gate in ADR-037 (ADR-036 made it opt-in). A p99 between 2 ms and the gate is a warning in the verdict's reasons, not a validity failure. Where the run (or, in a fleet, a worker) recorded no `wake_delay_nano` samples (not Linux, or the probe's timerfd could not be created), its record has observed **-1**, "not measured": the default gate passes on it, as a default gate passes where a run has no data, while a gate set with `--gate p99_wake_delay=...` fails, since there is nothing to judge, and the reason says it was not measured.

Small samples: with fewer than 100 samples the p99 gates pass when at most one sample is over the limit, and `interrupted_journey_rate` ignores a single journey cut with a request in flight or unanswered. The reported value is always the true statistic.

### Interrupted journeys

A journey the end of the run cuts is `interrupted`. The cut found it in one of two states (ADR-038):

- **Waiting for the target**: an operation had been handed to an adapter and had no final outcome, in the journey or in any of its fork branches, or the journey was waiting for a correlated reply (`await`). An operation still waiting for a connection, a stream slot or a sidecar's credit counts: it was due and unanswered. So does a journey cut later, in think time or a pause, whose **last request got no answer**: it timed out, or failed with class `transport`, `socket` or `unavailable` (refused, reset, unreachable), and `onError: continue` let the journey go on. With forks, the last request of any branch. An error the target answered with (an HTTP 500) is an answer; an operation that never left the generator, or a message that expects no reply (`ws_send`), leaves the state as it was.
- **Between requests**: nothing was outstanding and the last request, if any, was answered. It was in think time, a pause or pacing, or between two steps. The counter `interrupted.between_requests` counts these; every interrupted journey writes it, as 0 or 1.

`interrupted_journey_rate` counts `interrupted - interrupted.between_requests`. The subtraction makes an unknown count against the run: evidence without the counter, and the share of a fleet worker that did not write it, is judged as if every interrupted journey was waiting for the target, as it was before the counter existed.

A journey with an operation that failed before the cut (and was not tolerated), or that had failed an assertion or a capture and was only waiting for its branches, is a failed journey, not an interrupted one. An arrival still waiting for an executor never started: it is missed.

A gRPC operation that inherits the run's end as its deadline and is answered `DEADLINE_EXCEEDED` within 5 ms of it is cut off, not timed out: the server was sent the deadline and can answer just before the generator's own context ends. An earlier `DEADLINE_EXCEEDED` is the server's own answer and counts as a `timeout`; so does any other adapter's timeout before the end.

Besides the gates, a run is also invalid with `no_load_offered`, and a distributed run with the fleet records (`missing_worker_evidence`, `worker_failover`, `worker_lost` and others). These are not gates and `--gate` cannot change them. The user-facing description is in [docs/guide.md](../docs/guide.md).

**Not implemented.** Earlier versions of this document listed `generator_cpu_util` (80%), `subscription_lag_p99` (1 s), `clock_offset_max` (5 ms) and `queue_saturation`. Typhon does not compute any of them, and they never affect a verdict. The nearest thing to `clock_offset_max` is opt-in: a distributed run with `controller --max-clock-skew` adds a `clock_skew_uncertainty_ms` record, which makes the fleet invalid when a worker's clock offset to the controller is unmeasured or more uncertain than the limit. It is not a default gate. See [ADR-035](../docs/adr/ADR-035.md).

Wall-clock dependence: **start barrier** and **hard end** use Unix time; all measures above use monotonic unless noted.

## Worked examples (hand reproduction)

These examples show the ADR-010 model. Three differences from the implementation matter when you reproduce them: every dropped arrival also counts as `missed` (so the missed rows include the drops); objectives use the statistics described under "How Typhon implements this today"; and under Queue a live run waits for room instead of dropping at a full queue (see [Queue](#queue-bounded)), so example B's 50 drops would show as scheduler lag, or as `queue_blocked` misses at the hard end.

Each example: 10 s steady window, target **1000 scheduled/s** → **10 000 scheduled** operations. Objective: `success_rate ≥ 99%` over **scheduled**. Validity: `missed_arrival_rate ≤ 0.1%`, `p99_scheduler_lag ≤ 2 ms`, `in_flight_ceiling_hit` = 0, `adapter_backpressure_time_fraction ≤ 1%`.

### Example A — Drop policy

System under test sustains only **700 op/s** dispatch. Policy **Drop**; queue depth 0; `in_flight_ceiling` not hit.

| Counter | Value |
| --- | ---: |
| scheduled | 10 000 |
| dispatched | 7 000 |
| dropped | 3 000 |
| completed | 7 000 |
| success | 6 965 |
| timeout | 20 |
| error | 15 |
| missed | 3 004 (30.04%: 3 000 drops + 4 others) |

Derived:

- Success rate = `6965 / 10000` = **69.65%** → objective **FAIL**.
- Missed arrival rate = `3004 / 10000` = **30.04%** → validity **FAIL** (> 0.1%).
- Scheduler lag p99 = **0.8 ms** → validity **PASS** (≤ 2 ms).
- Adapter backpressure fraction = **0.4%** → validity **PASS** (≤ 1%).
- In-flight ceiling hit = **0** → validity **PASS**.

**Verdict:** **invalid** (exit 2): the 3 000 drops fail `missed_arrival_rate`. The objective also fails on success rate, but a failed validity gate decides the exit code. Evidence cites `dropped=3000` and `missed=3004` against `scheduled=10000`.

### Example B — Queue policy

Bounded queue **1024**; sustained dequeue rate **950/s**. At second 8 the queue fills; **50** arrivals dropped at enqueue; no ceiling hit.

| Counter | Value |
| --- | ---: |
| scheduled | 10 000 |
| dispatched | 9 950 |
| dropped | 50 |
| completed | 9 950 |
| success | 9 900 |
| timeout | 30 |
| error | 20 |
| missed | 56 (0.56%: 50 drops + 6 others) |

Assume scheduler lag samples for dispatched ops: p99 **1.6 ms**; backpressure **0.7%**.

- Success rate = `9900 / 10000` = **99.0%** → objective **PASS** (≥ 99%).
- Missed = **0.56%** → validity **FAIL** (> 0.1%).
- p99 scheduler lag **1.6 ms** → validity **PASS**.
- Backpressure **0.7%** → validity **PASS**.
- Ceiling hit **0** → validity **PASS**.

**Verdict:** **invalid** (exit 2): the 50 drops at a full queue fail `missed_arrival_rate`, even though the objective alone would pass. Note `dispatched/scheduled = 99.5%`; ADR-010 still denominates by `scheduled`.

### Example C — Abort policy

`in_flight_ceiling = 512` hit at second 5; policy **Abort** freezes scheduling with **4 200 scheduled** in window (remaining arrivals never receive `intended`).

| Counter | Value |
| --- | ---: |
| scheduled | 4 200 |
| dispatched | 4 100 |
| dropped | 0 |
| aborted_in_flight_cancelled | 380 |
| completed | 3 720 |
| success | 3 700 |
| timeout | 10 |
| error | 10 |
| missed | 2 (0.048% of scheduled) |
| in_flight_ceiling_hit | **≥ 1** (first at 5.0 s) |

At abort: adapter backpressure fraction **2.1%** (wall); p99 scheduler lag **2.4 ms**.

- Success rate = `3700 / 4200` = **88.10%** → objective **FAIL**.
- Missed rate **0.048%** → within 0.1% alone (under Abort the arrival that met the ceiling is one of the 2 missed), but **in_flight_ceiling_hit ≥ 1** → validity **FAIL** (limit 0).
- p99 scheduler lag **2.4 ms** → validity **FAIL** (> 2 ms).
- Backpressure **2.1%** → validity **FAIL** (> 1%).

**Verdict:** **invalid**; objective fails. Partial window must not be compared to full-window benchmarks.

## Cross references

- Plan scenarios: `overload_policy`, `in_flight_ceiling`, workload model → this document.
- Evidence bundle: validity JSON mirrors signal names above.
- ADR-009 (headline = `completed − intended`), ADR-010 (scheduled denominator), ADR-011 (policies).