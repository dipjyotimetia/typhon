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
| **Scheduler lag** | hand-over − `intended` | `scheduler_lag_nano` | The scheduler's own delay: from an arrival's intended time to when it hands the arrival to the executor queue. One sample per open-loop arrival; closed-loop users record none |
| **Queue wait** | executor pick-up − hand-over | `queue_wait_nano` | Time a handed-over arrival waited for a free executor (ADR-022) |
| **Arrival latency** (headline) | `completed − intended` | the step's metric series | End-to-end from the operation's intended time to its outcome (ADR-009) |
| Service latency | `completed − dispatched` | metric `measure: service_nano` | Adapter and in-host execution after dispatch |
| First-byte service latency | `first_byte − dispatched` | metric `measure: ttfb_nano` | Time to the first adapter byte |
| Response transfer | `completed − first_byte` | (not recorded as a series) | Tail read or stream drain |

Scheduler lag and queue wait are separate series, with separate gates (`p99_scheduler_lag`, `p99_queue_wait`). Neither includes the time the adapter call itself takes.

**`intended` within a journey.** The first operation of a journey is due at the scheduler's intended arrival time. A later operation of the same journey is due when the journey reaches it, because the steps run one after another: measuring it from the arrival would fold every earlier step's time into its latency. So the headline latency of the first step includes scheduler lag and queue wait, and the headline latency of later steps does not.

**Headline latency** for objectives and dashboards is **arrival latency** unless a `MetricDef.measure` explicitly names another column.

**Clamping.** Every sample is recorded into an HDR histogram with a range of 1 µs to 1 h. A value below 1 µs, including a negative one, is recorded as 1 µs; a value above 1 h is recorded as 1 h. Typhon does not currently detect negative deltas or treat them as a clock fault. Service and first-byte samples are skipped when the adapter reported no dispatch time or a time before dispatch.

Percentiles (p50, p95, p99, …) are taken over the samples in the series a threshold reads.

## Phases (per-operation breakdown)

Besides the four timestamps, an adapter may report where an operation's time went, as named durations in
`typhon.adapter.v1` `Outcome.phases_nano` (nanoseconds). The canonical names are k6-aligned and defined in
`internal/engine/opmeta` (`opmeta.Phases`, in this order):

| Phase | Time spent |
| --- | --- |
| `blocked` | Waiting for a connection or stream slot before the request could start (HTTP connection-pool wait, gRPC connection ready) |
| `dns` | Resolving the target's name for a new connection; 0 when the connection was reused |
| `connect` | TCP connect of a new connection; 0 when reused |
| `tls` | TLS handshake of a new connection; 0 when reused |
| `sending` | Writing the request (headers and body) onto the wire |
| `waiting` | Request fully written to the first response byte (TTFB) |
| `receiving` | First response byte to the last byte read |

Rules:

- An adapter reports every canonical phase that applies to its protocol, **zeros included**, so a phase's mean is
  over all requests (k6 parity). Phases that do not apply to a protocol are left out, not sent as 0.
- Protocol-specific extra names are allowed when they match `^[a-z][a-z0-9_]{0,31}$` (for example WebSocket
  `handshake`). Other names are dropped. A negative duration is recorded as 0.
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
| `phase_nano:<phase>` | Every operation of the run |
| `phase_nano:<phase>:<scenario>.<step>` | Operations of one step, named like the metric labels (`step_<index>` / `scenario_<index>` when the plan has no metric for them) |

The per-step key joins scenario and step with `.`, like plan metric keys: a run-total histogram is stored as
`histograms/<series>.pb`, so a series key cannot contain `/`. A per-step key longer than 252 bytes is not recorded
(the run-wide series still is). Phase histograms merge across workers like every other histogram.

**Bytes.** Built-in adapters report application-level bytes (payload plus the protocol headers they can see)
through `opmeta.AddBytes`; out-of-process adapters set `Outcome.bytes_sent` / `bytes_received`. For each direction
the engine uses the Outcome field only when `opmeta` reported 0. Counters: `bytes.sent` and `bytes.received`
(run-wide) and `bytes.<scenario>.sent` / `bytes.<scenario>.received`, recorded for the same population as phases.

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

Operations wait in a FIFO bounded by plan/controller queue depth (default starting point **1024**). `dispatched` occurs when dequeued. If the queue is full at `intended`, behaviour matches **Drop** for that arrival and `dropped` increments. There is no separate queue-saturation signal: each dropped arrival also counts in `missed`, so sustained full queues fail the `missed_arrival_rate` gate, and long waits fail `p99_queue_wait`.

### Abort

On overload breach (queue full, in-flight ceiling, or explicit saturation signal), the worker **stops scheduling** new operations, cancels in-flight work per adapter cancel rules, and marks the scenario **aborted**. Scheduled count is frozen at abort; partial windows are invalid unless the plan defines a short ramp-down exception.

## Validity signals (default limits)

A run is **valid** only if every validity gate is within its limit. The gates are judged over the whole run. These are the implemented defaults (`DefaultGates` in `internal/engine/verdict/verdict.go`). `--gate ci` loosens three of them for shared CI runners. `--gate signal=lte:LIMIT` or `--gate signal=off` changes or drops one gate; a plan cannot change them.

| Signal | Default limit | `--gate ci` | Observed value |
| --- | --- | --- | --- |
| `missed_arrival_rate` | **0.1%** | 1% | `missed / scheduled`: arrivals due inside the run that never started (dropped, refused at an in-flight ceiling, still queued at the hard end, and so on). A late arrival is not missed; it counts in scheduler lag |
| `p99_scheduler_lag` | **2 ms** | 10 ms | p99 of `scheduler_lag_nano` (intended time to hand-over) |
| `p99_queue_wait` | **5 ms** | 20 ms | p99 of `queue_wait_nano` (hand-over to executor pick-up) |
| `in_flight_ceiling_hit` | **0** | 0 | Count of arrivals refused because a scenario's `inFlight` ceiling was reached |
| `adapter_backpressure_time_fraction` | **1%** | 1% | Time the generator waited for sidecar adapter credits, over the worker's run time (`credit_wait_nano / credit_window_nano`) |
| `interrupted_journey_rate` | **5%** | 5% | The larger of interrupted over started journeys for the whole run and, with a graceful stop, journeys cut with a request left unanswered over those started in the final window |
| `generator_resource_faults` | **0** | 0 | Count of operations that failed with error class `generator_fault` (the generator ran out of open files or local ports) |

Small samples: with fewer than 100 samples the two p99 gates pass when at most one sample is over the limit, and `interrupted_journey_rate` ignores a single interrupted journey. The reported value is always the true statistic.

Besides the gates, a run is also invalid with `no_load_offered`, and a distributed run with the fleet records (`missing_worker_evidence`, `worker_failover`, `worker_lost` and others). These are not gates and `--gate` cannot change them. The user-facing description is in [docs/guide.md](../docs/guide.md).

**Not implemented.** Earlier versions of this document listed `generator_cpu_util` (80%), `subscription_lag_p99` (1 s), `clock_offset_max` (5 ms) and `queue_saturation`. Typhon does not compute any of them, and they never affect a verdict. The nearest thing to `clock_offset_max` is opt-in: a distributed run with `controller --max-clock-skew` adds a `clock_skew_uncertainty_ms` record, which makes the fleet invalid when a worker's clock offset to the controller is unmeasured or more uncertain than the limit. It is not a default gate. See [ADR-035](../docs/adr/ADR-035.md).

Wall-clock dependence: **start barrier** and **hard end** use Unix time; all measures above use monotonic unless noted.

## Worked examples (hand reproduction)

These examples show the ADR-010 model. Two differences from the implementation matter when you reproduce them: every dropped arrival also counts as `missed` (so the missed rows include the drops), and objectives use the statistics described under "How Typhon implements this today".

Each example: 10 s steady window, target **1000 scheduled/s** → **10 000 scheduled** operations. Objective: `success_rate ≥ 99%` over **scheduled**. Validity: `missed_arrival_rate ≤ 0.1%`, `p99_scheduler_lag ≤ 2 ms`, no `in_flight_ceiling_hit`, `adapter_backpressure_time_fraction ≤ 1%`.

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
- In-flight ceiling hit = **false** → validity **PASS**.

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
- Ceiling hit **false** → validity **PASS**.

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
| in_flight_ceiling_hit | **true** (at 5.0 s) |

At abort: adapter backpressure fraction **2.1%** (wall); p99 scheduler lag **2.4 ms**.

- Success rate = `3700 / 4200` = **88.10%** → objective **FAIL**.
- Missed rate **0.048%** → within 0.1% alone, but **in_flight_ceiling_hit** → validity **FAIL**.
- p99 scheduler lag **2.4 ms** → validity **FAIL** (> 2 ms).
- Backpressure **2.1%** → validity **FAIL** (> 1%).

**Verdict:** **invalid**; objective fails. Partial window must not be compared to full-window benchmarks.

## Cross references

- Plan scenarios: `overload_policy`, `in_flight_ceiling`, workload model → this document.
- Evidence bundle: validity JSON mirrors signal names above.
- ADR-009 (headline = `completed − intended`), ADR-010 (scheduled denominator), ADR-011 (policies).