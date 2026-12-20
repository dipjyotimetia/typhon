# Adapter contract v1: lifecycle and flow control

**Contract version:** 1.0.0 (`contracts/VERSION`). Schema:
`proto/typhon/adapter/v1/adapter.proto`, package `typhon.adapter.v1`,
service `typhon.adapter.v1.AdapterService`.

## Lifecycle order

On a single adapter instance the host MUST drive RPCs in this order:

1. **Describe**: discover kinds and the session model before planning.
   `DescribeResponse.adapter.contract_version` MUST have major version `1`.
2. **Validate**: optional dry run of payloads and kind declarations. The
   request is valid when `ValidateResponse.problems` is empty.
3. **Prepare**: one-time setup. **Secrets appear only in PrepareRequest** and
   MUST NOT be sent on Execute, ManageSessions or Subscribe.
4. **ManageSessions** (when `session_model` is `SESSION_MODEL_SESSION`): open
   sessions before operations that need them.
5. **Execute**: bidirectional stream of operations until the scenario ends.
6. **Subscribe**: optional push/event channels, may run concurrently with
   Execute.
7. **Shutdown**: graceful teardown after all streams complete or on fault.

Reverse order on teardown: close Subscribe, close Execute, close
ManageSessions, then Shutdown.

**Restart.** When a sidecar process dies, the host starts a new one, calls
Describe, then replays the run's last **Prepare** and reopens every live
session before it sends another operation, so each process still sees
Prepare exactly once and needs no persistent state to survive a restart.

## Errors

RPC failures are canonical gRPC status codes.

- **Prepare** that cannot make the adapter ready returns
  `FAILED_PRECONDITION` with a message saying why. The host reports
  `prepare: <message>` and does not run the scenario. There is no in-band
  `ready` flag.
- **Describe** answered with `UNIMPLEMENTED` means the sidecar was built
  against another contract (for example v0). The host refuses it at once with
  "sidecar does not implement typhon.adapter.v1; rebuild it against contract
  1.x" and does not retry.

## Enums and UNSPECIFIED

Every enum has a zero value `<ENUM>_UNSPECIFIED` that means "not set".

- **`Outcome.status`** MUST be set. The host treats a received
  `OUTCOME_STATUS_UNSPECIFIED` as `OUTCOME_STATUS_ADAPTER_FAULT` with error
  class `status_unspecified`, so a forgotten status shows as a failure, never
  as a silent success. The Go SDK (`pkg/adaptersdk`) sets `OUTCOME_STATUS_OK`
  when a handler returns no error and leaves the status unset, and
  `OUTCOME_STATUS_ERROR` when it returns an error.
- When an outcome has no `error_class`, the host uses the status token:
  `ok`, `error`, `timeout`, `cancelled`, `rejected`, `generator_fault`,
  `adapter_fault`. These tokens name failure counters and are stable.
- `OperationKind.interaction_shape`, `AdapterDescriptor.session_model` and
  `CaptureRule.source` SHOULD be set; UNSPECIFIED means the adapter did not
  say.

## Credits

The host issues **Credit** frames on `Execute` to bound in-flight work. An
adapter MUST NOT dispatch more concurrent operations than the sum of unspent
credits minus completed outcomes. The host sends its whole window (256 by
default, a host setting) when the stream opens, then one credit for each
outcome it receives. Adapters do not advertise or echo credits.

## Cancel target

**Cancel** names its target with a oneof:

- `op_id`: cancel the one operation with this id.
- `up_to_op_id`: cancel every operation whose `op_id` is less than or equal
  to this one, preserving newer work.

## Deadline

Each **Operation** carries `deadline_unix_nano` on the host clock. Host times
are Unix nanoseconds on a clock that starts at wall time and advances
monotonically, so an adapter can treat the deadline as an absolute wall-clock
time, as the Go SDK does. Zero means no deadline. After the deadline, the
adapter SHOULD abort the in-flight call and emit `OUTCOME_STATUS_TIMEOUT` (or
`OUTCOME_STATUS_CANCELLED` if a matching Cancel arrived).

## Liveness

While **Execute** is open, the adapter SHOULD emit **AdapterStats** on
`ExecuteResponse` about once a second (the Go SDK does). A host MAY mark an
adapter failed after three consecutive missing intervals while operations are
outstanding. The host does not enforce this yet: it detects a dead sidecar by
its process exiting or its stream breaking, and restarts it (see Restart).

`SessionPing.send_time_unix_nano` is echoed in
`SessionPong.ping_send_time_unix_nano`.

## Outcome times

`dispatch_time_unix_nano`, `first_byte_time_unix_nano` and
`complete_time_unix_nano` may be taken on the adapter's own clock. When they
fall outside the host's own send and receive times for the operation, the
host shifts them into that window, keeping their spacing, so an adapter on a
different clock still reports correct latency phases.

## Reserved kind `step`

The operation kind name `step` is reserved for built-in engine drivers
(ADR-008). Sidecar adapters MUST NOT register it in **Describe**.
