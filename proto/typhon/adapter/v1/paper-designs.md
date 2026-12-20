# Adapter v1 paper designs (no schema changes)

Illustrative mappings of real systems onto the `typhon.adapter.v1` contract. Payloads are JSON in `Operation.payload`; captures use JSON Pointer rules.

## Kafka — produce and consume

**Describe kinds**

| Kind | `interaction_shape` | Notes |
|------|---------------------|--------|
| `kafka.produce` | `INTERACTION_SHAPE_SEND` | Key/value/topic in payload |
| `kafka.consume` | `INTERACTION_SHAPE_SUBSCRIBE` | `Subscribe` + `SubscribeResponse` for records |

**Produce (`kafka.produce`)**

```json
{"topic":"orders","key":"%slot:1%","value":"%slot:2%","acks":"all"}
```

- One `Operation` per record; `CaptureRule` on metadata offset if needed.
- Session: optional `ManageSessions` open per cluster id; secrets (`sasl.password`) only in **Prepare**.

**Consume (`kafka.consume`)**

- `SubscribeRequest.channel = "kafka:orders"`, `filter_json` = `{"group":"load-1"}`.
- Adapter maps each record to `SubscribeResponse.payload` (JSON envelope with topic, partition, offset, value).
- Interpreter correlates via plan `AWAIT_REG` / subscription ids.

## gRPC — unary and server stream

**Kinds**

| Kind | Shape |
|------|-------|
| `grpc.unary` | `INTERACTION_SHAPE_CALL` |
| `grpc.server_stream` | `INTERACTION_SHAPE_STREAM` |

**Unary payload**

```json
{"service":"ledger.Ledger","method":"Post","message":{...}}
```

`Operation.deadline_unix_nano` maps to gRPC deadline; phases in `Outcome.phases_nano` (`dns`, `connect`, `ttfb`).

**Server stream**

1. `grpc.server_stream` `STREAM_OPEN` equivalent: first `Operation` with `interaction_shape` `INTERACTION_SHAPE_STREAM` opens the call.
2. `STREAM_RECV` implemented as repeated outcomes or Subscribe channel `grpc:stream:{op_id}` emitting a `SubscribeResponse` per message.
3. `STREAM_CLOSE` → Cancel with `target.up_to_op_id = op_id`.

## Temporal — workflow execution

**Kinds**

| Kind | Shape |
|------|-------|
| `temporal.start_workflow` | `INTERACTION_SHAPE_CALL` |
| `temporal.signal` | `INTERACTION_SHAPE_SEND` |
| `temporal.query` | `INTERACTION_SHAPE_CALL` |

**Start workflow**

```json
{
  "namespace": "banking",
  "task_queue": "load",
  "workflow_type": "TransferWorkflow",
  "input": {"from":"%slot:1%","to":"%slot:2%","amount":100}
}
```

- **Prepare** supplies TLS cert and API key in `secrets`.
- Outcome `captures_json` holds `workflow_id` and `run_id` for downstream steps.
- Long polls use `deadline_unix_nano` + host cancel; worker reuse via **ManageSessions** keyed by `task_queue`.
