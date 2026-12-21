from __future__ import annotations

import asyncio
import time

import pytest

from typhon_sdk.adapter import Adapter, ExecLoop, OperationContext, OutcomeError, materialize
from typhon_sdk.clock import seconds_until
from typhon_sdk.proto import adapter_pb2 as pb


def op_frame(op_id: int, **kw: object) -> pb.ExecuteRequest:
    return pb.ExecuteRequest(operation=pb.Operation(op_id=op_id, kind="echo", **kw))  # type: ignore[arg-type]


def credit(n: int) -> pb.ExecuteRequest:
    return pb.ExecuteRequest(credit=pb.Credit(op_count=n))


def cancel(op_id: int = 0, up_to: int = 0) -> pb.ExecuteRequest:
    if up_to:
        return pb.ExecuteRequest(cancel=pb.Cancel(up_to_op_id=up_to))
    return pb.ExecuteRequest(cancel=pb.Cancel(op_id=op_id))


class Gated(Adapter):
    """Operations block until released; records concurrency."""

    def __init__(self) -> None:
        self.release: dict[int, asyncio.Event] = {}
        self.started: list[int] = []
        self.running = 0
        self.peak = 0

    def describe(self) -> pb.AdapterDescriptor:
        return pb.AdapterDescriptor(name="t", kinds=[pb.OperationKind(name="echo")])

    async def execute(self, operation: pb.Operation, context: OperationContext) -> pb.Outcome | None:
        self.running += 1
        self.peak = max(self.peak, self.running)
        self.started.append(operation.op_id)
        event = self.release.setdefault(operation.op_id, asyncio.Event())
        try:
            await event.wait()
        finally:
            self.running -= 1
        return None


def outcomes(sent: list[pb.ExecuteResponse]) -> list[pb.Outcome]:
    return [r.outcome for r in sent if r.WhichOneof("frame") == "outcome"]


async def settle() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


async def test_credits_bound_concurrency() -> None:
    h = Gated()
    sent: list[pb.ExecuteResponse] = []
    loop = ExecLoop(h, sent.append)
    loop.on_frame(credit(2))
    for i in range(1, 6):
        loop.on_frame(op_frame(i))
    await settle()
    assert h.started == [1, 2]
    assert loop.stats().stats.queue_depth == 3
    assert loop.stats().stats.in_flight_count == 2
    h.release.setdefault(1, asyncio.Event()).set()
    await settle()
    assert [o.op_id for o in outcomes(sent)] == [1]
    loop.on_frame(credit(1))
    await settle()
    assert h.started == [1, 2, 3]
    assert h.peak == 2
    await loop.close(cancel=True)


async def test_queued_cancel_answers_at_once_and_absorbs_refund() -> None:
    h = Gated()
    sent: list[pb.ExecuteResponse] = []
    loop = ExecLoop(h, sent.append)
    loop.on_frame(credit(1))
    for i in (1, 2, 3):
        loop.on_frame(op_frame(i))
    await settle()
    loop.on_frame(cancel(2))
    got = outcomes(sent)
    assert [(o.op_id, o.status) for o in got] == [(2, pb.OUTCOME_STATUS_CANCELLED)]
    # The host returns a credit for that outcome: it must not start op 3.
    loop.on_frame(credit(1))
    await settle()
    assert h.started == [1]
    h.release.setdefault(1, asyncio.Event()).set()
    loop.on_frame(credit(1))
    await settle()
    assert h.started == [1, 3]
    assert h.peak == 1
    await loop.close(cancel=True)


async def test_cancel_up_to_in_op_id_order() -> None:
    h = Gated()
    sent: list[pb.ExecuteResponse] = []
    loop = ExecLoop(h, sent.append)
    loop.on_frame(credit(1))
    for i in range(1, 5):
        loop.on_frame(op_frame(i))
    await settle()
    loop.on_frame(cancel(up_to=3))
    await settle()
    assert [(o.op_id, o.status) for o in outcomes(sent)] == [
        (2, pb.OUTCOME_STATUS_CANCELLED),
        (3, pb.OUTCOME_STATUS_CANCELLED),
        (1, pb.OUTCOME_STATUS_CANCELLED),
    ]
    assert loop.stats().stats.queue_depth == 1
    assert loop.stats().stats.error_count == 3
    await loop.close(cancel=True)


async def test_zero_cancel_targets_nothing() -> None:
    h = Gated()
    sent: list[pb.ExecuteResponse] = []
    loop = ExecLoop(h, sent.append)
    loop.on_frame(op_frame(1))
    loop.on_frame(cancel(0))
    loop.on_frame(pb.ExecuteRequest(cancel=pb.Cancel()))
    assert outcomes(sent) == []
    await loop.close(cancel=True)


async def test_waited_past_deadline_is_timeout_without_running() -> None:
    h = Gated()
    sent: list[pb.ExecuteResponse] = []
    loop = ExecLoop(h, sent.append)
    loop.on_frame(op_frame(1, deadline_unix_nano=time.time_ns() - 10**9))
    loop.on_frame(credit(1))
    await settle()
    assert h.started == []
    assert outcomes(sent)[0].status == pb.OUTCOME_STATUS_TIMEOUT


async def test_running_operation_times_out_after_deadline_and_grace() -> None:
    h = Gated()
    sent: list[pb.ExecuteResponse] = []
    loop = ExecLoop(h, sent.append)
    loop.on_frame(credit(1))
    loop.on_frame(op_frame(1, deadline_unix_nano=time.time_ns() + 20_000_000))
    await asyncio.sleep(1.2)
    got = outcomes(sent)
    assert [(o.op_id, o.status) for o in got] == [(1, pb.OUTCOME_STATUS_TIMEOUT)]


async def test_close_cancels_running_and_waits_for_outcomes() -> None:
    h = Gated()
    sent: list[pb.ExecuteResponse] = []
    loop = ExecLoop(h, sent.append)
    loop.on_frame(credit(2))
    loop.on_frame(op_frame(1))
    loop.on_frame(op_frame(2))
    await settle()
    await loop.close(cancel=True)
    assert [o.status for o in outcomes(sent)] == [pb.OUTCOME_STATUS_CANCELLED] * 2


class Sync(Adapter):
    def __init__(self) -> None:
        self.saw_cancel = False

    def describe(self) -> pb.AdapterDescriptor:
        return pb.AdapterDescriptor(name="t", kinds=[pb.OperationKind(name="echo")])

    def execute(self, operation: pb.Operation, context: OperationContext) -> pb.Outcome | None:  # type: ignore[override]
        if operation.op_id == 2:
            raise ValueError("boom")
        if operation.op_id == 3:
            # A thread cannot be interrupted: it polls instead.
            self.saw_cancel = context.cancelled.wait(5)
            return pb.Outcome(error_class="late")
        return None


async def test_plain_def_execute_runs_in_a_thread_and_holds_its_credit() -> None:
    h = Sync()
    sent: list[pb.ExecuteResponse] = []
    loop = ExecLoop(h, sent.append)
    loop.on_frame(credit(3))
    for i in (1, 2, 3):
        loop.on_frame(op_frame(i))
    await asyncio.sleep(0.1)
    loop.on_frame(cancel(3))
    await loop.close(cancel=False)
    by_id = {o.op_id: o for o in outcomes(sent)}
    assert by_id[1].status == pb.OUTCOME_STATUS_OK
    assert by_id[2].status == pb.OUTCOME_STATUS_ERROR
    assert by_id[2].error_message == "boom"
    # The handler returned normally after the cancel: its result stands.
    assert h.saw_cancel
    assert by_id[3].status == pb.OUTCOME_STATUS_OK
    assert loop.stats().stats.error_count == 1


OP = pb.Operation(op_id=7, kind="echo")


def test_materialize_fills_status_op_id_and_stamps() -> None:
    out = materialize(OP, 10, 30, None, None)
    assert (out.op_id, out.status) == (7, pb.OUTCOME_STATUS_OK)
    assert (out.dispatch_time_unix_nano, out.first_byte_time_unix_nano, out.complete_time_unix_nano) == (10, 10, 30)


def test_materialize_keeps_what_the_handler_set() -> None:
    out = materialize(
        OP,
        10,
        30,
        pb.Outcome(status=pb.OUTCOME_STATUS_REJECTED, dispatch_time_unix_nano=12, first_byte_time_unix_nano=20),
        None,
    )
    assert out.status == pb.OUTCOME_STATUS_REJECTED
    assert (out.dispatch_time_unix_nano, out.first_byte_time_unix_nano) == (12, 20)


def test_materialize_caps_first_byte_at_completion() -> None:
    out = materialize(OP, 50, 40, pb.Outcome(dispatch_time_unix_nano=50, complete_time_unix_nano=40), None)
    assert out.first_byte_time_unix_nano == 40


def test_materialize_maps_errors() -> None:
    assert materialize(OP, 1, 2, None, ValueError("x")).status == pb.OUTCOME_STATUS_ERROR
    assert materialize(OP, 1, 2, None, TimeoutError()).status == pb.OUTCOME_STATUS_TIMEOUT
    assert materialize(OP, 1, 2, None, asyncio.TimeoutError()).status == pb.OUTCOME_STATUS_TIMEOUT
    assert materialize(OP, 1, 2, None, asyncio.CancelledError()).status == pb.OUTCOME_STATUS_CANCELLED
    assert materialize(OP, 1, 2, None, ValueError()).error_message == "ValueError"
    err = OutcomeError("HTTP 503", error_class="http_status", native_code=503, outcome=pb.Outcome(bytes_received=12))
    out = materialize(OP, 1, 2, None, err)
    assert (out.status, out.error_class, out.native_code, out.bytes_received, out.error_message) == (
        pb.OUTCOME_STATUS_ERROR,
        "http_status",
        503,
        12,
        "HTTP 503",
    )
    rejected = OutcomeError("bad", status=pb.OUTCOME_STATUS_REJECTED)
    assert materialize(OP, 1, 2, None, rejected).status == pb.OUTCOME_STATUS_REJECTED


def test_materialize_refuses_a_wrong_return_type() -> None:
    with pytest.raises(TypeError):
        materialize(OP, 1, 2, {"status": 1}, None)  # type: ignore[arg-type]


def test_seconds_until() -> None:
    now = 1_800_000_000_000_000_000
    assert seconds_until(0, now) is None
    assert seconds_until(5_000_000, now) is None
    assert seconds_until(now + 2 * 10**9, now) == 2.0
