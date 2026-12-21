"""One Execute stream's state: credits, queue, running operations, stats."""

from __future__ import annotations

import asyncio
import inspect
import threading
from collections.abc import Callable
from typing import Any

from typhon_sdk._proto.typhon.adapter.v1 import adapter_pb2 as pb
from typhon_sdk.adapter._handler import Adapter, OperationContext, OutcomeError
from typhon_sdk.clock import DEADLINE_GRACE, mono_nano, past_deadline, seconds_until

_CANCELLED = "cancelled"
_TIMEOUT = "timeout"


async def maybe_await(value: Any) -> Any:
    """Awaits value when it is awaitable: handler methods may be async def or def."""
    if inspect.isawaitable(value):
        return await value
    return value


class _Running:
    __slots__ = ("event", "interrupt", "reason", "task")

    def __init__(self, interrupt: bool) -> None:
        self.task: asyncio.Task[None] | None = None
        # Why the SDK cancelled the operation: _CANCELLED or _TIMEOUT.
        self.reason: str | None = None
        # Set on cancel; what a plain-def handler polls (context.cancelled).
        self.event = threading.Event()
        # Cancel the task too. Not for a plain-def handler: its thread
        # cannot be stopped, and the outcome must wait for it.
        self.interrupt = interrupt

    def cancel(self, reason: str) -> None:
        if self.reason is None:
            self.reason = reason
        self.event.set()
        if self.interrupt and self.task is not None:
            self.task.cancel()


class ExecLoop:
    """One Execute stream's state. It follows the Go SDK (pkg/adaptersdk)
    rule for rule, so every SDK reports the same numbers:

    - The host grants credits; at most that many operations run at once.
      Operations without a credit wait in arrival order.
    - A queued operation whose deadline has passed by the time it gets a
      credit is answered TIMEOUT without reaching the handler.
    - A Cancel cancels running operations and answers queued ones CANCELLED
      at once. Those never took a credit, but the host returns one credit
      for every outcome, so as many later credits are absorbed (the refund).
    - Every operation gets exactly one outcome, sent once its handler has
      returned.

    Not thread-safe: use it from one event loop.
    """

    def __init__(self, handler: Adapter, send: Callable[[pb.ExecuteResponse], None]) -> None:
        self._handler = handler
        self._send = send
        self._sync_execute = not inspect.iscoroutinefunction(handler.execute)
        self._credits = 0
        self._refund = 0
        self._errors = 0
        # dicts keep insertion order: the queue and its index in one.
        self._queued: dict[int, pb.Operation] = {}
        self._active: dict[int, _Running] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._closed = False

    def on_frame(self, request: pb.ExecuteRequest) -> None:
        """Applies one frame from the host."""
        which = request.WhichOneof("frame")
        if which == "credit":
            self._add_credit(request.credit.op_count)
        elif which == "cancel":
            self._apply_cancel(request.cancel)
        elif which == "operation":
            self._enqueue(request.operation)

    def stats(self) -> pb.ExecuteResponse:
        """The stats frame the stream reports about once a second."""
        return pb.ExecuteResponse(
            stats=pb.AdapterStats(
                queue_depth=len(self._queued),
                in_flight_count=len(self._active),
                error_count=self._errors,
            )
        )

    async def close(self, cancel: bool) -> None:
        """Ends the loop: no more operations start. With cancel set, running
        operations are cancelled. Returns once every running operation has
        sent its outcome."""
        self._closed = True
        if cancel:
            for running in list(self._active.values()):
                running.cancel(_CANCELLED)
        while self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

    def _add_credit(self, n: int) -> None:
        absorbed = min(n, self._refund)
        self._refund -= absorbed
        self._credits += n - absorbed
        self._drain()

    def _enqueue(self, op: pb.Operation) -> None:
        if self._closed:
            return
        self._queued[op.op_id] = op
        self._drain()

    def _drain(self) -> None:
        while not self._closed and self._credits > 0 and self._queued:
            op_id = next(iter(self._queued))
            op = self._queued.pop(op_id)
            self._credits -= 1
            running = _Running(interrupt=not self._sync_execute)
            self._active[op_id] = running
            task = asyncio.get_running_loop().create_task(self._run(op, running), name=f"typhon-op-{op_id}")
            running.task = task
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _run(self, op: pb.Operation, running: _Running) -> None:
        dispatched = mono_nano()
        if past_deadline(op.deadline_unix_nano):
            # It waited for a credit past its deadline: answer without running.
            outcome = materialize(op, dispatched, dispatched, None, TimeoutError("operation deadline exceeded"))
        else:
            loop = asyncio.get_running_loop()
            timer = None
            left = seconds_until(op.deadline_unix_nano)
            if left is not None:
                timer = loop.call_later(max(0.0, left + DEADLINE_GRACE), running.cancel, _TIMEOUT)
            result: Any = None
            error: BaseException | None = None
            try:
                result = await self._call(op, running)
            except asyncio.CancelledError as exc:
                if running.reason is None:
                    # Not ours: the stream's own task is being torn down.
                    error = exc
                elif running.reason == _TIMEOUT:
                    error = TimeoutError("operation deadline exceeded")
                else:
                    error = _CancelledError("operation cancelled")
            except Exception as exc:
                error = exc
            finally:
                if timer is not None:
                    timer.cancel()
            completed = max(mono_nano(), dispatched)
            if isinstance(error, asyncio.CancelledError):
                error = _CancelledError("operation cancelled")
            try:
                outcome = materialize(op, dispatched, completed, result, error)
            except TypeError as exc:
                # A handler bug (a wrong return type) still answers the op.
                outcome = materialize(op, dispatched, completed, None, exc)
        self._active.pop(op.op_id, None)
        if outcome.status != pb.OUTCOME_STATUS_OK:
            self._errors += 1
        self._send(pb.ExecuteResponse(outcome=outcome))

    async def _call(self, op: pb.Operation, running: _Running) -> Any:
        context = OperationContext(op, running.event)
        if self._sync_execute:
            return await asyncio.to_thread(self._handler.execute, op, context)
        return await self._handler.execute(op, context)

    def _apply_cancel(self, cancel: pb.Cancel) -> None:
        dropped: list[pb.Operation] = []
        which = cancel.WhichOneof("target")
        if which == "op_id":
            target = cancel.op_id
            if target != 0:
                running = self._active.get(target)
                if running is not None:
                    running.cancel(_CANCELLED)
                op = self._queued.pop(target, None)
                if op is not None:
                    dropped.append(op)
        elif which == "up_to_op_id":
            bound = cancel.up_to_op_id
            if bound != 0:
                for op_id, running in list(self._active.items()):
                    if op_id <= bound:
                        running.cancel(_CANCELLED)
                for op_id in [i for i in self._queued if i <= bound]:
                    dropped.append(self._queued.pop(op_id))
                # Answer in op_id order, as the queue would have run them.
                dropped.sort(key=lambda o: o.op_id)
        self._refund += len(dropped)
        for op in dropped:
            now = mono_nano()
            self._errors += 1
            self._send(
                pb.ExecuteResponse(outcome=materialize(op, now, now, None, _CancelledError("operation cancelled")))
            )


class _CancelledError(Exception):
    """An operation the host cancelled (or whose stream ended)."""


def materialize(
    op: pb.Operation,
    dispatched: int,
    completed: int,
    result: pb.Outcome | None,
    error: BaseException | None,
) -> pb.Outcome:
    """Turns a handler's result into the outcome sent to the host, as the Go
    SDK does:

    - A cancellation becomes CANCELLED and :class:`TimeoutError` becomes
      TIMEOUT, whatever else it carries.
    - An :class:`OutcomeError` keeps its status (ERROR by default), class
      and code. Any other exception becomes ERROR with its message.
    - A result with its status left UNSPECIFIED becomes OK; returning None
      is OK too. The wire always carries an explicit status.
    - op_id and unset dispatch, first-byte and complete stamps are filled in.
    """
    out = pb.Outcome()
    if error is None:
        if result is not None:
            if not isinstance(result, pb.Outcome):
                raise TypeError(f"execute returned {type(result).__name__}, want typhon.adapter.v1.Outcome or None")
            out.CopyFrom(result)
        if out.status == pb.OUTCOME_STATUS_UNSPECIFIED:
            out.status = pb.OUTCOME_STATUS_OK
    else:
        if isinstance(error, OutcomeError):
            if error.outcome is not None:
                out.CopyFrom(error.outcome)
            out.status = error.status if error.status != pb.OUTCOME_STATUS_UNSPECIFIED else pb.OUTCOME_STATUS_ERROR
            if error.error_class:
                out.error_class = error.error_class
            if error.native_code:
                out.native_code = error.native_code
        else:
            out.status = pb.OUTCOME_STATUS_ERROR
        if isinstance(error, (_CancelledError, asyncio.CancelledError)):
            out.status = pb.OUTCOME_STATUS_CANCELLED
        elif isinstance(error, (TimeoutError, asyncio.TimeoutError)):
            out.status = pb.OUTCOME_STATUS_TIMEOUT
        if not out.error_message:
            out.error_message = str(error) or type(error).__name__
    if out.op_id == 0:
        out.op_id = op.op_id
    if out.dispatch_time_unix_nano == 0:
        out.dispatch_time_unix_nano = dispatched
    if out.complete_time_unix_nano == 0:
        out.complete_time_unix_nano = completed
    if out.first_byte_time_unix_nano == 0:
        first = out.dispatch_time_unix_nano
        if out.complete_time_unix_nano != 0 and (first == 0 or first > out.complete_time_unix_nano):
            first = out.complete_time_unix_nano
        out.first_byte_time_unix_nano = first
    return out
