"""One Execute stream's state: credits, queue, running operations, stats."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from typhon_sdk._proto.typhon.adapter.v1 import adapter_pb2 as pb
from typhon_sdk.adapter._handler import Adapter, OperationCancelled, OperationContext, OutcomeError, _CancelState
from typhon_sdk.clock import DEADLINE_GRACE, mono_nano, past_deadline, seconds_until

_CANCELLED = "cancelled"
_TIMEOUT = "timeout"


async def maybe_await(value: Any) -> Any:
    """Awaits value when it is awaitable: handler methods may be async def or def."""
    if inspect.isawaitable(value):
        return await value
    return value


class _Running(_CancelState):
    __slots__ = ("started", "sync", "task")

    def __init__(self) -> None:
        super().__init__()
        self.task: asyncio.Task[None] | None = None
        # The task has entered _run: cancelling it now reaches the handler.
        self.started = False
        # A plain-def handler runs in a thread that cannot be stopped: its
        # outcome must wait for it, so its task is never cancelled.
        self.sync = False

    def cancel(self, reason: str) -> None:
        if self.reason is None:
            self.reason = reason
        self.event.set()
        # A task that has not started yet sees reason in _run and answers
        # without calling the handler; cancelling it would skip _run's body
        # and lose the outcome.
        if self.started and not self.sync and self.task is not None:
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

    Plain-def handlers run on threads of the loop's own pool, at most
    max_threads at once; the dispatch stamp is taken on the thread, so time
    spent waiting for one is not counted as latency.

    Not thread-safe: use it from one event loop.
    """

    def __init__(
        self, handler: Adapter, send: Callable[[pb.ExecuteResponse], None], *, max_threads: int = 1024
    ) -> None:
        self._handler = handler
        self._send = send
        self._max_threads = max_threads
        self._pool: ThreadPoolExecutor | None = None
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
        if self._pool is not None:
            self._pool.shutdown(wait=False)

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
            running = _Running()
            self._active[op_id] = running
            task = asyncio.get_running_loop().create_task(self._run(op, running), name=f"typhon-op-{op_id}")
            running.task = task
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _run(self, op: pb.Operation, running: _Running) -> None:
        running.started = True
        dispatched = mono_nano()
        if running.reason is not None:
            # Cancelled after it took its credit but before it started.
            outcome = materialize(op, dispatched, dispatched, None, OperationCancelled("operation cancelled"))
        elif past_deadline(op.deadline_unix_nano):
            # It waited for a credit past its deadline: answer without running.
            outcome = materialize(op, dispatched, dispatched, None, TimeoutError("operation deadline exceeded"))
        else:
            fn = _route(self._handler, op)
            running.sync = not _is_async(fn)
            loop = asyncio.get_running_loop()
            timer = None
            left = seconds_until(op.deadline_unix_nano)
            if left is not None:
                timer = loop.call_later(max(0.0, left + DEADLINE_GRACE), running.cancel, _TIMEOUT)
            context = OperationContext(op, running)
            result: Any = None
            error: BaseException | None = None
            try:
                if running.sync:
                    dispatched, result, error = await loop.run_in_executor(
                        self._thread_pool(), _call_sync, fn, op, context
                    )
                else:
                    result = await fn(op, context)
            except asyncio.CancelledError as exc:
                if running.reason is None:
                    # Not ours: the stream's own task is being torn down.
                    error = OperationCancelled(str(exc) or "operation cancelled")
                elif running.reason == _TIMEOUT:
                    error = TimeoutError("operation deadline exceeded")
                else:
                    error = OperationCancelled("operation cancelled")
            except Exception as exc:
                error = exc
            finally:
                if timer is not None:
                    timer.cancel()
            completed = max(mono_nano(), dispatched)
            try:
                outcome = materialize(op, dispatched, completed, result, error)
            except TypeError as exc:
                # A handler bug (a wrong return type) still answers the op.
                outcome = materialize(op, dispatched, completed, None, exc)
        self._active.pop(op.op_id, None)
        if outcome.status != pb.OUTCOME_STATUS_OK:
            self._errors += 1
        self._send(pb.ExecuteResponse(outcome=outcome))

    def _thread_pool(self) -> ThreadPoolExecutor:
        if self._pool is None:
            self._pool = ThreadPoolExecutor(max_workers=self._max_threads, thread_name_prefix="typhon-op")
        return self._pool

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
                pb.ExecuteResponse(outcome=materialize(op, now, now, None, OperationCancelled("operation cancelled")))
            )


def _route(handler: Adapter, op: pb.Operation) -> Callable[[pb.Operation, OperationContext], Any]:
    """The function that runs op: a builder adapter picks one per kind, so a
    plain-def kind runs on a thread even though the adapter is built."""
    route = getattr(handler, "_typhon_route", None)
    if route is not None:
        fn: Callable[[pb.Operation, OperationContext], Any] = route(op)
        return fn
    return handler.execute


def _is_async(fn: Callable[..., Any]) -> bool:
    # A function or method defined with async def; anything else is called
    # on a thread (a plain def that returns an awaitable is not supported).
    return inspect.iscoroutinefunction(fn)


def _call_sync(
    fn: Callable[[pb.Operation, OperationContext], Any], op: pb.Operation, context: OperationContext
) -> tuple[int, Any, BaseException | None]:
    """Runs a plain-def handler on a pool thread, stamping dispatch there."""
    dispatched = mono_nano()
    try:
        return dispatched, fn(op, context), None
    except Exception as exc:
        return dispatched, None, exc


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
        if isinstance(error, (OperationCancelled, asyncio.CancelledError)):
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
