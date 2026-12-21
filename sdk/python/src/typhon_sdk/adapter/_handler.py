"""The handler interface an adapter implements."""

from __future__ import annotations

import datetime
import inspect
import json
import threading
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

from typhon_sdk._proto.typhon.adapter.v1 import adapter_pb2 as pb
from typhon_sdk.clock import UNIX_DEADLINE_FLOOR

#: The kind name reserved for the engine's own drivers (ADR-008).
RESERVED_KIND = "step"


class OutcomeError(Exception):
    """Fails an operation with a chosen status and error class. Raise it from
    :meth:`Adapter.execute`.

    Example::

        raise OutcomeError("HTTP 503", error_class="http_status", native_code=503)
    """

    def __init__(
        self,
        message: str,
        *,
        status: pb.OutcomeStatus = pb.OUTCOME_STATUS_ERROR,
        error_class: str = "",
        native_code: int = 0,
        outcome: pb.Outcome | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.error_class = error_class
        self.native_code = native_code
        #: Other outcome fields to report with the failure (phases, bytes, captures).
        self.outcome = outcome


class SessionError(Exception):
    """Refuses a session open; the host gets SessionFailed with this class."""

    def __init__(self, message: str, *, error_class: str = "session") -> None:
        super().__init__(message)
        self.error_class = error_class


@dataclass(frozen=True)
class SubscribeEvent:
    """One event from a subscription. receive_time_unix_nano defaults to
    :func:`typhon_sdk.clock.mono_nano`."""

    payload: bytes | str
    receive_time_unix_nano: int = 0


class OperationCancelled(Exception):  # noqa: N818 - reads as the event, like asyncio.CancelledError
    """The host cancelled the operation, or its stream ended. Raise it (or
    let :meth:`OperationContext.raise_if_cancelled` raise it) to answer
    CANCELLED; the SDK also answers CANCELLED for it whatever else the
    handler set."""


class _CancelState:
    """Why and whether an operation was cancelled, shared with its context."""

    __slots__ = ("event", "reason")

    def __init__(self) -> None:
        # Set on cancel; what a plain-def handler waits on or polls.
        self.event = threading.Event()
        # "cancelled" or "timeout" once the SDK cancelled the operation.
        self.reason: str | None = None


class OperationContext:
    """What :meth:`Adapter.execute` runs with besides the operation.

    The operation is cancelled when the host cancels it, when its deadline
    plus :data:`typhon_sdk.clock.DEADLINE_GRACE` passes, or when the stream
    ends. An ``async def`` execute then sees :class:`asyncio.CancelledError`
    at its next ``await``; a plain ``def`` execute, which runs in a worker
    thread that cannot be interrupted, should check :attr:`cancelled` or
    call :meth:`raise_if_cancelled` between steps (or :meth:`wait` instead
    of sleeping). The SDK sends the outcome only once ``execute`` has
    returned, so a handler that ignores cancellation keeps its credit until
    the work ends, and an outcome it returns is reported as returned.
    """

    __slots__ = ("_json", "_state", "deadline", "operation")

    def __init__(self, operation: pb.Operation, state: _CancelState | None = None) -> None:
        self.operation = operation
        self._state = state if state is not None else _CancelState()
        #: The deadline as an aware UTC datetime, or None when the operation has none.
        self.deadline: datetime.datetime | None = None
        if operation.deadline_unix_nano >= UNIX_DEADLINE_FLOOR:
            self.deadline = datetime.datetime.fromtimestamp(
                operation.deadline_unix_nano / 1e9, tz=datetime.timezone.utc
            )
        self._json: tuple[Any] | None = None

    @property
    def cancelled(self) -> bool:
        """True once the operation is cancelled or past its deadline plus grace."""
        return self._state.event.is_set()

    def wait(self, timeout: float | None = None) -> bool:
        """Blocks a plain-def handler for up to timeout seconds, waking early
        on cancellation; returns :attr:`cancelled`. Use it instead of
        :func:`time.sleep`. Do not call it from ``async def`` code."""
        return self._state.event.wait(timeout)

    def raise_if_cancelled(self) -> None:
        """Raises :class:`OperationCancelled` once the operation is cancelled,
        or :class:`TimeoutError` once it is past its deadline plus grace, so
        the outcome is CANCELLED or TIMEOUT."""
        if not self._state.event.is_set():
            return
        if self._state.reason == "timeout":
            raise TimeoutError("operation deadline exceeded")
        raise OperationCancelled("operation cancelled")

    def json(self) -> Any:
        """The operation's payload parsed as JSON (the plan compiler sends JSON)."""
        if self._json is None:
            self._json = (json.loads(self.operation.payload),)
        return self._json[0]

    def seconds_left(self) -> float | None:
        """Seconds until the deadline, or None when there is none."""
        if self.deadline is None:
            return None
        return (self.deadline - datetime.datetime.now(datetime.timezone.utc)).total_seconds()


class Adapter:
    """An adapter: one operation at a time. The SDK owns the Execute stream,
    credits, cancellation, deadlines, stats and sessions; a handler never
    sees stream framing.

    Subclass it and override :meth:`describe` and :meth:`execute`; every
    other method has a default. Methods may be ``async def`` or plain
    ``def``; a plain ``execute`` runs in a worker thread so it does not
    block the event loop, and then cannot be interrupted when it is
    cancelled.
    """

    def describe(self) -> pb.AdapterDescriptor:
        """What the adapter supports. contract_version may be left empty: the
        SDK fills it in. The reserved kind "step" is refused."""
        raise NotImplementedError

    async def validate(self, request: pb.ValidateRequest) -> list[str]:
        """Dry-runs kinds and a sample payload; returns one string per problem.
        The default refuses the reserved kind "step" and kinds that
        :meth:`describe` does not list."""
        descriptor = self.describe()
        if inspect.isawaitable(descriptor):
            descriptor = await descriptor
        offered = {k.name for k in descriptor.kinds}
        problems = []
        for kind in request.kinds:
            if kind.name == RESERVED_KIND:
                problems.append(f'kind "{RESERVED_KIND}" is reserved for the engine\'s own drivers')
            elif kind.name not in offered:
                problems.append(f'unknown kind "{kind.name}"')
        return problems

    async def prepare(self, request: pb.PrepareRequest) -> None:
        """One-time setup, the only call that carries secrets. Raise to refuse
        the configuration: the host gets FAILED_PRECONDITION with the error's
        message. The host calls it again after a sidecar restart."""

    async def execute(self, operation: pb.Operation, context: OperationContext) -> pb.Outcome | None:
        """Runs one operation. Return an Outcome (or None); unset fields are
        filled in: op_id, timestamps, and a status of OK. Raise to fail it:
        an :class:`OutcomeError` keeps its status and class,
        :class:`TimeoutError` becomes TIMEOUT, a cancellation becomes
        CANCELLED (or TIMEOUT when the deadline caused it), and any other
        exception becomes ERROR with its message."""
        raise NotImplementedError

    async def open_session(self, open: pb.SessionOpen) -> None:
        """Opens a session. Raise (a :class:`SessionError` to choose the
        class) to answer SessionFailed. The default accepts every open."""

    async def close_session(self, session_key: str) -> None:
        """Closes a session."""

    def subscribe(self, request: pb.SubscribeRequest) -> AsyncIterator[SubscribeEvent]:
        """Streams events for a Subscribe-shaped kind as an async generator;
        the SDK stops it at the request's deadline or when the host cancels.
        The default answers UNIMPLEMENTED."""
        raise NotImplementedError

    async def shutdown(self, request: pb.ShutdownRequest) -> None:
        """Tears the adapter down. The SDK calls it at most once."""
