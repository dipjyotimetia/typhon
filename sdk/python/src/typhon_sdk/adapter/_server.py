"""Serving an adapter as typhon.adapter.v1.AdapterService."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import stat
import sys
from collections.abc import AsyncIterator, Sequence
from typing import Any

import grpc
import grpc.aio

from typhon_sdk._proto.typhon.adapter.v1 import adapter_pb2 as pb
from typhon_sdk._proto.typhon.adapter.v1 import adapter_pb2_grpc as pb_grpc
from typhon_sdk._version import CONTRACT_VERSION
from typhon_sdk.adapter._exec import ExecLoop, maybe_await
from typhon_sdk.adapter._handler import RESERVED_KIND, Adapter, SessionError
from typhon_sdk.clock import UNIX_DEADLINE_FLOOR, mono_nano, seconds_until

log = logging.getLogger("typhon_sdk.adapter")

_Ctx = grpc.aio.ServicerContext[Any, Any]


def socket_from_args(argv: Sequence[str] | None = None) -> str | None:
    """The socket path from command-line arguments: ``-socket <path>``,
    ``--socket <path>``, ``-socket=<path>`` or ``--socket=<path>``. The engine
    passes ``-socket <path>`` when it starts a sidecar."""
    args = list(sys.argv[1:] if argv is None else argv)
    for i, arg in enumerate(args):
        if arg in ("-socket", "--socket"):
            return args[i + 1] if i + 1 < len(args) else None
        for prefix in ("-socket=", "--socket="):
            if arg.startswith(prefix):
                return arg[len(prefix) :]
    return None


def check_descriptor(descriptor: pb.AdapterDescriptor) -> pb.AdapterDescriptor:
    """Checks a descriptor and fills in the contract version. Raises
    ValueError when it cannot be served: no name, no kinds, a duplicate
    kind, the reserved kind "step", or a contract major version other
    than 1."""
    d = pb.AdapterDescriptor()
    d.CopyFrom(descriptor)
    if not d.contract_version:
        d.contract_version = CONTRACT_VERSION
    major = CONTRACT_VERSION.split(".")[0]
    problems = []
    if not d.name:
        problems.append("the adapter has no name")
    if d.contract_version.split(".")[0] != major:
        problems.append(f"contract_version {d.contract_version} is not {major}.x")
    if not d.kinds:
        problems.append("the adapter offers no kinds")
    seen: set[str] = set()
    for kind in d.kinds:
        if not kind.name:
            problems.append("a kind has no name")
        elif kind.name == RESERVED_KIND:
            problems.append(f'kind "{RESERVED_KIND}" is reserved for the engine\'s own drivers')
        elif kind.name in seen:
            problems.append(f'kind "{kind.name}" is listed twice')
        seen.add(kind.name)
    if problems:
        raise ValueError("invalid adapter descriptor: " + "; ".join(problems))
    return d


class _Servicer(pb_grpc.AdapterServiceServicer):
    def __init__(self, handler: Adapter, life: asyncio.Event, stats_interval: float, max_threads: int) -> None:
        self._handler = handler
        self._max_threads = max_threads
        self._life = life
        self._stats_interval = stats_interval
        self._shutdown_task: asyncio.Task[None] | None = None

    def shutdown_once(self, request: pb.ShutdownRequest) -> asyncio.Task[None]:
        if self._shutdown_task is None:
            self._shutdown_task = asyncio.get_running_loop().create_task(maybe_await(self._handler.shutdown(request)))
        return self._shutdown_task

    async def Describe(self, request: pb.DescribeRequest, context: _Ctx) -> pb.DescribeResponse:  # noqa: N802
        return pb.DescribeResponse(adapter=check_descriptor(await maybe_await(self._handler.describe())))

    async def Validate(self, request: pb.ValidateRequest, context: _Ctx) -> pb.ValidateResponse:  # noqa: N802
        problems: list[str] = await maybe_await(self._handler.validate(request))
        return pb.ValidateResponse(problems=list(problems))

    async def Prepare(self, request: pb.PrepareRequest, context: _Ctx) -> pb.PrepareResponse:  # noqa: N802
        try:
            await maybe_await(self._handler.prepare(request))
        except grpc.aio.AbortError:
            raise
        except Exception as exc:
            await context.abort(grpc.StatusCode.FAILED_PRECONDITION, str(exc) or type(exc).__name__)
        return pb.PrepareResponse()

    async def ManageSessions(  # noqa: N802
        self,
        request_iterator: AsyncIterator[pb.ManageSessionsRequest],
        context: _Ctx,
    ) -> AsyncIterator[pb.ManageSessionsResponse]:
        async for command in request_iterator:
            which = command.WhichOneof("command")
            if which == "open":
                key = command.open.session_key
                try:
                    await maybe_await(self._handler.open_session(command.open))
                except Exception as exc:
                    error_class = exc.error_class if isinstance(exc, SessionError) else "session"
                    yield pb.ManageSessionsResponse(
                        failed=pb.SessionFailed(session_key=key, error_class=error_class, error_message=str(exc))
                    )
                else:
                    yield pb.ManageSessionsResponse(ready=pb.SessionReady(session_key=key))
            elif which == "ping":
                yield pb.ManageSessionsResponse(
                    pong=pb.SessionPong(ping_send_time_unix_nano=command.ping.send_time_unix_nano)
                )
            elif which == "close":
                # As the Go SDK: closing a session ends this stream.
                await maybe_await(self._handler.close_session(command.close.session_key))
                return

    async def Execute(  # noqa: N802
        self,
        request_iterator: AsyncIterator[pb.ExecuteRequest],
        context: _Ctx,
    ) -> AsyncIterator[pb.ExecuteResponse]:
        out: asyncio.Queue[pb.ExecuteResponse | None] = asyncio.Queue()
        loop = ExecLoop(self._handler, out.put_nowait, max_threads=self._max_threads)
        failure: list[BaseException] = []
        stopping = asyncio.Event()

        async def read() -> None:
            try:
                async for request in request_iterator:
                    if stopping.is_set():
                        return
                    loop.on_frame(request)
            except Exception as exc:
                if not stopping.is_set():
                    failure.append(exc)
            if not stopping.is_set():
                # The host closed its side (or the stream broke): cancel what
                # is running, send the last outcomes, then end the stream.
                await loop.close(cancel=True)
                out.put_nowait(None)

        async def stats() -> None:
            while True:
                await asyncio.sleep(self._stats_interval)
                out.put_nowait(loop.stats())

        async def watch_life() -> None:
            await self._life.wait()
            # The server is stopping: end the stream and cancel its
            # operations rather than wait for the host to close it.
            stopping.set()
            await loop.close(cancel=True)
            out.put_nowait(None)

        tasks = [asyncio.create_task(read()), asyncio.create_task(stats()), asyncio.create_task(watch_life())]
        try:
            while True:
                response = await out.get()
                if response is None:
                    break
                yield response
        finally:
            for task in tasks:
                task.cancel()
            await loop.close(cancel=True)
        if stopping.is_set():
            await context.abort(grpc.StatusCode.UNAVAILABLE, "adapter is shutting down")
        if failure:
            raise failure[0]

    async def Subscribe(  # noqa: N802
        self, request: pb.SubscribeRequest, context: _Ctx
    ) -> AsyncIterator[pb.SubscribeResponse]:
        try:
            events = self._handler.subscribe(request)
        except NotImplementedError:
            await context.abort(grpc.StatusCode.UNIMPLEMENTED, "subscribe is not implemented")
            return
        timeout = None
        if request.deadline_unix_nano >= UNIX_DEADLINE_FLOOR:
            left = seconds_until(request.deadline_unix_nano)
            timeout = max(0.0, left if left is not None else 0.0)
        life = asyncio.create_task(self._life.wait())
        try:
            async with _deadline(timeout):
                iterator = events.__aiter__()
                while not self._life.is_set():
                    nxt = asyncio.ensure_future(iterator.__anext__())
                    done, _ = await asyncio.wait({nxt, life}, return_when=asyncio.FIRST_COMPLETED)
                    if nxt not in done:
                        nxt.cancel()
                        break
                    try:
                        event = nxt.result()
                    except StopAsyncIteration:
                        break
                    payload = event.payload.encode() if isinstance(event.payload, str) else event.payload
                    yield pb.SubscribeResponse(
                        subscription_id=request.subscription_id,
                        payload=payload,
                        receive_time_unix_nano=event.receive_time_unix_nano or mono_nano(),
                    )
        except _DeadlinePassedError:
            # The deadline ends the stream; that is not an error.
            pass
        finally:
            life.cancel()
            aclose = getattr(events, "aclose", None)
            if aclose is not None:
                with contextlib.suppress(Exception):
                    await aclose()

    async def Shutdown(self, request: pb.ShutdownRequest, context: _Ctx) -> pb.ShutdownResponse:  # noqa: N802
        await self.shutdown_once(request)
        return pb.ShutdownResponse()


class _DeadlinePassedError(Exception):
    pass


@contextlib.asynccontextmanager
async def _deadline(timeout: float | None) -> AsyncIterator[None]:
    """Like asyncio.timeout (3.11+), raising _DeadlinePassedError, on 3.10 too."""
    if timeout is None:
        yield
        return
    task = asyncio.current_task()
    assert task is not None
    fired = False

    def fire() -> None:
        nonlocal fired
        fired = True
        task.cancel()

    handle = asyncio.get_running_loop().call_later(timeout, fire)
    try:
        yield
    except asyncio.CancelledError:
        if fired:
            raise _DeadlinePassedError from None
        raise
    finally:
        handle.cancel()


def add_to_server(
    handler: Adapter,
    server: grpc.aio.Server,
    *,
    stop: asyncio.Event | None = None,
    stats_interval: float = 1.0,
    max_threads: int = 1024,
) -> None:
    """Registers handler as a typhon.adapter.v1 AdapterService on a
    grpc.aio server of your own. Setting ``stop`` ends every open Execute
    stream with UNAVAILABLE and cancels its operations. :func:`serve` is
    this plus the server."""
    pb_grpc.add_AdapterServiceServicer_to_server(  # type: ignore[no-untyped-call]
        _Servicer(handler, stop or asyncio.Event(), stats_interval, max_threads), server
    )


async def serve(
    handler: Adapter,
    socket: str | None = None,
    *,
    stop: asyncio.Event | None = None,
    handle_signals: bool = True,
    stats_interval: float = 1.0,
    shutdown_grace: float = 5.0,
    ready: asyncio.Event | None = None,
    max_threads: int = 1024,
) -> None:
    """Serves handler as a typhon.adapter.v1 AdapterService (gRPC) on a Unix
    socket, until ``stop`` is set or the process gets SIGINT or SIGTERM.
    Stopping ends open Execute streams and cancels their operations; calls
    still running after ``shutdown_grace`` seconds are cut off. The
    handler's shutdown runs once before serve returns.

    The socket defaults to the ``-socket <path>`` argument the engine passes
    when it starts the adapter. Plain-def handlers run on up to
    ``max_threads`` threads per Execute stream; give it at least the
    concurrency the plan asks of the adapter.
    """
    path = socket or socket_from_args()
    if not path:
        raise ValueError("no socket: pass socket= or run with -socket <path> (the engine passes it)")
    # Fail fast on a descriptor the host would refuse.
    check_descriptor(await maybe_await(handler.describe()))

    life = asyncio.Event()
    servicer = _Servicer(handler, life, stats_interval, max_threads)
    server = grpc.aio.server()
    pb_grpc.add_AdapterServiceServicer_to_server(servicer, server)  # type: ignore[no-untyped-call]
    _remove_stale_socket(path)
    server.add_insecure_port(f"unix:{path}")
    await server.start()
    if ready is not None:
        ready.set()

    loop = asyncio.get_running_loop()
    stopping = stop or asyncio.Event()
    installed: list[signal.Signals] = []
    if handle_signals:
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stopping.set)
                installed.append(sig)
            except (NotImplementedError, RuntimeError):
                pass
    try:
        terminated = asyncio.create_task(server.wait_for_termination())
        stopped = asyncio.create_task(stopping.wait())
        await asyncio.wait({terminated, stopped}, return_when=asyncio.FIRST_COMPLETED)
        stopped.cancel()
        life.set()
        await server.stop(shutdown_grace)
        terminated.cancel()
    finally:
        for sig in installed:
            loop.remove_signal_handler(sig)
        _remove_stale_socket(path)
    await servicer.shutdown_once(pb.ShutdownRequest(reason="serve stopped"))


def run(handler: Adapter, socket: str | None = None, **kwargs: object) -> None:
    """Runs :func:`serve` in a new event loop: the one-line ``main`` of a
    sidecar adapter."""
    asyncio.run(serve(handler, socket, **kwargs))  # type: ignore[arg-type]


def _remove_stale_socket(path: str) -> None:
    try:
        if stat.S_ISSOCK(os.lstat(path).st_mode):
            os.unlink(path)
    except FileNotFoundError:
        pass


__all__ = ["add_to_server", "check_descriptor", "run", "serve", "socket_from_args"]
