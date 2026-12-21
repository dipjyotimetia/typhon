"""Clients for a multi-run controller (``typhon controller serve``)."""

from __future__ import annotations

import asyncio
import datetime
import time
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from dataclasses import dataclass
from typing import Literal

import grpc
import grpc.aio

from typhon_sdk._proto.typhon.worker.v1 import run_admin_pb2 as admin_pb
from typhon_sdk._proto.typhon.worker.v1 import run_admin_pb2_grpc as admin_grpc
from typhon_sdk._proto.typhon.worker.v1 import run_status_pb2 as status_pb
from typhon_sdk._proto.typhon.worker.v1 import worker_control_pb2 as control_pb
from typhon_sdk._proto.typhon.worker.v1 import worker_control_pb2_grpc as control_grpc
from typhon_sdk.client._duration import duration_nanos, to_duration
from typhon_sdk.client._request import RunRequest

Duration = datetime.timedelta | float | str
Verdict = Literal["pass", "fail", "invalid", "error"]


def verdict_of(run: admin_pb.RunSummary | status_pb.RunStatus | int) -> Verdict | None:
    """A finished run's verdict from its exit code: 0 pass, 1 an objective
    failed, 2 invalid, 3 tool or config error. Pass the RunSummary (or
    RunStatus) itself:
    a run that has not finished has no exit code, and its verdict is None
    (proto3 would read the unset code as 0, a pass)."""
    if not isinstance(run, int):
        if not run.HasField("exit_code"):
            return None
        code = run.exit_code
    else:
        code = run
    return {0: "pass", 1: "fail", 2: "invalid"}.get(code, "error")  # type: ignore[return-value]


def phase_name(phase: int) -> str:
    """The lowercase phase name the typhon CLI prints, such as "running"."""
    try:
        return status_pb.RunPhase.Name(phase).removeprefix("RUN_PHASE_").lower()
    except ValueError:
        return f"unknown({phase})"


class RunEndedError(Exception):
    """A run finished without a verdict (no exit code), such as a run
    cancelled while queued."""

    def __init__(self, run: admin_pb.RunSummary) -> None:
        detail = f": {run.error_message}" if run.error_message else ""
        super().__init__(f"run {run.run_id} ended in phase {phase_name(run.phase)} without a verdict{detail}")
        self.run = run


@dataclass(frozen=True)
class TLS:
    """TLS settings for a controller served over HTTPS. PEM bytes; None uses
    the system roots / no client certificate."""

    ca: bytes | None = None
    cert: bytes | None = None
    key: bytes | None = None
    server_name: str | None = None


def controller_target(address: str, tls: bool) -> str:
    """The gRPC target of a controller address, as the typhon CLI reads
    --controller: host:port, http://host:port or https://host:port."""
    addr = address
    for prefix in ("passthrough:///", "dns:///", "dns:"):
        addr = addr.removeprefix(prefix)
    if addr.startswith("http://"):
        if tls:
            raise ValueError(f"controller {address} is http:// but TLS is configured; use https:// (or drop tls)")
        addr = addr[len("http://") :]
    elif addr.startswith("https://"):
        addr = addr[len("https://") :]
    return addr.rstrip("/")


def _wants_tls(address: str, tls: bool | TLS | None) -> bool:
    return bool(tls) or address.startswith("https://")


def _credentials(tls: bool | TLS | None) -> grpc.ChannelCredentials:
    t = tls if isinstance(tls, TLS) else TLS()
    return grpc.ssl_channel_credentials(root_certificates=t.ca, private_key=t.key, certificate_chain=t.cert)


def _options(tls: bool | TLS | None) -> list[tuple[str, str]]:
    if isinstance(tls, TLS) and tls.server_name:
        return [("grpc.ssl_target_name_override", tls.server_name)]
    return []


def _metadata(token: str | None) -> tuple[tuple[str, str], ...]:
    return (("authorization", f"Bearer {token}"),) if token else ()


def _timeout(value: Duration | None, default: float) -> float:
    return default if value is None else duration_nanos(value) / 1e9


class AsyncTyphonClient:
    """An asyncio client for a multi-run controller (``typhon controller
    serve``): submit, list, inspect, watch and cancel runs. It speaks gRPC
    to the controller's one port (plaintext h2c or TLS).

    Example::

        async with AsyncTyphonClient("127.0.0.1:9090", token=admin_token) as typhon:
            run = await typhon.create_run(RunRequest.from_files(["plans/checkout.yaml"]).workers(2))
            # start two workers with run.join_token, then:
            done = await typhon.with_token(run.operator_token).wait_for_run(run.run_id)
            print(verdict_of(done.exit_code))
    """

    def __init__(
        self,
        controller: str = "127.0.0.1:9090",
        *,
        token: str | None = None,
        tls: bool | TLS | None = None,
        timeout: Duration = 30.0,
        channel: grpc.aio.Channel | None = None,
    ) -> None:
        self._controller = controller
        self._tls = tls
        self._token = token
        self._timeout = duration_nanos(timeout) / 1e9
        self._owns_channel = channel is None
        if channel is None:
            target = controller_target(controller, bool(tls))
            if _wants_tls(controller, tls):
                channel = grpc.aio.secure_channel(target, _credentials(tls), options=_options(tls))
            else:
                channel = grpc.aio.insecure_channel(target)
        self._channel = channel
        #: The generated RunAdminService stub, for calls this class does not wrap.
        self.admin = admin_grpc.RunAdminServiceStub(channel)  # type: ignore[no-untyped-call]
        #: The generated WorkerControlService stub (WatchRun).
        self.control = control_grpc.WorkerControlServiceStub(channel)  # type: ignore[no-untyped-call]

    def with_token(self, token: str) -> AsyncTyphonClient:
        """The same controller with another bearer token, such as a run's
        operator token. It shares this client's channel."""
        client = AsyncTyphonClient(
            self._controller, token=token, tls=self._tls, timeout=self._timeout, channel=self._channel
        )
        return client

    async def close(self) -> None:
        """Closes the channel this client opened."""
        if self._owns_channel:
            await self._channel.close(None)

    async def __aenter__(self) -> AsyncTyphonClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def create_run(
        self, request: RunRequest | admin_pb.CreateRunRequest, *, timeout: Duration | None = None
    ) -> admin_pb.CreateRunResponse:
        """Submits a run. A controller that queues runs may answer phase
        QUEUED. Raises grpc.aio.AioRpcError: RESOURCE_EXHAUSTED when there is
        no capacity, ALREADY_EXISTS for a run id in progress,
        INVALID_ARGUMENT for a bad plan."""
        message = request.build() if isinstance(request, RunRequest) else request
        response: admin_pb.CreateRunResponse = await self.admin.CreateRun(
            message, metadata=_metadata(self._token), timeout=_timeout(timeout, self._timeout)
        )
        return response

    async def get_run(self, run_id: str, *, timeout: Duration | None = None) -> admin_pb.RunSummary:
        """One run's summary. NOT_FOUND for an unknown run."""
        response: admin_pb.GetRunResponse = await self.admin.GetRun(
            admin_pb.GetRunRequest(run_id=run_id),
            metadata=_metadata(self._token),
            timeout=_timeout(timeout, self._timeout),
        )
        return response.run

    async def cancel_run(self, run_id: str, *, timeout: Duration | None = None) -> admin_pb.RunSummary:
        """Cancels a run; returns its summary once the cancel was requested."""
        response: admin_pb.CancelRunResponse = await self.admin.CancelRun(
            admin_pb.CancelRunRequest(run_id=run_id),
            metadata=_metadata(self._token),
            timeout=_timeout(timeout, self._timeout),
        )
        return response.run

    async def list_runs(self, *, page_size: int = 0) -> AsyncIterator[admin_pb.RunSummary]:
        """Every run the controller holds, newest first, following the pages."""
        token = ""
        while True:
            page: admin_pb.ListRunsResponse = await self.admin.ListRuns(
                admin_pb.ListRunsRequest(page_size=page_size, page_token=token),
                metadata=_metadata(self._token),
                timeout=self._timeout,
            )
            for run in page.runs:
                yield run
            token = page.next_page_token
            if not token:
                return

    async def watch_run(
        self, run_id: str = "", *, interval: Duration | None = None
    ) -> AsyncIterator[status_pb.RunStatus]:
        """Streams a run's status as it changes, at most once per interval
        (default 1s; the controller raises anything under 50ms). An empty
        run_id watches the run the token names."""
        request = control_pb.WatchRunRequest(run_id=run_id)
        if interval is not None:
            request.interval.CopyFrom(to_duration(interval))
        call = self.control.WatchRun(request, metadata=_metadata(self._token))
        try:
            async for response in call:
                yield response.status
        finally:
            call.cancel()

    async def wait_for_run(
        self,
        run_id: str,
        *,
        poll_interval: Duration = 1.0,
        on_update: Callable[[admin_pb.RunSummary], None] | None = None,
    ) -> admin_pb.RunSummary:
        """Polls a run until it has finished (its finish time is set) and
        returns its summary. Raises :class:`RunEndedError` when it finished
        without a verdict."""
        pause = duration_nanos(poll_interval) / 1e9
        while True:
            run = await self.get_run(run_id)
            if on_update is not None:
                on_update(run)
            if run.HasField("finish_time"):
                if not run.HasField("exit_code"):
                    raise RunEndedError(run)
                return run
            await asyncio.sleep(pause)


class TyphonClient:
    """The blocking twin of :class:`AsyncTyphonClient`, for scripts and CI
    steps.

    Example::

        with TyphonClient("127.0.0.1:9090", token=admin_token) as typhon:
            for run in typhon.list_runs():
                print(run.run_id, phase_name(run.phase))
    """

    def __init__(
        self,
        controller: str = "127.0.0.1:9090",
        *,
        token: str | None = None,
        tls: bool | TLS | None = None,
        timeout: Duration = 30.0,
        channel: grpc.Channel | None = None,
    ) -> None:
        self._controller = controller
        self._tls = tls
        self._token = token
        self._timeout = duration_nanos(timeout) / 1e9
        self._owns_channel = channel is None
        if channel is None:
            target = controller_target(controller, bool(tls))
            if _wants_tls(controller, tls):
                channel = grpc.secure_channel(target, _credentials(tls), options=_options(tls))
            else:
                channel = grpc.insecure_channel(target)
        self._channel = channel
        #: The generated RunAdminService stub, for calls this class does not wrap.
        self.admin = admin_grpc.RunAdminServiceStub(channel)  # type: ignore[no-untyped-call]
        #: The generated WorkerControlService stub (WatchRun).
        self.control = control_grpc.WorkerControlServiceStub(channel)  # type: ignore[no-untyped-call]

    def with_token(self, token: str) -> TyphonClient:
        """The same controller with another bearer token. It shares this client's channel."""
        return TyphonClient(self._controller, token=token, tls=self._tls, timeout=self._timeout, channel=self._channel)

    def close(self) -> None:
        """Closes the channel this client opened."""
        if self._owns_channel:
            self._channel.close()

    def __enter__(self) -> TyphonClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def create_run(
        self, request: RunRequest | admin_pb.CreateRunRequest, *, timeout: Duration | None = None
    ) -> admin_pb.CreateRunResponse:
        """Submits a run; see :meth:`AsyncTyphonClient.create_run`."""
        message = request.build() if isinstance(request, RunRequest) else request
        response: admin_pb.CreateRunResponse = self.admin.CreateRun(
            message, metadata=_metadata(self._token), timeout=_timeout(timeout, self._timeout)
        )
        return response

    def get_run(self, run_id: str, *, timeout: Duration | None = None) -> admin_pb.RunSummary:
        """One run's summary. NOT_FOUND for an unknown run."""
        response: admin_pb.GetRunResponse = self.admin.GetRun(
            admin_pb.GetRunRequest(run_id=run_id),
            metadata=_metadata(self._token),
            timeout=_timeout(timeout, self._timeout),
        )
        return response.run

    def cancel_run(self, run_id: str, *, timeout: Duration | None = None) -> admin_pb.RunSummary:
        """Cancels a run; returns its summary once the cancel was requested."""
        response: admin_pb.CancelRunResponse = self.admin.CancelRun(
            admin_pb.CancelRunRequest(run_id=run_id),
            metadata=_metadata(self._token),
            timeout=_timeout(timeout, self._timeout),
        )
        return response.run

    def list_runs(self, *, page_size: int = 0) -> Iterator[admin_pb.RunSummary]:
        """Every run the controller holds, newest first, following the pages."""
        token = ""
        while True:
            page: admin_pb.ListRunsResponse = self.admin.ListRuns(
                admin_pb.ListRunsRequest(page_size=page_size, page_token=token),
                metadata=_metadata(self._token),
                timeout=self._timeout,
            )
            yield from page.runs
            token = page.next_page_token
            if not token:
                return

    def watch_run(self, run_id: str = "", *, interval: Duration | None = None) -> Iterator[status_pb.RunStatus]:
        """Streams a run's status as it changes; see :meth:`AsyncTyphonClient.watch_run`."""
        request = control_pb.WatchRunRequest(run_id=run_id)
        if interval is not None:
            request.interval.CopyFrom(to_duration(interval))
        call = self.control.WatchRun(request, metadata=_metadata(self._token))
        try:
            for response in call:
                yield response.status
        finally:
            call.cancel()

    def wait_for_run(
        self,
        run_id: str,
        *,
        poll_interval: Duration = 1.0,
        on_update: Callable[[admin_pb.RunSummary], None] | None = None,
    ) -> admin_pb.RunSummary:
        """Polls a run until it has finished; see :meth:`AsyncTyphonClient.wait_for_run`."""
        pause = duration_nanos(poll_interval) / 1e9
        while True:
            run = self.get_run(run_id)
            if on_update is not None:
                on_update(run)
            if run.HasField("finish_time"):
                if not run.HasField("exit_code"):
                    raise RunEndedError(run)
                return run
            time.sleep(pause)


__all__: Sequence[str] = [
    "TLS",
    "AsyncTyphonClient",
    "RunEndedError",
    "TyphonClient",
    "Verdict",
    "controller_target",
    "phase_name",
    "verdict_of",
]
