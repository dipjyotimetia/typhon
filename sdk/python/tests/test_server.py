from __future__ import annotations

import asyncio
import base64
import json
import pathlib
import time
from collections.abc import AsyncIterator

import grpc
import grpc.aio
import pytest

from typhon_sdk import CONTRACT_VERSION
from typhon_sdk.adapter import (
    AdapterBuilder,
    Operation,
    OperationContext,
    Outcome,
    SessionError,
    SubscribeEvent,
    encode_json,
    serve,
    socket_from_args,
)
from typhon_sdk.adapter._server import check_descriptor
from typhon_sdk.proto import adapter_pb2 as pb
from typhon_sdk.proto import adapter_pb2_grpc as pb_grpc


def echo() -> AdapterBuilder:
    b = AdapterBuilder("echo-py")

    @b.kind("echo")
    async def say(op: Operation, ctx: OperationContext) -> Outcome:
        if op.payload == b"slow":
            await asyncio.sleep(5)
        return Outcome(captures_json=encode_json({"echo": base64.b64encode(op.payload).decode()}))

    @b.prepare
    def prepare(request: pb.PrepareRequest) -> None:
        if request.config.get("fail") == "1":
            raise RuntimeError("not ready: fail=1")

    return b


class Served:
    def __init__(self, stub: pb_grpc.AdapterServiceStub, stop: asyncio.Event, task: asyncio.Task[None]) -> None:
        self.stub = stub
        self.stop = stop
        self.task = task


async def start(tmp_path: pathlib.Path, builder: AdapterBuilder | None = None) -> tuple[Served, grpc.aio.Channel]:
    socket = str(tmp_path / "a.sock")
    stop = asyncio.Event()
    ready = asyncio.Event()
    handler = (builder or echo()).build()
    task = asyncio.create_task(
        serve(handler, socket, stop=stop, handle_signals=False, stats_interval=0.05, shutdown_grace=1, ready=ready)
    )
    await asyncio.wait_for(ready.wait(), 5)
    channel = grpc.aio.insecure_channel(f"unix:{socket}")
    return Served(pb_grpc.AdapterServiceStub(channel), stop, task), channel  # type: ignore[no-untyped-call]


async def test_describe_validate_prepare(tmp_path: pathlib.Path) -> None:
    s, ch = await start(tmp_path)
    try:
        d = await s.stub.Describe(pb.DescribeRequest())
        assert d.adapter.name == "echo-py"
        assert d.adapter.contract_version == CONTRACT_VERSION
        v = await s.stub.Validate(
            pb.ValidateRequest(kinds=[pb.OperationKind(name=n) for n in ("step", "echo", "nope")])
        )
        assert list(v.problems) == ['kind "step" is reserved for the engine\'s own drivers', 'unknown kind "nope"']
        await s.stub.Prepare(pb.PrepareRequest(config={"ready": "1"}))
        with pytest.raises(grpc.aio.AioRpcError) as info:
            await s.stub.Prepare(pb.PrepareRequest(config={"fail": "1"}))
        assert info.value.code() == grpc.StatusCode.FAILED_PRECONDITION
        assert info.value.details() == "not ready: fail=1"
    finally:
        s.stop.set()
        await s.task
        await ch.close(None)


async def test_execute_credits_cancel_stats(tmp_path: pathlib.Path) -> None:
    s, ch = await start(tmp_path)
    release = asyncio.Event()

    async def frames() -> AsyncIterator[pb.ExecuteRequest]:
        yield pb.ExecuteRequest(credit=pb.Credit(op_count=2))
        yield pb.ExecuteRequest(operation=pb.Operation(op_id=1, kind="echo", payload=b"hi"))
        yield pb.ExecuteRequest(operation=pb.Operation(op_id=2, kind="echo", payload=b"slow"))
        yield pb.ExecuteRequest(operation=pb.Operation(op_id=3, kind="nope"))
        yield pb.ExecuteRequest(cancel=pb.Cancel(op_id=2))
        yield pb.ExecuteRequest(credit=pb.Credit(op_count=1))
        await release.wait()

    seen: dict[int, int] = {}
    stats = 0
    try:
        async for r in s.stub.Execute(frames()):
            if r.WhichOneof("frame") == "outcome":
                seen[r.outcome.op_id] = r.outcome.status
                if r.outcome.op_id == 1:
                    assert json.loads(r.outcome.captures_json) == {"echo": "aGk="}
            else:
                stats += 1
            if len(seen) == 3 and stats:
                release.set()
        assert seen == {1: pb.OUTCOME_STATUS_OK, 2: pb.OUTCOME_STATUS_CANCELLED, 3: pb.OUTCOME_STATUS_REJECTED}
    finally:
        s.stop.set()
        await s.task
        await ch.close(None)


async def test_sessions(tmp_path: pathlib.Path) -> None:
    b = echo()

    @b.open_session
    def open_session(open: pb.SessionOpen) -> None:
        if open.session_key == "bad":
            raise SessionError("no login", error_class="auth")

    s, ch = await start(tmp_path, b)

    async def cmds() -> AsyncIterator[pb.ManageSessionsRequest]:
        yield pb.ManageSessionsRequest(open=pb.SessionOpen(session_key="s1"))
        yield pb.ManageSessionsRequest(open=pb.SessionOpen(session_key="bad"))
        yield pb.ManageSessionsRequest(ping=pb.SessionPing(send_time_unix_nano=42))
        yield pb.ManageSessionsRequest(close=pb.SessionClose(session_key="s1"))

    try:
        events = [e async for e in s.stub.ManageSessions(cmds())]
        assert [e.WhichOneof("event") for e in events] == ["ready", "failed", "pong"]
        assert events[1].failed.error_class == "auth"
        assert events[2].pong.ping_send_time_unix_nano == 42
    finally:
        s.stop.set()
        await s.task
        await ch.close(None)


async def test_subscribe(tmp_path: pathlib.Path) -> None:
    b = AdapterBuilder("sub")
    b.kind("consume", shape="subscribe")

    @b.subscribe
    async def events(request: pb.SubscribeRequest) -> AsyncIterator[SubscribeEvent]:
        for i in range(3):
            yield SubscribeEvent(payload=f"e{i}")
        await asyncio.sleep(10)

    s, ch = await start(tmp_path, b)
    try:
        got = [
            e.payload
            async for e in s.stub.Subscribe(
                pb.SubscribeRequest(subscription_id=9, deadline_unix_nano=time.time_ns() + 300_000_000)
            )
        ]
        assert got == [b"e0", b"e1", b"e2"]
    finally:
        s.stop.set()
        await s.task
        await ch.close(None)


async def test_subscribe_unimplemented_without_a_function(tmp_path: pathlib.Path) -> None:
    s, ch = await start(tmp_path)
    try:
        with pytest.raises(grpc.aio.AioRpcError) as info:
            async for _ in s.stub.Subscribe(pb.SubscribeRequest(subscription_id=1)):
                pass
        assert info.value.code() == grpc.StatusCode.UNIMPLEMENTED
    finally:
        s.stop.set()
        await s.task
        await ch.close(None)


async def test_shutdown_runs_once(tmp_path: pathlib.Path) -> None:
    calls = 0
    b = echo()

    @b.shutdown
    def shutdown(request: pb.ShutdownRequest) -> None:
        nonlocal calls
        calls += 1

    s, ch = await start(tmp_path, b)
    await s.stub.Shutdown(pb.ShutdownRequest(reason="done"))
    s.stop.set()
    await s.task
    await ch.close(None)
    assert calls == 1


async def test_stopping_ends_execute_unavailable(tmp_path: pathlib.Path) -> None:
    s, ch = await start(tmp_path)
    never = asyncio.Event()

    async def frames() -> AsyncIterator[pb.ExecuteRequest]:
        yield pb.ExecuteRequest(credit=pb.Credit(op_count=1))
        yield pb.ExecuteRequest(operation=pb.Operation(op_id=1, kind="echo", payload=b"slow"))
        await never.wait()

    statuses = []
    with pytest.raises(grpc.aio.AioRpcError) as info:
        async for r in s.stub.Execute(frames()):
            if r.WhichOneof("frame") == "outcome":
                statuses.append(r.outcome.status)
            else:
                s.stop.set()
    await s.task
    await ch.close(None)
    assert statuses == [pb.OUTCOME_STATUS_CANCELLED]
    assert info.value.code() == grpc.StatusCode.UNAVAILABLE


def test_socket_from_args() -> None:
    assert socket_from_args(["-socket", "/a"]) == "/a"
    assert socket_from_args(["--socket", "/b"]) == "/b"
    assert socket_from_args(["x", "-socket=/c"]) == "/c"
    assert socket_from_args(["--socket=/d"]) == "/d"
    assert socket_from_args(["--other"]) is None
    assert socket_from_args(["-socket"]) is None


def test_check_descriptor() -> None:
    def d(*kinds: str, version: str = "") -> pb.AdapterDescriptor:
        return pb.AdapterDescriptor(name="x", contract_version=version, kinds=[pb.OperationKind(name=k) for k in kinds])

    with pytest.raises(ValueError, match="reserved"):
        check_descriptor(d("step"))
    with pytest.raises(ValueError, match="no kinds"):
        check_descriptor(d())
    with pytest.raises(ValueError, match=r"1\.x"):
        check_descriptor(d("a", version="2.0.0"))
    with pytest.raises(ValueError, match="twice"):
        check_descriptor(d("a", "a"))
    assert check_descriptor(d("a")).contract_version == CONTRACT_VERSION


def test_builder_refuses_bad_kinds() -> None:
    with pytest.raises(ValueError, match="not allowed"):
        AdapterBuilder("a").kind("step", lambda op, ctx: None)
    with pytest.raises(ValueError, match="already"):
        AdapterBuilder("a").kind("x", lambda op, ctx: None).kind("x", lambda op, ctx: None)
    with pytest.raises(ValueError, match="no kinds"):
        AdapterBuilder("a").build()
    b = AdapterBuilder("a")
    b.kind("x")
    with pytest.raises(ValueError, match="no function"):
        b.build()
