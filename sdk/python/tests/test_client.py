from __future__ import annotations

import asyncio
import datetime
import pathlib
from collections.abc import AsyncIterator, Iterator
from typing import Any

import grpc
import grpc.aio
import pytest

from typhon_sdk import CONTRACT_VERSION, __version__
from typhon_sdk.client import (
    AsyncTyphonClient,
    RunEndedError,
    RunPhase,
    RunRequest,
    TyphonClient,
    controller_target,
    duration_nanos,
    phase_name,
    to_duration,
    verdict_of,
)
from typhon_sdk.proto import run_admin_pb2 as admin
from typhon_sdk.proto import run_admin_pb2_grpc as admin_grpc
from typhon_sdk.proto import worker_control_pb2 as control
from typhon_sdk.proto import worker_control_pb2_grpc as control_grpc


def test_durations() -> None:
    assert duration_nanos("250ms") == 250_000_000
    assert duration_nanos("1h30m") == 5_400 * 10**9
    assert duration_nanos("1.5s") == 1_500_000_000
    assert duration_nanos("0") == 0
    assert duration_nanos(1.5) == 1_500_000_000
    assert duration_nanos(datetime.timedelta(minutes=2)) == 120 * 10**9
    assert to_duration("90s").seconds == 90
    for bad in ("5", "-1s", "", -1, float("nan")):
        with pytest.raises(ValueError):
            duration_nanos(bad)


def test_controller_target() -> None:
    assert controller_target("127.0.0.1:9090", False) == "127.0.0.1:9090"
    assert controller_target("http://ctl:9090/", False) == "ctl:9090"
    assert controller_target("https://ctl:9090", True) == "ctl:9090"
    assert controller_target("dns:///ctl:9090", False) == "ctl:9090"
    with pytest.raises(ValueError, match="https"):
        controller_target("http://ctl:9090", True)


def test_run_request_builds_every_setting() -> None:
    r = (
        RunRequest()
        .scenario("checkout.yaml", "name: checkout")
        .file("data/users.csv", b"id\n1\n")
        .workers(4)
        .min_workers(3)
        .execution_id("exec-1")
        .max_lost_share(0.01)
        .max_arrivals(1000)
        .gates("missed_arrival_rate=lte:0.02")
        .team("payments")
        .allow_pause()
        .register_timeout("2m")
        .finish_grace(30)
        .token_ttl(datetime.timedelta(hours=1))
        .prepare_timeout("1m")
        .build()
    )
    assert [f.path for f in r.files] == ["checkout.yaml", "data/users.csv"]
    assert list(r.scenario_paths) == ["checkout.yaml"]
    assert (r.worker_count, r.min_worker_count, r.execution_id, r.max_arrivals, r.team) == (
        4,
        3,
        "exec-1",
        1000,
        "payments",
    )
    assert r.allow_pause and not r.no_queue
    assert r.register_timeout.seconds == 120
    assert r.finish_grace.seconds == 30
    assert r.token_ttl.seconds == 3600
    assert not r.HasField("queue_timeout")


def test_run_request_refuses_what_the_controller_refuses() -> None:
    with pytest.raises(ValueError):
        RunRequest().workers(0)
    with pytest.raises(ValueError):
        RunRequest().max_lost_share(1)
    with pytest.raises(ValueError):
        RunRequest().team("bad team")
    with pytest.raises(ValueError, match="inside"):
        RunRequest().file("../x.yaml", "")
    with pytest.raises(ValueError, match="relative"):
        RunRequest().file("/abs.yaml", "")
    with pytest.raises(ValueError, match="no scenario"):
        RunRequest().file("a.csv", "").build()
    with pytest.raises(ValueError, match="min_workers"):
        RunRequest().scenario("a.yaml", "").workers(2).min_workers(3).build()
    with pytest.raises(ValueError, match="no_queue"):
        RunRequest().scenario("a.yaml", "").no_queue().queue_timeout("1m").build()
    with pytest.raises(ValueError, match="twice"):
        RunRequest().scenario("a.yaml", "").file("a.yaml", "")


def test_run_request_from_files(tmp_path: pathlib.Path) -> None:
    (tmp_path / "plans" / "data").mkdir(parents=True)
    (tmp_path / "plans" / "a.yaml").write_text("name: a\n")
    (tmp_path / "plans" / "data" / "u.csv").write_text("id\n")
    (tmp_path / "outside.csv").write_text("x\n")
    r = RunRequest.from_files([tmp_path / "plans" / "a.yaml", tmp_path / "plans" / "data" / "u.csv"]).build()
    assert [f.path for f in r.files] == ["a.yaml", "data/u.csv"]
    assert list(r.scenario_paths) == ["a.yaml"]
    with pytest.raises(ValueError, match="outside"):
        RunRequest.from_files([tmp_path / "plans" / "a.yaml", tmp_path / "outside.csv"])


def test_names() -> None:
    assert phase_name(RunPhase.RUN_PHASE_FINALIZING) == "finalizing"
    assert [verdict_of(c) for c in (0, 1, 2, 3)] == ["pass", "fail", "invalid", "error"]
    assert verdict_of(admin.RunSummary(run_id="r")) is None
    assert verdict_of(admin.RunSummary(run_id="r", exit_code=0)) == "pass"


Ctx = grpc.aio.ServicerContext[Any, Any]


def summary(run_id: str, phase: int = RunPhase.RUN_PHASE_RUNNING, **kw: object) -> admin.RunSummary:
    return admin.RunSummary(run_id=run_id, phase=phase, **kw)  # type: ignore[arg-type]


class FakeAdmin(admin_grpc.RunAdminServiceServicer):
    def __init__(self) -> None:
        self.auth: list[str] = []
        self.polls = 0

    def _auth(self, context: Ctx) -> None:
        md = dict(context.invocation_metadata() or ())
        self.auth.append(str(md.get("authorization", "")))

    async def CreateRun(self, request: admin.CreateRunRequest, context: Ctx) -> admin.CreateRunResponse:
        self._auth(context)
        assert request.worker_count == 2
        return admin.CreateRunResponse(
            run_id="r1", operator_token="op-tok", run=summary("r1", RunPhase.RUN_PHASE_QUEUED)
        )

    async def ListRuns(self, request: admin.ListRunsRequest, context: Ctx) -> admin.ListRunsResponse:
        if not request.page_token:
            return admin.ListRunsResponse(runs=[summary("a"), summary("b")], next_page_token="p2")
        return admin.ListRunsResponse(runs=[summary("c")])

    async def GetRun(self, request: admin.GetRunRequest, context: Ctx) -> admin.GetRunResponse:
        self._auth(context)
        if request.run_id == "q":
            s = summary("q", RunPhase.RUN_PHASE_ABORTED, error_message="cancelled while queued")
            s.finish_time.GetCurrentTime()
            return admin.GetRunResponse(run=s)
        self.polls += 1
        if self.polls < 3:
            return admin.GetRunResponse(run=summary(request.run_id))
        s = summary(request.run_id, RunPhase.RUN_PHASE_COMPLETED, exit_code=1)
        s.finish_time.GetCurrentTime()
        return admin.GetRunResponse(run=s)

    async def CancelRun(self, request: admin.CancelRunRequest, context: Ctx) -> admin.CancelRunResponse:
        if request.run_id != "r1":
            await context.abort(grpc.StatusCode.NOT_FOUND, "no run")
        return admin.CancelRunResponse(run=summary("r1", RunPhase.RUN_PHASE_ABORTED))


class FakeControl(control_grpc.WorkerControlServiceServicer):
    async def WatchRun(self, request: control.WatchRunRequest, context: Ctx) -> AsyncIterator[control.WatchRunResponse]:
        assert request.interval.nanos == 200_000_000
        from typhon_sdk.proto import run_status_pb2 as status

        yield control.WatchRunResponse(status=status.RunStatus(run_id="r", phase=RunPhase.RUN_PHASE_RUNNING))
        yield control.WatchRunResponse(status=status.RunStatus(run_id="r", phase=RunPhase.RUN_PHASE_COMPLETED))


@pytest.fixture
async def controller(tmp_path: pathlib.Path) -> AsyncIterator[tuple[str, FakeAdmin]]:
    server = grpc.aio.server()
    fake = FakeAdmin()
    admin_grpc.add_RunAdminServiceServicer_to_server(fake, server)  # type: ignore[no-untyped-call]
    control_grpc.add_WorkerControlServiceServicer_to_server(FakeControl(), server)  # type: ignore[no-untyped-call]
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    yield f"http://127.0.0.1:{port}", fake
    await server.stop(None)


async def test_async_client(controller: tuple[str, FakeAdmin]) -> None:
    address, fake = controller
    async with AsyncTyphonClient(address, token="admin") as typhon:
        created = await typhon.create_run(RunRequest().scenario("a.yaml", "x").workers(2))
        assert created.run.phase == RunPhase.RUN_PHASE_QUEUED
        assert fake.auth[0] == "Bearer admin"
        assert [r.run_id async for r in typhon.list_runs()] == ["a", "b", "c"]
        updates: list[int] = []
        done = await typhon.with_token("op-tok").wait_for_run(
            "r1", poll_interval=0.001, on_update=lambda s: updates.append(s.phase)
        )
        assert verdict_of(done) == "fail"
        assert updates == [RunPhase.RUN_PHASE_RUNNING, RunPhase.RUN_PHASE_RUNNING, RunPhase.RUN_PHASE_COMPLETED]
        assert fake.auth[1:] == ["Bearer op-tok"] * 3
        assert (await typhon.cancel_run("r1")).phase == RunPhase.RUN_PHASE_ABORTED
        with pytest.raises(grpc.aio.AioRpcError) as info:
            await typhon.cancel_run("nope")
        assert info.value.code() == grpc.StatusCode.NOT_FOUND
        with pytest.raises(RunEndedError, match="cancelled while queued"):
            await typhon.wait_for_run("q")
        phases = [s.phase async for s in typhon.watch_run("r", interval="200ms")]
        assert phases == [RunPhase.RUN_PHASE_RUNNING, RunPhase.RUN_PHASE_COMPLETED]


async def test_sync_client(controller: tuple[str, FakeAdmin]) -> None:
    address, fake = controller

    def work() -> None:
        with TyphonClient(address, token="admin") as typhon:
            assert typhon.create_run(RunRequest().scenario("a.yaml", "x").workers(2)).run_id == "r1"
            assert [r.run_id for r in typhon.list_runs()] == ["a", "b", "c"]
            done = typhon.wait_for_run("r1", poll_interval=0.001)
            assert done.exit_code == 1
            stream: Iterator[object] = typhon.watch_run("r", interval="200ms")
            assert len(list(stream)) == 2

    await asyncio.to_thread(work)
    assert fake.auth[0] == "Bearer admin"


def test_versions() -> None:
    root = pathlib.Path(__file__).resolve().parents[3]
    assert (root / "contracts" / "VERSION").read_text().strip() == CONTRACT_VERSION
    assert __version__.count(".") == 2
