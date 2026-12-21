"""Building a CreateRunRequest."""

from __future__ import annotations

import datetime
import os
import pathlib
import re
from collections.abc import Iterable

from typhon_sdk._proto.typhon.worker.v1 import run_admin_pb2 as pb
from typhon_sdk.client._duration import to_duration

_TEAM = re.compile(r"^[A-Za-z0-9._-]{0,64}$")
_DURATIONS = ("register_timeout", "finish_grace", "token_ttl", "queue_timeout", "prepare_timeout")

Duration = datetime.timedelta | float | str


def _is_scenario(path: str) -> bool:
    return path.endswith((".yaml", ".yml"))


def check_plan_path(path: str) -> None:
    """Checks a plan file path the way the controller does: slash-separated,
    relative, and inside the plan's root."""
    if not path or path.startswith("/") or "\\" in path or re.match(r"^[A-Za-z]:", path):
        raise ValueError(f"plan file path {path!r} must be a relative, slash-separated path")
    if any(part in ("", "..") for part in path.split("/")):
        raise ValueError(f"plan file path {path!r} must stay inside the plan's root")


class RunRequest:
    """Builds a CreateRunRequest: the plan's files and how to run them.
    Setters check their argument at once and return the builder;
    :meth:`build` checks the request as a whole, the way ``typhon controller
    submit`` does before it calls the controller.

    Example::

        request = (
            RunRequest.from_files(["plans/checkout.yaml", "plans/users.csv"])
            .workers(4)
            .min_workers(3)
            .team("payments")
            .register_timeout("2m")
            .build()
        )
    """

    def __init__(self) -> None:
        self._files: dict[str, bytes] = {}
        self._scenarios: list[str] = []
        self._workers = 1
        self._min_workers = 0
        self._execution_id = ""
        self._max_lost_share = 0.0
        self._max_arrivals = 0
        self._gates: list[str] = []
        self._team = ""
        self._allow_pause = False
        self._no_queue = False
        self._durations: dict[str, Duration] = {}

    @classmethod
    def from_files(cls, paths: Iterable[str | os.PathLike[str]]) -> RunRequest:
        """Reads files from disk as a plan, as ``typhon controller submit``
        does: each file is named by its path relative to the first file's
        directory, which every file must stay inside. Files ending in .yaml
        or .yml are the scenarios to compile, in the order given."""
        originals = list(paths)
        resolved = [pathlib.Path(p).resolve() for p in originals]
        if not resolved:
            raise ValueError("no files")
        base = resolved[0].parent
        request = cls()
        for original, path in zip(originals, resolved, strict=True):
            try:
                rel = path.relative_to(base)
            except ValueError:
                raise ValueError(f"{original} is outside {base}, the first scenario's directory") from None
            name = rel.as_posix()
            content = path.read_bytes()
            if _is_scenario(name):
                request.scenario(name, content)
            else:
                request.file(name, content)
        return request

    def scenario(self, path: str, content: str | bytes) -> RunRequest:
        """Adds a scenario: a file the controller compiles, in the order added."""
        self.file(path, content)
        self._scenarios.append(path)
        return self

    def file(self, path: str, content: str | bytes) -> RunRequest:
        """Adds a file the scenarios read, such as a data file."""
        check_plan_path(path)
        if path in self._files:
            raise ValueError(f"plan file {path!r} is added twice")
        self._files[path] = content.encode() if isinstance(content, str) else bytes(content)
        return self

    def workers(self, n: int) -> RunRequest:
        """Worker slots the plan is sharded over; at least 1. Default 1."""
        if not isinstance(n, int) or isinstance(n, bool) or not 1 <= n <= 0xFFFFFFFF:
            raise ValueError(f"workers {n!r} must be a whole number of at least 1")
        self._workers = n
        return self

    def min_workers(self, n: int) -> RunRequest:
        """Quorum start: start with at least this many workers when the
        register timeout passes. 0 waits for every worker."""
        if not isinstance(n, int) or isinstance(n, bool) or not 0 <= n <= 0xFFFFFFFF:
            raise ValueError(f"min_workers {n!r} must be a whole number of at least 0")
        self._min_workers = n
        return self

    def execution_id(self, execution_id: str) -> RunRequest:
        """Strict profile: run as this execution id."""
        self._execution_id = execution_id
        return self

    def max_lost_share(self, share: float) -> RunRequest:
        """Tolerated share of lost load, 0 <= share < 1."""
        if not 0 <= share < 1:
            raise ValueError(f"max_lost_share {share!r} must be at least 0 and below 1")
        self._max_lost_share = float(share)
        return self

    def max_arrivals(self, n: int) -> RunRequest:
        """Per-scenario arrival budget for the fleet. 0 schedules what the profile needs."""
        if n < 0:
            raise ValueError("max_arrivals must not be negative")
        self._max_arrivals = n
        return self

    def gates(self, *gates: str) -> RunRequest:
        """Validity gate overrides, as ``--gate`` takes them, such as "missed_arrival_rate=lte:0.02"."""
        self._gates.extend(gates)
        return self

    def team(self, team: str) -> RunRequest:
        """A label for the team that owns the run: at most 64 characters of [A-Za-z0-9._-]."""
        if not _TEAM.match(team):
            raise ValueError(f"team {team!r} must be at most 64 characters of [A-Za-z0-9._-]")
        self._team = team
        return self

    def allow_pause(self, allow: bool = True) -> RunRequest:
        """Let a paused run pass."""
        self._allow_pause = allow
        return self

    def no_queue(self, refuse: bool = True) -> RunRequest:
        """Refuse the run at once when it cannot be admitted now, even when the controller queues runs."""
        self._no_queue = refuse
        return self

    def register_timeout(self, d: Duration) -> RunRequest:
        """How long to wait for the workers to register. Controller default: 5m."""
        return self._duration("register_timeout", d)

    def finish_grace(self, d: Duration) -> RunRequest:
        """How long after the hard end to wait for uploads. Controller default: 2m plus 250ms per worker."""
        return self._duration("finish_grace", d)

    def token_ttl(self, d: Duration) -> RunRequest:
        """How long the returned tokens stay good."""
        return self._duration("token_ttl", d)

    def queue_timeout(self, d: Duration) -> RunRequest:
        """The longest this run may wait in the controller's queue, if shorter than the controller's own."""
        return self._duration("queue_timeout", d)

    def prepare_timeout(self, d: Duration) -> RunRequest:
        """Strict quorum: how long sealed workers may take to prepare. Controller default: 5m."""
        return self._duration("prepare_timeout", d)

    def _duration(self, key: str, d: Duration) -> RunRequest:
        to_duration(d)  # check now, not at build
        self._durations[key] = d
        return self

    def build(self) -> pb.CreateRunRequest:
        """Checks the request as a whole and returns it."""
        if not self._scenarios and not any(_is_scenario(p) for p in self._files):
            raise ValueError("no scenario (.yaml or .yml) among the files")
        if self._min_workers > self._workers:
            raise ValueError(f"min_workers {self._min_workers} is more than workers {self._workers}")
        if self._no_queue and "queue_timeout" in self._durations:
            raise ValueError("queue_timeout limits a queued run, and no_queue never queues one")
        request = pb.CreateRunRequest(
            files=[pb.PlanFile(path=p, content=c) for p, c in self._files.items()],
            scenario_paths=list(self._scenarios),
            worker_count=self._workers,
            min_worker_count=self._min_workers,
            execution_id=self._execution_id,
            max_lost_share=self._max_lost_share,
            max_arrivals=self._max_arrivals,
            allow_pause=self._allow_pause,
            gates=list(self._gates),
            team=self._team,
            no_queue=self._no_queue,
        )
        for key in _DURATIONS:
            if key in self._durations:
                getattr(request, key).CopyFrom(to_duration(self._durations[key]))
        return request
