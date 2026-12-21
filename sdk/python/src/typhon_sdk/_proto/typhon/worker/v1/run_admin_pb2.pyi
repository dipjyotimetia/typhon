import datetime

from typhon_sdk._proto.buf.validate import validate_pb2 as _validate_pb2
from google.protobuf import duration_pb2 as _duration_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from typhon_sdk._proto.typhon.worker.v1 import run_status_pb2 as _run_status_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class CreateRunRequest(_message.Message):
    __slots__ = ("files", "scenario_paths", "worker_count", "min_worker_count", "execution_id", "max_lost_share", "max_arrivals", "register_timeout", "finish_grace", "allow_pause", "gates", "team", "token_ttl", "no_queue", "queue_timeout", "prepare_timeout")
    FILES_FIELD_NUMBER: _ClassVar[int]
    SCENARIO_PATHS_FIELD_NUMBER: _ClassVar[int]
    WORKER_COUNT_FIELD_NUMBER: _ClassVar[int]
    MIN_WORKER_COUNT_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_ID_FIELD_NUMBER: _ClassVar[int]
    MAX_LOST_SHARE_FIELD_NUMBER: _ClassVar[int]
    MAX_ARRIVALS_FIELD_NUMBER: _ClassVar[int]
    REGISTER_TIMEOUT_FIELD_NUMBER: _ClassVar[int]
    FINISH_GRACE_FIELD_NUMBER: _ClassVar[int]
    ALLOW_PAUSE_FIELD_NUMBER: _ClassVar[int]
    GATES_FIELD_NUMBER: _ClassVar[int]
    TEAM_FIELD_NUMBER: _ClassVar[int]
    TOKEN_TTL_FIELD_NUMBER: _ClassVar[int]
    NO_QUEUE_FIELD_NUMBER: _ClassVar[int]
    QUEUE_TIMEOUT_FIELD_NUMBER: _ClassVar[int]
    PREPARE_TIMEOUT_FIELD_NUMBER: _ClassVar[int]
    files: _containers.RepeatedCompositeFieldContainer[PlanFile]
    scenario_paths: _containers.RepeatedScalarFieldContainer[str]
    worker_count: int
    min_worker_count: int
    execution_id: str
    max_lost_share: float
    max_arrivals: int
    register_timeout: _duration_pb2.Duration
    finish_grace: _duration_pb2.Duration
    allow_pause: bool
    gates: _containers.RepeatedScalarFieldContainer[str]
    team: str
    token_ttl: _duration_pb2.Duration
    no_queue: bool
    queue_timeout: _duration_pb2.Duration
    prepare_timeout: _duration_pb2.Duration
    def __init__(self, files: _Optional[_Iterable[_Union[PlanFile, _Mapping]]] = ..., scenario_paths: _Optional[_Iterable[str]] = ..., worker_count: _Optional[int] = ..., min_worker_count: _Optional[int] = ..., execution_id: _Optional[str] = ..., max_lost_share: _Optional[float] = ..., max_arrivals: _Optional[int] = ..., register_timeout: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., finish_grace: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., allow_pause: _Optional[bool] = ..., gates: _Optional[_Iterable[str]] = ..., team: _Optional[str] = ..., token_ttl: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., no_queue: _Optional[bool] = ..., queue_timeout: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., prepare_timeout: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class CreateRunResponse(_message.Message):
    __slots__ = ("run_id", "evidence_id", "join_token", "viewer_token", "operator_token", "tokens_expire_time", "run")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    EVIDENCE_ID_FIELD_NUMBER: _ClassVar[int]
    JOIN_TOKEN_FIELD_NUMBER: _ClassVar[int]
    VIEWER_TOKEN_FIELD_NUMBER: _ClassVar[int]
    OPERATOR_TOKEN_FIELD_NUMBER: _ClassVar[int]
    TOKENS_EXPIRE_TIME_FIELD_NUMBER: _ClassVar[int]
    RUN_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    evidence_id: str
    join_token: str
    viewer_token: str
    operator_token: str
    tokens_expire_time: _timestamp_pb2.Timestamp
    run: RunSummary
    def __init__(self, run_id: _Optional[str] = ..., evidence_id: _Optional[str] = ..., join_token: _Optional[str] = ..., viewer_token: _Optional[str] = ..., operator_token: _Optional[str] = ..., tokens_expire_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., run: _Optional[_Union[RunSummary, _Mapping]] = ...) -> None: ...

class ListRunsRequest(_message.Message):
    __slots__ = ("page_size", "page_token")
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    page_size: int
    page_token: str
    def __init__(self, page_size: _Optional[int] = ..., page_token: _Optional[str] = ...) -> None: ...

class ListRunsResponse(_message.Message):
    __slots__ = ("runs", "next_page_token")
    RUNS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    runs: _containers.RepeatedCompositeFieldContainer[RunSummary]
    next_page_token: str
    def __init__(self, runs: _Optional[_Iterable[_Union[RunSummary, _Mapping]]] = ..., next_page_token: _Optional[str] = ...) -> None: ...

class GetRunRequest(_message.Message):
    __slots__ = ("run_id",)
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    def __init__(self, run_id: _Optional[str] = ...) -> None: ...

class GetRunResponse(_message.Message):
    __slots__ = ("run",)
    RUN_FIELD_NUMBER: _ClassVar[int]
    run: RunSummary
    def __init__(self, run: _Optional[_Union[RunSummary, _Mapping]] = ...) -> None: ...

class CancelRunRequest(_message.Message):
    __slots__ = ("run_id",)
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    def __init__(self, run_id: _Optional[str] = ...) -> None: ...

class CancelRunResponse(_message.Message):
    __slots__ = ("run",)
    RUN_FIELD_NUMBER: _ClassVar[int]
    run: RunSummary
    def __init__(self, run: _Optional[_Union[RunSummary, _Mapping]] = ...) -> None: ...

class PlanFile(_message.Message):
    __slots__ = ("path", "content")
    PATH_FIELD_NUMBER: _ClassVar[int]
    CONTENT_FIELD_NUMBER: _ClassVar[int]
    path: str
    content: bytes
    def __init__(self, path: _Optional[str] = ..., content: _Optional[bytes] = ...) -> None: ...

class RunSummary(_message.Message):
    __slots__ = ("run_id", "evidence_id", "team", "phase", "worker_count", "registered_count", "uploaded_count", "create_time", "finish_time", "exit_code", "error_message", "execution_id", "memory_reserved_bytes", "evidence_reserved_bytes", "admit_time", "queue_position", "queue_reason", "queue_expire_time")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    EVIDENCE_ID_FIELD_NUMBER: _ClassVar[int]
    TEAM_FIELD_NUMBER: _ClassVar[int]
    PHASE_FIELD_NUMBER: _ClassVar[int]
    WORKER_COUNT_FIELD_NUMBER: _ClassVar[int]
    REGISTERED_COUNT_FIELD_NUMBER: _ClassVar[int]
    UPLOADED_COUNT_FIELD_NUMBER: _ClassVar[int]
    CREATE_TIME_FIELD_NUMBER: _ClassVar[int]
    FINISH_TIME_FIELD_NUMBER: _ClassVar[int]
    EXIT_CODE_FIELD_NUMBER: _ClassVar[int]
    ERROR_MESSAGE_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_ID_FIELD_NUMBER: _ClassVar[int]
    MEMORY_RESERVED_BYTES_FIELD_NUMBER: _ClassVar[int]
    EVIDENCE_RESERVED_BYTES_FIELD_NUMBER: _ClassVar[int]
    ADMIT_TIME_FIELD_NUMBER: _ClassVar[int]
    QUEUE_POSITION_FIELD_NUMBER: _ClassVar[int]
    QUEUE_REASON_FIELD_NUMBER: _ClassVar[int]
    QUEUE_EXPIRE_TIME_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    evidence_id: str
    team: str
    phase: _run_status_pb2.RunPhase
    worker_count: int
    registered_count: int
    uploaded_count: int
    create_time: _timestamp_pb2.Timestamp
    finish_time: _timestamp_pb2.Timestamp
    exit_code: int
    error_message: str
    execution_id: str
    memory_reserved_bytes: int
    evidence_reserved_bytes: int
    admit_time: _timestamp_pb2.Timestamp
    queue_position: int
    queue_reason: str
    queue_expire_time: _timestamp_pb2.Timestamp
    def __init__(self, run_id: _Optional[str] = ..., evidence_id: _Optional[str] = ..., team: _Optional[str] = ..., phase: _Optional[_Union[_run_status_pb2.RunPhase, str]] = ..., worker_count: _Optional[int] = ..., registered_count: _Optional[int] = ..., uploaded_count: _Optional[int] = ..., create_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., finish_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., exit_code: _Optional[int] = ..., error_message: _Optional[str] = ..., execution_id: _Optional[str] = ..., memory_reserved_bytes: _Optional[int] = ..., evidence_reserved_bytes: _Optional[int] = ..., admit_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., queue_position: _Optional[int] = ..., queue_reason: _Optional[str] = ..., queue_expire_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...
