import datetime

from google.protobuf import duration_pb2 as _duration_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from typhon_sdk._proto.typhon.worker.v1 import run_status_pb2 as _run_status_pb2
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class RegisterWorkerRequest(_message.Message):
    __slots__ = ("run_id", "worker_instance_id", "plan_content_digest", "engine_version", "resources", "data_digest")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    WORKER_INSTANCE_ID_FIELD_NUMBER: _ClassVar[int]
    PLAN_CONTENT_DIGEST_FIELD_NUMBER: _ClassVar[int]
    ENGINE_VERSION_FIELD_NUMBER: _ClassVar[int]
    RESOURCES_FIELD_NUMBER: _ClassVar[int]
    DATA_DIGEST_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    worker_instance_id: str
    plan_content_digest: bytes
    engine_version: str
    resources: WorkerResources
    data_digest: bytes
    def __init__(self, run_id: _Optional[str] = ..., worker_instance_id: _Optional[str] = ..., plan_content_digest: _Optional[bytes] = ..., engine_version: _Optional[str] = ..., resources: _Optional[_Union[WorkerResources, _Mapping]] = ..., data_digest: _Optional[bytes] = ...) -> None: ...

class RegisterWorkerResponse(_message.Message):
    __slots__ = ("worker_id", "fencing_token", "lease_expire_time", "binding", "session_token", "prepare_before_start", "preparation_max_arrivals", "preparation_duration", "autonomous_until_hard_end", "autonomous_upload_window", "prepare_on_seal")
    WORKER_ID_FIELD_NUMBER: _ClassVar[int]
    FENCING_TOKEN_FIELD_NUMBER: _ClassVar[int]
    LEASE_EXPIRE_TIME_FIELD_NUMBER: _ClassVar[int]
    BINDING_FIELD_NUMBER: _ClassVar[int]
    SESSION_TOKEN_FIELD_NUMBER: _ClassVar[int]
    PREPARE_BEFORE_START_FIELD_NUMBER: _ClassVar[int]
    PREPARATION_MAX_ARRIVALS_FIELD_NUMBER: _ClassVar[int]
    PREPARATION_DURATION_FIELD_NUMBER: _ClassVar[int]
    AUTONOMOUS_UNTIL_HARD_END_FIELD_NUMBER: _ClassVar[int]
    AUTONOMOUS_UPLOAD_WINDOW_FIELD_NUMBER: _ClassVar[int]
    PREPARE_ON_SEAL_FIELD_NUMBER: _ClassVar[int]
    worker_id: str
    fencing_token: int
    lease_expire_time: _timestamp_pb2.Timestamp
    binding: _run_status_pb2.RunBinding
    session_token: str
    prepare_before_start: bool
    preparation_max_arrivals: int
    preparation_duration: _duration_pb2.Duration
    autonomous_until_hard_end: bool
    autonomous_upload_window: _duration_pb2.Duration
    prepare_on_seal: bool
    def __init__(self, worker_id: _Optional[str] = ..., fencing_token: _Optional[int] = ..., lease_expire_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., binding: _Optional[_Union[_run_status_pb2.RunBinding, _Mapping]] = ..., session_token: _Optional[str] = ..., prepare_before_start: _Optional[bool] = ..., preparation_max_arrivals: _Optional[int] = ..., preparation_duration: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., autonomous_until_hard_end: _Optional[bool] = ..., autonomous_upload_window: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., prepare_on_seal: _Optional[bool] = ...) -> None: ...

class OpenSessionRequest(_message.Message):
    __slots__ = ("heartbeat",)
    HEARTBEAT_FIELD_NUMBER: _ClassVar[int]
    heartbeat: WorkerHeartbeat
    def __init__(self, heartbeat: _Optional[_Union[WorkerHeartbeat, _Mapping]] = ...) -> None: ...

class OpenSessionResponse(_message.Message):
    __slots__ = ("heartbeat_ack", "scenario_command", "stop")
    HEARTBEAT_ACK_FIELD_NUMBER: _ClassVar[int]
    SCENARIO_COMMAND_FIELD_NUMBER: _ClassVar[int]
    STOP_FIELD_NUMBER: _ClassVar[int]
    heartbeat_ack: HeartbeatAck
    scenario_command: ScenarioCommand
    stop: StopWorker
    def __init__(self, heartbeat_ack: _Optional[_Union[HeartbeatAck, _Mapping]] = ..., scenario_command: _Optional[_Union[ScenarioCommand, _Mapping]] = ..., stop: _Optional[_Union[StopWorker, _Mapping]] = ...) -> None: ...

class UploadEvidenceRequest(_message.Message):
    __slots__ = ("run_id", "worker_id", "fencing_token", "total_size", "offset", "data", "data_sha256", "bundle_sha256")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    WORKER_ID_FIELD_NUMBER: _ClassVar[int]
    FENCING_TOKEN_FIELD_NUMBER: _ClassVar[int]
    TOTAL_SIZE_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    DATA_SHA256_FIELD_NUMBER: _ClassVar[int]
    BUNDLE_SHA256_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    worker_id: str
    fencing_token: int
    total_size: int
    offset: int
    data: bytes
    data_sha256: bytes
    bundle_sha256: bytes
    def __init__(self, run_id: _Optional[str] = ..., worker_id: _Optional[str] = ..., fencing_token: _Optional[int] = ..., total_size: _Optional[int] = ..., offset: _Optional[int] = ..., data: _Optional[bytes] = ..., data_sha256: _Optional[bytes] = ..., bundle_sha256: _Optional[bytes] = ...) -> None: ...

class UploadEvidenceResponse(_message.Message):
    __slots__ = ("receipt",)
    RECEIPT_FIELD_NUMBER: _ClassVar[int]
    receipt: EvidenceReceipt
    def __init__(self, receipt: _Optional[_Union[EvidenceReceipt, _Mapping]] = ...) -> None: ...

class ImportEvidenceRequest(_message.Message):
    __slots__ = ("run_id", "worker_id", "fencing_token", "bundle_uri", "bundle_sha256")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    WORKER_ID_FIELD_NUMBER: _ClassVar[int]
    FENCING_TOKEN_FIELD_NUMBER: _ClassVar[int]
    BUNDLE_URI_FIELD_NUMBER: _ClassVar[int]
    BUNDLE_SHA256_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    worker_id: str
    fencing_token: int
    bundle_uri: str
    bundle_sha256: bytes
    def __init__(self, run_id: _Optional[str] = ..., worker_id: _Optional[str] = ..., fencing_token: _Optional[int] = ..., bundle_uri: _Optional[str] = ..., bundle_sha256: _Optional[bytes] = ...) -> None: ...

class ImportEvidenceResponse(_message.Message):
    __slots__ = ("receipt",)
    RECEIPT_FIELD_NUMBER: _ClassVar[int]
    receipt: EvidenceReceipt
    def __init__(self, receipt: _Optional[_Union[EvidenceReceipt, _Mapping]] = ...) -> None: ...

class WatchRunRequest(_message.Message):
    __slots__ = ("run_id", "interval")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    INTERVAL_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    interval: _duration_pb2.Duration
    def __init__(self, run_id: _Optional[str] = ..., interval: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class WatchRunResponse(_message.Message):
    __slots__ = ("status",)
    STATUS_FIELD_NUMBER: _ClassVar[int]
    status: _run_status_pb2.RunStatus
    def __init__(self, status: _Optional[_Union[_run_status_pb2.RunStatus, _Mapping]] = ...) -> None: ...

class WorkerResources(_message.Message):
    __slots__ = ("cpu_core_count", "memory_bytes", "max_virtual_users")
    CPU_CORE_COUNT_FIELD_NUMBER: _ClassVar[int]
    MEMORY_BYTES_FIELD_NUMBER: _ClassVar[int]
    MAX_VIRTUAL_USERS_FIELD_NUMBER: _ClassVar[int]
    cpu_core_count: int
    memory_bytes: int
    max_virtual_users: int
    def __init__(self, cpu_core_count: _Optional[int] = ..., memory_bytes: _Optional[int] = ..., max_virtual_users: _Optional[int] = ...) -> None: ...

class WorkerHeartbeat(_message.Message):
    __slots__ = ("send_time", "in_flight_op_count", "cpu_utilization", "memory_bytes", "clock_offset_nano", "clock_rtt_nano", "clock_measured", "progress", "prepared_fencing_token")
    SEND_TIME_FIELD_NUMBER: _ClassVar[int]
    IN_FLIGHT_OP_COUNT_FIELD_NUMBER: _ClassVar[int]
    CPU_UTILIZATION_FIELD_NUMBER: _ClassVar[int]
    MEMORY_BYTES_FIELD_NUMBER: _ClassVar[int]
    CLOCK_OFFSET_NANO_FIELD_NUMBER: _ClassVar[int]
    CLOCK_RTT_NANO_FIELD_NUMBER: _ClassVar[int]
    CLOCK_MEASURED_FIELD_NUMBER: _ClassVar[int]
    PROGRESS_FIELD_NUMBER: _ClassVar[int]
    PREPARED_FENCING_TOKEN_FIELD_NUMBER: _ClassVar[int]
    send_time: _timestamp_pb2.Timestamp
    in_flight_op_count: int
    cpu_utilization: float
    memory_bytes: int
    clock_offset_nano: int
    clock_rtt_nano: int
    clock_measured: bool
    progress: _run_status_pb2.ProgressUpdate
    prepared_fencing_token: int
    def __init__(self, send_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., in_flight_op_count: _Optional[int] = ..., cpu_utilization: _Optional[float] = ..., memory_bytes: _Optional[int] = ..., clock_offset_nano: _Optional[int] = ..., clock_rtt_nano: _Optional[int] = ..., clock_measured: _Optional[bool] = ..., progress: _Optional[_Union[_run_status_pb2.ProgressUpdate, _Mapping]] = ..., prepared_fencing_token: _Optional[int] = ...) -> None: ...

class HeartbeatAck(_message.Message):
    __slots__ = ("worker_send_time", "lease_expire_time", "controller_receive_time", "state_version", "start", "paused", "stop", "prepare")
    WORKER_SEND_TIME_FIELD_NUMBER: _ClassVar[int]
    LEASE_EXPIRE_TIME_FIELD_NUMBER: _ClassVar[int]
    CONTROLLER_RECEIVE_TIME_FIELD_NUMBER: _ClassVar[int]
    STATE_VERSION_FIELD_NUMBER: _ClassVar[int]
    START_FIELD_NUMBER: _ClassVar[int]
    PAUSED_FIELD_NUMBER: _ClassVar[int]
    STOP_FIELD_NUMBER: _ClassVar[int]
    PREPARE_FIELD_NUMBER: _ClassVar[int]
    worker_send_time: _timestamp_pb2.Timestamp
    lease_expire_time: _timestamp_pb2.Timestamp
    controller_receive_time: _timestamp_pb2.Timestamp
    state_version: int
    start: StartScenario
    paused: bool
    stop: bool
    prepare: PrepareScenario
    def __init__(self, worker_send_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., lease_expire_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., controller_receive_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., state_version: _Optional[int] = ..., start: _Optional[_Union[StartScenario, _Mapping]] = ..., paused: _Optional[bool] = ..., stop: _Optional[bool] = ..., prepare: _Optional[_Union[PrepareScenario, _Mapping]] = ...) -> None: ...

class ScenarioCommand(_message.Message):
    __slots__ = ("start", "pause", "resume", "abort", "prepare", "state_version")
    START_FIELD_NUMBER: _ClassVar[int]
    PAUSE_FIELD_NUMBER: _ClassVar[int]
    RESUME_FIELD_NUMBER: _ClassVar[int]
    ABORT_FIELD_NUMBER: _ClassVar[int]
    PREPARE_FIELD_NUMBER: _ClassVar[int]
    STATE_VERSION_FIELD_NUMBER: _ClassVar[int]
    start: StartScenario
    pause: PauseScenario
    resume: ResumeScenario
    abort: AbortScenario
    prepare: PrepareScenario
    state_version: int
    def __init__(self, start: _Optional[_Union[StartScenario, _Mapping]] = ..., pause: _Optional[_Union[PauseScenario, _Mapping]] = ..., resume: _Optional[_Union[ResumeScenario, _Mapping]] = ..., abort: _Optional[_Union[AbortScenario, _Mapping]] = ..., prepare: _Optional[_Union[PrepareScenario, _Mapping]] = ..., state_version: _Optional[int] = ...) -> None: ...

class StartScenario(_message.Message):
    __slots__ = ("scheduled_start_time", "hard_end_time", "max_arrivals", "binding")
    SCHEDULED_START_TIME_FIELD_NUMBER: _ClassVar[int]
    HARD_END_TIME_FIELD_NUMBER: _ClassVar[int]
    MAX_ARRIVALS_FIELD_NUMBER: _ClassVar[int]
    BINDING_FIELD_NUMBER: _ClassVar[int]
    scheduled_start_time: _timestamp_pb2.Timestamp
    hard_end_time: _timestamp_pb2.Timestamp
    max_arrivals: int
    binding: _run_status_pb2.RunBinding
    def __init__(self, scheduled_start_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., hard_end_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., max_arrivals: _Optional[int] = ..., binding: _Optional[_Union[_run_status_pb2.RunBinding, _Mapping]] = ...) -> None: ...

class PrepareScenario(_message.Message):
    __slots__ = ("binding", "fencing_token", "preparation_timeout")
    BINDING_FIELD_NUMBER: _ClassVar[int]
    FENCING_TOKEN_FIELD_NUMBER: _ClassVar[int]
    PREPARATION_TIMEOUT_FIELD_NUMBER: _ClassVar[int]
    binding: _run_status_pb2.RunBinding
    fencing_token: int
    preparation_timeout: _duration_pb2.Duration
    def __init__(self, binding: _Optional[_Union[_run_status_pb2.RunBinding, _Mapping]] = ..., fencing_token: _Optional[int] = ..., preparation_timeout: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class PauseScenario(_message.Message):
    __slots__ = ("reason",)
    REASON_FIELD_NUMBER: _ClassVar[int]
    reason: str
    def __init__(self, reason: _Optional[str] = ...) -> None: ...

class ResumeScenario(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class AbortScenario(_message.Message):
    __slots__ = ("reason",)
    REASON_FIELD_NUMBER: _ClassVar[int]
    reason: str
    def __init__(self, reason: _Optional[str] = ...) -> None: ...

class StopWorker(_message.Message):
    __slots__ = ("reason", "grace")
    REASON_FIELD_NUMBER: _ClassVar[int]
    GRACE_FIELD_NUMBER: _ClassVar[int]
    reason: str
    grace: _duration_pb2.Duration
    def __init__(self, reason: _Optional[str] = ..., grace: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class EvidenceReceipt(_message.Message):
    __slots__ = ("accepted", "stored_bundle_sha256", "rejection_reason")
    ACCEPTED_FIELD_NUMBER: _ClassVar[int]
    STORED_BUNDLE_SHA256_FIELD_NUMBER: _ClassVar[int]
    REJECTION_REASON_FIELD_NUMBER: _ClassVar[int]
    accepted: bool
    stored_bundle_sha256: bytes
    rejection_reason: str
    def __init__(self, accepted: _Optional[bool] = ..., stored_bundle_sha256: _Optional[bytes] = ..., rejection_reason: _Optional[str] = ...) -> None: ...
