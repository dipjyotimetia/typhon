import datetime

from google.protobuf import duration_pb2 as _duration_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class RunPhase(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RUN_PHASE_UNSPECIFIED: _ClassVar[RunPhase]
    RUN_PHASE_QUEUED: _ClassVar[RunPhase]
    RUN_PHASE_CREATED: _ClassVar[RunPhase]
    RUN_PHASE_VALIDATED: _ClassVar[RunPhase]
    RUN_PHASE_RUNNING: _ClassVar[RunPhase]
    RUN_PHASE_PAUSED: _ClassVar[RunPhase]
    RUN_PHASE_FINALIZING: _ClassVar[RunPhase]
    RUN_PHASE_COMPLETED: _ClassVar[RunPhase]
    RUN_PHASE_ABORTED: _ClassVar[RunPhase]
    RUN_PHASE_FAILED: _ClassVar[RunPhase]

class LeaseState(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    LEASE_STATE_UNSPECIFIED: _ClassVar[LeaseState]
    LEASE_STATE_ACTIVE: _ClassVar[LeaseState]
    LEASE_STATE_EXPIRED: _ClassVar[LeaseState]
    LEASE_STATE_RELEASED: _ClassVar[LeaseState]
RUN_PHASE_UNSPECIFIED: RunPhase
RUN_PHASE_QUEUED: RunPhase
RUN_PHASE_CREATED: RunPhase
RUN_PHASE_VALIDATED: RunPhase
RUN_PHASE_RUNNING: RunPhase
RUN_PHASE_PAUSED: RunPhase
RUN_PHASE_FINALIZING: RunPhase
RUN_PHASE_COMPLETED: RunPhase
RUN_PHASE_ABORTED: RunPhase
RUN_PHASE_FAILED: RunPhase
LEASE_STATE_UNSPECIFIED: LeaseState
LEASE_STATE_ACTIVE: LeaseState
LEASE_STATE_EXPIRED: LeaseState
LEASE_STATE_RELEASED: LeaseState

class RunStatus(_message.Message):
    __slots__ = ("run_id", "phase", "start_time", "hard_end_time", "slot_count", "uploaded_slot_count", "failover_count", "workers", "exit_code", "fleet", "prepared_slot_count")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    PHASE_FIELD_NUMBER: _ClassVar[int]
    START_TIME_FIELD_NUMBER: _ClassVar[int]
    HARD_END_TIME_FIELD_NUMBER: _ClassVar[int]
    SLOT_COUNT_FIELD_NUMBER: _ClassVar[int]
    UPLOADED_SLOT_COUNT_FIELD_NUMBER: _ClassVar[int]
    FAILOVER_COUNT_FIELD_NUMBER: _ClassVar[int]
    WORKERS_FIELD_NUMBER: _ClassVar[int]
    EXIT_CODE_FIELD_NUMBER: _ClassVar[int]
    FLEET_FIELD_NUMBER: _ClassVar[int]
    PREPARED_SLOT_COUNT_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    phase: RunPhase
    start_time: _timestamp_pb2.Timestamp
    hard_end_time: _timestamp_pb2.Timestamp
    slot_count: int
    uploaded_slot_count: int
    failover_count: int
    workers: _containers.RepeatedCompositeFieldContainer[WorkerStatus]
    exit_code: int
    fleet: FleetProgress
    prepared_slot_count: int
    def __init__(self, run_id: _Optional[str] = ..., phase: _Optional[_Union[RunPhase, str]] = ..., start_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., hard_end_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., slot_count: _Optional[int] = ..., uploaded_slot_count: _Optional[int] = ..., failover_count: _Optional[int] = ..., workers: _Optional[_Iterable[_Union[WorkerStatus, _Mapping]]] = ..., exit_code: _Optional[int] = ..., fleet: _Optional[_Union[FleetProgress, _Mapping]] = ..., prepared_slot_count: _Optional[int] = ...) -> None: ...

class FleetProgress(_message.Message):
    __slots__ = ("request_count", "error_count", "requests_per_second", "errors_per_second", "p95_max_nano", "in_flight_count", "vu_count", "missed_count", "reporting_worker_count", "update_time", "p50_nano", "p95_nano", "p99_nano", "latency_window_nano", "latency_sample_count", "steps")
    REQUEST_COUNT_FIELD_NUMBER: _ClassVar[int]
    ERROR_COUNT_FIELD_NUMBER: _ClassVar[int]
    REQUESTS_PER_SECOND_FIELD_NUMBER: _ClassVar[int]
    ERRORS_PER_SECOND_FIELD_NUMBER: _ClassVar[int]
    P95_MAX_NANO_FIELD_NUMBER: _ClassVar[int]
    IN_FLIGHT_COUNT_FIELD_NUMBER: _ClassVar[int]
    VU_COUNT_FIELD_NUMBER: _ClassVar[int]
    MISSED_COUNT_FIELD_NUMBER: _ClassVar[int]
    REPORTING_WORKER_COUNT_FIELD_NUMBER: _ClassVar[int]
    UPDATE_TIME_FIELD_NUMBER: _ClassVar[int]
    P50_NANO_FIELD_NUMBER: _ClassVar[int]
    P95_NANO_FIELD_NUMBER: _ClassVar[int]
    P99_NANO_FIELD_NUMBER: _ClassVar[int]
    LATENCY_WINDOW_NANO_FIELD_NUMBER: _ClassVar[int]
    LATENCY_SAMPLE_COUNT_FIELD_NUMBER: _ClassVar[int]
    STEPS_FIELD_NUMBER: _ClassVar[int]
    request_count: int
    error_count: int
    requests_per_second: float
    errors_per_second: float
    p95_max_nano: int
    in_flight_count: int
    vu_count: int
    missed_count: int
    reporting_worker_count: int
    update_time: _timestamp_pb2.Timestamp
    p50_nano: int
    p95_nano: int
    p99_nano: int
    latency_window_nano: int
    latency_sample_count: int
    steps: _containers.RepeatedCompositeFieldContainer[FleetStepLatency]
    def __init__(self, request_count: _Optional[int] = ..., error_count: _Optional[int] = ..., requests_per_second: _Optional[float] = ..., errors_per_second: _Optional[float] = ..., p95_max_nano: _Optional[int] = ..., in_flight_count: _Optional[int] = ..., vu_count: _Optional[int] = ..., missed_count: _Optional[int] = ..., reporting_worker_count: _Optional[int] = ..., update_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., p50_nano: _Optional[int] = ..., p95_nano: _Optional[int] = ..., p99_nano: _Optional[int] = ..., latency_window_nano: _Optional[int] = ..., latency_sample_count: _Optional[int] = ..., steps: _Optional[_Iterable[_Union[FleetStepLatency, _Mapping]]] = ...) -> None: ...

class FleetStepLatency(_message.Message):
    __slots__ = ("scenario", "step", "p50_nano", "p95_nano", "p99_nano", "sample_count", "partial", "total_sample_count")
    SCENARIO_FIELD_NUMBER: _ClassVar[int]
    STEP_FIELD_NUMBER: _ClassVar[int]
    P50_NANO_FIELD_NUMBER: _ClassVar[int]
    P95_NANO_FIELD_NUMBER: _ClassVar[int]
    P99_NANO_FIELD_NUMBER: _ClassVar[int]
    SAMPLE_COUNT_FIELD_NUMBER: _ClassVar[int]
    PARTIAL_FIELD_NUMBER: _ClassVar[int]
    TOTAL_SAMPLE_COUNT_FIELD_NUMBER: _ClassVar[int]
    scenario: str
    step: str
    p50_nano: int
    p95_nano: int
    p99_nano: int
    sample_count: int
    partial: bool
    total_sample_count: int
    def __init__(self, scenario: _Optional[str] = ..., step: _Optional[str] = ..., p50_nano: _Optional[int] = ..., p95_nano: _Optional[int] = ..., p99_nano: _Optional[int] = ..., sample_count: _Optional[int] = ..., partial: _Optional[bool] = ..., total_sample_count: _Optional[int] = ...) -> None: ...

class LatencyBuckets(_message.Message):
    __slots__ = ("index_deltas", "counts")
    INDEX_DELTAS_FIELD_NUMBER: _ClassVar[int]
    COUNTS_FIELD_NUMBER: _ClassVar[int]
    index_deltas: _containers.RepeatedScalarFieldContainer[int]
    counts: _containers.RepeatedScalarFieldContainer[int]
    def __init__(self, index_deltas: _Optional[_Iterable[int]] = ..., counts: _Optional[_Iterable[int]] = ...) -> None: ...

class ProgressUpdate(_message.Message):
    __slots__ = ("scheduled_op_count", "completed_op_count", "error_count", "missed_count", "in_flight_count", "vu_count", "window_op_count", "window_error_count", "window_nano", "window_p95_nano", "window_latency", "step_latency", "omitted_step_count")
    SCHEDULED_OP_COUNT_FIELD_NUMBER: _ClassVar[int]
    COMPLETED_OP_COUNT_FIELD_NUMBER: _ClassVar[int]
    ERROR_COUNT_FIELD_NUMBER: _ClassVar[int]
    MISSED_COUNT_FIELD_NUMBER: _ClassVar[int]
    IN_FLIGHT_COUNT_FIELD_NUMBER: _ClassVar[int]
    VU_COUNT_FIELD_NUMBER: _ClassVar[int]
    WINDOW_OP_COUNT_FIELD_NUMBER: _ClassVar[int]
    WINDOW_ERROR_COUNT_FIELD_NUMBER: _ClassVar[int]
    WINDOW_NANO_FIELD_NUMBER: _ClassVar[int]
    WINDOW_P95_NANO_FIELD_NUMBER: _ClassVar[int]
    WINDOW_LATENCY_FIELD_NUMBER: _ClassVar[int]
    STEP_LATENCY_FIELD_NUMBER: _ClassVar[int]
    OMITTED_STEP_COUNT_FIELD_NUMBER: _ClassVar[int]
    scheduled_op_count: int
    completed_op_count: int
    error_count: int
    missed_count: int
    in_flight_count: int
    vu_count: int
    window_op_count: int
    window_error_count: int
    window_nano: int
    window_p95_nano: int
    window_latency: LatencyBuckets
    step_latency: _containers.RepeatedCompositeFieldContainer[StepLatency]
    omitted_step_count: int
    def __init__(self, scheduled_op_count: _Optional[int] = ..., completed_op_count: _Optional[int] = ..., error_count: _Optional[int] = ..., missed_count: _Optional[int] = ..., in_flight_count: _Optional[int] = ..., vu_count: _Optional[int] = ..., window_op_count: _Optional[int] = ..., window_error_count: _Optional[int] = ..., window_nano: _Optional[int] = ..., window_p95_nano: _Optional[int] = ..., window_latency: _Optional[_Union[LatencyBuckets, _Mapping]] = ..., step_latency: _Optional[_Iterable[_Union[StepLatency, _Mapping]]] = ..., omitted_step_count: _Optional[int] = ...) -> None: ...

class StepLatency(_message.Message):
    __slots__ = ("metric_index", "latency")
    METRIC_INDEX_FIELD_NUMBER: _ClassVar[int]
    LATENCY_FIELD_NUMBER: _ClassVar[int]
    metric_index: int
    latency: LatencyBuckets
    def __init__(self, metric_index: _Optional[int] = ..., latency: _Optional[_Union[LatencyBuckets, _Mapping]] = ...) -> None: ...

class WorkerStatus(_message.Message):
    __slots__ = ("worker_id", "slot", "shard_index", "shard_count", "lease_state", "lease_expire_time", "uploaded", "evicted", "last_heartbeat_time", "in_flight_op_count", "cpu_utilization", "clock_offset_nano", "clock_rtt_nano", "clock_measured", "progress", "vu_shard_index", "vu_shard_count", "prepared")
    WORKER_ID_FIELD_NUMBER: _ClassVar[int]
    SLOT_FIELD_NUMBER: _ClassVar[int]
    SHARD_INDEX_FIELD_NUMBER: _ClassVar[int]
    SHARD_COUNT_FIELD_NUMBER: _ClassVar[int]
    LEASE_STATE_FIELD_NUMBER: _ClassVar[int]
    LEASE_EXPIRE_TIME_FIELD_NUMBER: _ClassVar[int]
    UPLOADED_FIELD_NUMBER: _ClassVar[int]
    EVICTED_FIELD_NUMBER: _ClassVar[int]
    LAST_HEARTBEAT_TIME_FIELD_NUMBER: _ClassVar[int]
    IN_FLIGHT_OP_COUNT_FIELD_NUMBER: _ClassVar[int]
    CPU_UTILIZATION_FIELD_NUMBER: _ClassVar[int]
    CLOCK_OFFSET_NANO_FIELD_NUMBER: _ClassVar[int]
    CLOCK_RTT_NANO_FIELD_NUMBER: _ClassVar[int]
    CLOCK_MEASURED_FIELD_NUMBER: _ClassVar[int]
    PROGRESS_FIELD_NUMBER: _ClassVar[int]
    VU_SHARD_INDEX_FIELD_NUMBER: _ClassVar[int]
    VU_SHARD_COUNT_FIELD_NUMBER: _ClassVar[int]
    PREPARED_FIELD_NUMBER: _ClassVar[int]
    worker_id: str
    slot: int
    shard_index: int
    shard_count: int
    lease_state: LeaseState
    lease_expire_time: _timestamp_pb2.Timestamp
    uploaded: bool
    evicted: bool
    last_heartbeat_time: _timestamp_pb2.Timestamp
    in_flight_op_count: int
    cpu_utilization: float
    clock_offset_nano: int
    clock_rtt_nano: int
    clock_measured: bool
    progress: ProgressUpdate
    vu_shard_index: int
    vu_shard_count: int
    prepared: bool
    def __init__(self, worker_id: _Optional[str] = ..., slot: _Optional[int] = ..., shard_index: _Optional[int] = ..., shard_count: _Optional[int] = ..., lease_state: _Optional[_Union[LeaseState, str]] = ..., lease_expire_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., uploaded: _Optional[bool] = ..., evicted: _Optional[bool] = ..., last_heartbeat_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., in_flight_op_count: _Optional[int] = ..., cpu_utilization: _Optional[float] = ..., clock_offset_nano: _Optional[int] = ..., clock_rtt_nano: _Optional[int] = ..., clock_measured: _Optional[bool] = ..., progress: _Optional[_Union[ProgressUpdate, _Mapping]] = ..., vu_shard_index: _Optional[int] = ..., vu_shard_count: _Optional[int] = ..., prepared: _Optional[bool] = ...) -> None: ...

class RunBinding(_message.Message):
    __slots__ = ("run_id", "plan_content_digest", "heartbeat_interval", "shard_index", "shard_count", "scenario_indexes", "max_upload_bytes", "vu_shard_index", "vu_shard_count", "data_shard_index", "data_shard_count", "shared_upload_dir", "live_step_limit")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    PLAN_CONTENT_DIGEST_FIELD_NUMBER: _ClassVar[int]
    HEARTBEAT_INTERVAL_FIELD_NUMBER: _ClassVar[int]
    SHARD_INDEX_FIELD_NUMBER: _ClassVar[int]
    SHARD_COUNT_FIELD_NUMBER: _ClassVar[int]
    SCENARIO_INDEXES_FIELD_NUMBER: _ClassVar[int]
    MAX_UPLOAD_BYTES_FIELD_NUMBER: _ClassVar[int]
    VU_SHARD_INDEX_FIELD_NUMBER: _ClassVar[int]
    VU_SHARD_COUNT_FIELD_NUMBER: _ClassVar[int]
    DATA_SHARD_INDEX_FIELD_NUMBER: _ClassVar[int]
    DATA_SHARD_COUNT_FIELD_NUMBER: _ClassVar[int]
    SHARED_UPLOAD_DIR_FIELD_NUMBER: _ClassVar[int]
    LIVE_STEP_LIMIT_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    plan_content_digest: bytes
    heartbeat_interval: _duration_pb2.Duration
    shard_index: int
    shard_count: int
    scenario_indexes: _containers.RepeatedScalarFieldContainer[int]
    max_upload_bytes: int
    vu_shard_index: int
    vu_shard_count: int
    data_shard_index: int
    data_shard_count: int
    shared_upload_dir: str
    live_step_limit: int
    def __init__(self, run_id: _Optional[str] = ..., plan_content_digest: _Optional[bytes] = ..., heartbeat_interval: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., shard_index: _Optional[int] = ..., shard_count: _Optional[int] = ..., scenario_indexes: _Optional[_Iterable[int]] = ..., max_upload_bytes: _Optional[int] = ..., vu_shard_index: _Optional[int] = ..., vu_shard_count: _Optional[int] = ..., data_shard_index: _Optional[int] = ..., data_shard_count: _Optional[int] = ..., shared_upload_dir: _Optional[str] = ..., live_step_limit: _Optional[int] = ...) -> None: ...
