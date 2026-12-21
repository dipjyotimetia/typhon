from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class OutcomeStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    OUTCOME_STATUS_UNSPECIFIED: _ClassVar[OutcomeStatus]
    OUTCOME_STATUS_OK: _ClassVar[OutcomeStatus]
    OUTCOME_STATUS_ERROR: _ClassVar[OutcomeStatus]
    OUTCOME_STATUS_TIMEOUT: _ClassVar[OutcomeStatus]
    OUTCOME_STATUS_CANCELLED: _ClassVar[OutcomeStatus]
    OUTCOME_STATUS_REJECTED: _ClassVar[OutcomeStatus]
    OUTCOME_STATUS_GENERATOR_FAULT: _ClassVar[OutcomeStatus]
    OUTCOME_STATUS_ADAPTER_FAULT: _ClassVar[OutcomeStatus]

class InteractionShape(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    INTERACTION_SHAPE_UNSPECIFIED: _ClassVar[InteractionShape]
    INTERACTION_SHAPE_CALL: _ClassVar[InteractionShape]
    INTERACTION_SHAPE_SEND: _ClassVar[InteractionShape]
    INTERACTION_SHAPE_SUBSCRIBE: _ClassVar[InteractionShape]
    INTERACTION_SHAPE_STREAM: _ClassVar[InteractionShape]

class CaptureSource(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    CAPTURE_SOURCE_UNSPECIFIED: _ClassVar[CaptureSource]
    CAPTURE_SOURCE_JSON_POINTER: _ClassVar[CaptureSource]
    CAPTURE_SOURCE_HEADER: _ClassVar[CaptureSource]
    CAPTURE_SOURCE_BODY: _ClassVar[CaptureSource]
    CAPTURE_SOURCE_REGEX: _ClassVar[CaptureSource]
OUTCOME_STATUS_UNSPECIFIED: OutcomeStatus
OUTCOME_STATUS_OK: OutcomeStatus
OUTCOME_STATUS_ERROR: OutcomeStatus
OUTCOME_STATUS_TIMEOUT: OutcomeStatus
OUTCOME_STATUS_CANCELLED: OutcomeStatus
OUTCOME_STATUS_REJECTED: OutcomeStatus
OUTCOME_STATUS_GENERATOR_FAULT: OutcomeStatus
OUTCOME_STATUS_ADAPTER_FAULT: OutcomeStatus
INTERACTION_SHAPE_UNSPECIFIED: InteractionShape
INTERACTION_SHAPE_CALL: InteractionShape
INTERACTION_SHAPE_SEND: InteractionShape
INTERACTION_SHAPE_SUBSCRIBE: InteractionShape
INTERACTION_SHAPE_STREAM: InteractionShape
CAPTURE_SOURCE_UNSPECIFIED: CaptureSource
CAPTURE_SOURCE_JSON_POINTER: CaptureSource
CAPTURE_SOURCE_HEADER: CaptureSource
CAPTURE_SOURCE_BODY: CaptureSource
CAPTURE_SOURCE_REGEX: CaptureSource

class DescribeRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class DescribeResponse(_message.Message):
    __slots__ = ("adapter",)
    ADAPTER_FIELD_NUMBER: _ClassVar[int]
    adapter: AdapterDescriptor
    def __init__(self, adapter: _Optional[_Union[AdapterDescriptor, _Mapping]] = ...) -> None: ...

class ValidateRequest(_message.Message):
    __slots__ = ("kinds", "sample_payload")
    KINDS_FIELD_NUMBER: _ClassVar[int]
    SAMPLE_PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    kinds: _containers.RepeatedCompositeFieldContainer[OperationKind]
    sample_payload: bytes
    def __init__(self, kinds: _Optional[_Iterable[_Union[OperationKind, _Mapping]]] = ..., sample_payload: _Optional[bytes] = ...) -> None: ...

class ValidateResponse(_message.Message):
    __slots__ = ("problems",)
    PROBLEMS_FIELD_NUMBER: _ClassVar[int]
    problems: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, problems: _Optional[_Iterable[str]] = ...) -> None: ...

class PrepareRequest(_message.Message):
    __slots__ = ("secrets", "config")
    class SecretsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    class ConfigEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    SECRETS_FIELD_NUMBER: _ClassVar[int]
    CONFIG_FIELD_NUMBER: _ClassVar[int]
    secrets: _containers.ScalarMap[str, str]
    config: _containers.ScalarMap[str, str]
    def __init__(self, secrets: _Optional[_Mapping[str, str]] = ..., config: _Optional[_Mapping[str, str]] = ...) -> None: ...

class PrepareResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class ManageSessionsRequest(_message.Message):
    __slots__ = ("open", "close", "ping")
    OPEN_FIELD_NUMBER: _ClassVar[int]
    CLOSE_FIELD_NUMBER: _ClassVar[int]
    PING_FIELD_NUMBER: _ClassVar[int]
    open: SessionOpen
    close: SessionClose
    ping: SessionPing
    def __init__(self, open: _Optional[_Union[SessionOpen, _Mapping]] = ..., close: _Optional[_Union[SessionClose, _Mapping]] = ..., ping: _Optional[_Union[SessionPing, _Mapping]] = ...) -> None: ...

class ManageSessionsResponse(_message.Message):
    __slots__ = ("ready", "failed", "pong")
    READY_FIELD_NUMBER: _ClassVar[int]
    FAILED_FIELD_NUMBER: _ClassVar[int]
    PONG_FIELD_NUMBER: _ClassVar[int]
    ready: SessionReady
    failed: SessionFailed
    pong: SessionPong
    def __init__(self, ready: _Optional[_Union[SessionReady, _Mapping]] = ..., failed: _Optional[_Union[SessionFailed, _Mapping]] = ..., pong: _Optional[_Union[SessionPong, _Mapping]] = ...) -> None: ...

class ExecuteRequest(_message.Message):
    __slots__ = ("operation", "cancel", "credit")
    OPERATION_FIELD_NUMBER: _ClassVar[int]
    CANCEL_FIELD_NUMBER: _ClassVar[int]
    CREDIT_FIELD_NUMBER: _ClassVar[int]
    operation: Operation
    cancel: Cancel
    credit: Credit
    def __init__(self, operation: _Optional[_Union[Operation, _Mapping]] = ..., cancel: _Optional[_Union[Cancel, _Mapping]] = ..., credit: _Optional[_Union[Credit, _Mapping]] = ...) -> None: ...

class ExecuteResponse(_message.Message):
    __slots__ = ("outcome", "stats")
    OUTCOME_FIELD_NUMBER: _ClassVar[int]
    STATS_FIELD_NUMBER: _ClassVar[int]
    outcome: Outcome
    stats: AdapterStats
    def __init__(self, outcome: _Optional[_Union[Outcome, _Mapping]] = ..., stats: _Optional[_Union[AdapterStats, _Mapping]] = ...) -> None: ...

class SubscribeRequest(_message.Message):
    __slots__ = ("subscription_id", "channel", "filter_json", "deadline_unix_nano")
    SUBSCRIPTION_ID_FIELD_NUMBER: _ClassVar[int]
    CHANNEL_FIELD_NUMBER: _ClassVar[int]
    FILTER_JSON_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_UNIX_NANO_FIELD_NUMBER: _ClassVar[int]
    subscription_id: int
    channel: str
    filter_json: bytes
    deadline_unix_nano: int
    def __init__(self, subscription_id: _Optional[int] = ..., channel: _Optional[str] = ..., filter_json: _Optional[bytes] = ..., deadline_unix_nano: _Optional[int] = ...) -> None: ...

class SubscribeResponse(_message.Message):
    __slots__ = ("subscription_id", "payload", "receive_time_unix_nano")
    SUBSCRIPTION_ID_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    RECEIVE_TIME_UNIX_NANO_FIELD_NUMBER: _ClassVar[int]
    subscription_id: int
    payload: bytes
    receive_time_unix_nano: int
    def __init__(self, subscription_id: _Optional[int] = ..., payload: _Optional[bytes] = ..., receive_time_unix_nano: _Optional[int] = ...) -> None: ...

class ShutdownRequest(_message.Message):
    __slots__ = ("reason",)
    REASON_FIELD_NUMBER: _ClassVar[int]
    reason: str
    def __init__(self, reason: _Optional[str] = ...) -> None: ...

class ShutdownResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class AdapterDescriptor(_message.Message):
    __slots__ = ("name", "contract_version", "kinds")
    NAME_FIELD_NUMBER: _ClassVar[int]
    CONTRACT_VERSION_FIELD_NUMBER: _ClassVar[int]
    KINDS_FIELD_NUMBER: _ClassVar[int]
    name: str
    contract_version: str
    kinds: _containers.RepeatedCompositeFieldContainer[OperationKind]
    def __init__(self, name: _Optional[str] = ..., contract_version: _Optional[str] = ..., kinds: _Optional[_Iterable[_Union[OperationKind, _Mapping]]] = ...) -> None: ...

class OperationKind(_message.Message):
    __slots__ = ("name", "interaction_shape", "json_schema")
    NAME_FIELD_NUMBER: _ClassVar[int]
    INTERACTION_SHAPE_FIELD_NUMBER: _ClassVar[int]
    JSON_SCHEMA_FIELD_NUMBER: _ClassVar[int]
    name: str
    interaction_shape: InteractionShape
    json_schema: str
    def __init__(self, name: _Optional[str] = ..., interaction_shape: _Optional[_Union[InteractionShape, str]] = ..., json_schema: _Optional[str] = ...) -> None: ...

class SessionOpen(_message.Message):
    __slots__ = ("session_key", "attributes")
    class AttributesEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    SESSION_KEY_FIELD_NUMBER: _ClassVar[int]
    ATTRIBUTES_FIELD_NUMBER: _ClassVar[int]
    session_key: str
    attributes: _containers.ScalarMap[str, str]
    def __init__(self, session_key: _Optional[str] = ..., attributes: _Optional[_Mapping[str, str]] = ...) -> None: ...

class SessionClose(_message.Message):
    __slots__ = ("session_key",)
    SESSION_KEY_FIELD_NUMBER: _ClassVar[int]
    session_key: str
    def __init__(self, session_key: _Optional[str] = ...) -> None: ...

class SessionPing(_message.Message):
    __slots__ = ("send_time_unix_nano",)
    SEND_TIME_UNIX_NANO_FIELD_NUMBER: _ClassVar[int]
    send_time_unix_nano: int
    def __init__(self, send_time_unix_nano: _Optional[int] = ...) -> None: ...

class SessionReady(_message.Message):
    __slots__ = ("session_key",)
    SESSION_KEY_FIELD_NUMBER: _ClassVar[int]
    session_key: str
    def __init__(self, session_key: _Optional[str] = ...) -> None: ...

class SessionFailed(_message.Message):
    __slots__ = ("session_key", "error_class", "error_message")
    SESSION_KEY_FIELD_NUMBER: _ClassVar[int]
    ERROR_CLASS_FIELD_NUMBER: _ClassVar[int]
    ERROR_MESSAGE_FIELD_NUMBER: _ClassVar[int]
    session_key: str
    error_class: str
    error_message: str
    def __init__(self, session_key: _Optional[str] = ..., error_class: _Optional[str] = ..., error_message: _Optional[str] = ...) -> None: ...

class SessionPong(_message.Message):
    __slots__ = ("ping_send_time_unix_nano",)
    PING_SEND_TIME_UNIX_NANO_FIELD_NUMBER: _ClassVar[int]
    ping_send_time_unix_nano: int
    def __init__(self, ping_send_time_unix_nano: _Optional[int] = ...) -> None: ...

class Operation(_message.Message):
    __slots__ = ("op_id", "kind", "payload", "deadline_unix_nano", "captures", "trace_context")
    class TraceContextEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    OP_ID_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_UNIX_NANO_FIELD_NUMBER: _ClassVar[int]
    CAPTURES_FIELD_NUMBER: _ClassVar[int]
    TRACE_CONTEXT_FIELD_NUMBER: _ClassVar[int]
    op_id: int
    kind: str
    payload: bytes
    deadline_unix_nano: int
    captures: _containers.RepeatedCompositeFieldContainer[CaptureRule]
    trace_context: _containers.ScalarMap[str, str]
    def __init__(self, op_id: _Optional[int] = ..., kind: _Optional[str] = ..., payload: _Optional[bytes] = ..., deadline_unix_nano: _Optional[int] = ..., captures: _Optional[_Iterable[_Union[CaptureRule, _Mapping]]] = ..., trace_context: _Optional[_Mapping[str, str]] = ...) -> None: ...

class Cancel(_message.Message):
    __slots__ = ("op_id", "up_to_op_id")
    OP_ID_FIELD_NUMBER: _ClassVar[int]
    UP_TO_OP_ID_FIELD_NUMBER: _ClassVar[int]
    op_id: int
    up_to_op_id: int
    def __init__(self, op_id: _Optional[int] = ..., up_to_op_id: _Optional[int] = ...) -> None: ...

class Credit(_message.Message):
    __slots__ = ("op_count",)
    OP_COUNT_FIELD_NUMBER: _ClassVar[int]
    op_count: int
    def __init__(self, op_count: _Optional[int] = ...) -> None: ...

class CaptureRule(_message.Message):
    __slots__ = ("source", "rule")
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    RULE_FIELD_NUMBER: _ClassVar[int]
    source: CaptureSource
    rule: str
    def __init__(self, source: _Optional[_Union[CaptureSource, str]] = ..., rule: _Optional[str] = ...) -> None: ...

class Outcome(_message.Message):
    __slots__ = ("op_id", "status", "native_code", "captures_json", "dispatch_time_unix_nano", "first_byte_time_unix_nano", "complete_time_unix_nano", "phases_nano", "error_class", "error_message", "bytes_sent", "bytes_received")
    class PhasesNanoEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: int
        def __init__(self, key: _Optional[str] = ..., value: _Optional[int] = ...) -> None: ...
    OP_ID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    NATIVE_CODE_FIELD_NUMBER: _ClassVar[int]
    CAPTURES_JSON_FIELD_NUMBER: _ClassVar[int]
    DISPATCH_TIME_UNIX_NANO_FIELD_NUMBER: _ClassVar[int]
    FIRST_BYTE_TIME_UNIX_NANO_FIELD_NUMBER: _ClassVar[int]
    COMPLETE_TIME_UNIX_NANO_FIELD_NUMBER: _ClassVar[int]
    PHASES_NANO_FIELD_NUMBER: _ClassVar[int]
    ERROR_CLASS_FIELD_NUMBER: _ClassVar[int]
    ERROR_MESSAGE_FIELD_NUMBER: _ClassVar[int]
    BYTES_SENT_FIELD_NUMBER: _ClassVar[int]
    BYTES_RECEIVED_FIELD_NUMBER: _ClassVar[int]
    op_id: int
    status: OutcomeStatus
    native_code: int
    captures_json: bytes
    dispatch_time_unix_nano: int
    first_byte_time_unix_nano: int
    complete_time_unix_nano: int
    phases_nano: _containers.ScalarMap[str, int]
    error_class: str
    error_message: str
    bytes_sent: int
    bytes_received: int
    def __init__(self, op_id: _Optional[int] = ..., status: _Optional[_Union[OutcomeStatus, str]] = ..., native_code: _Optional[int] = ..., captures_json: _Optional[bytes] = ..., dispatch_time_unix_nano: _Optional[int] = ..., first_byte_time_unix_nano: _Optional[int] = ..., complete_time_unix_nano: _Optional[int] = ..., phases_nano: _Optional[_Mapping[str, int]] = ..., error_class: _Optional[str] = ..., error_message: _Optional[str] = ..., bytes_sent: _Optional[int] = ..., bytes_received: _Optional[int] = ...) -> None: ...

class AdapterStats(_message.Message):
    __slots__ = ("queue_depth", "in_flight_count", "error_count")
    QUEUE_DEPTH_FIELD_NUMBER: _ClassVar[int]
    IN_FLIGHT_COUNT_FIELD_NUMBER: _ClassVar[int]
    ERROR_COUNT_FIELD_NUMBER: _ClassVar[int]
    queue_depth: int
    in_flight_count: int
    error_count: int
    def __init__(self, queue_depth: _Optional[int] = ..., in_flight_count: _Optional[int] = ..., error_count: _Optional[int] = ...) -> None: ...
