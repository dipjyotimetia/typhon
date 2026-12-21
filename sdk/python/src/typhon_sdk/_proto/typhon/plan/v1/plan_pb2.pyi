from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Opcode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    OPCODE_UNSPECIFIED: _ClassVar[Opcode]
    OPCODE_OP: _ClassVar[Opcode]
    OPCODE_AWAIT_REG: _ClassVar[Opcode]
    OPCODE_BIND: _ClassVar[Opcode]
    OPCODE_AWAIT: _ClassVar[Opcode]
    OPCODE_STREAM_OPEN: _ClassVar[Opcode]
    OPCODE_STREAM_SEND: _ClassVar[Opcode]
    OPCODE_STREAM_RECV: _ClassVar[Opcode]
    OPCODE_STREAM_CLOSE: _ClassVar[Opcode]
    OPCODE_SET: _ClassVar[Opcode]
    OPCODE_JUMP_IF: _ClassVar[Opcode]
    OPCODE_JUMP: _ClassVar[Opcode]
    OPCODE_LOOP: _ClassVar[Opcode]
    OPCODE_FORK: _ClassVar[Opcode]
    OPCODE_JOIN: _ClassVar[Opcode]
    OPCODE_PAUSE: _ClassVar[Opcode]
    OPCODE_ASSERT: _ClassVar[Opcode]
    OPCODE_TXN_BEGIN: _ClassVar[Opcode]
    OPCODE_TXN_END: _ClassVar[Opcode]
    OPCODE_END: _ClassVar[Opcode]

class OverloadPolicy(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    OVERLOAD_POLICY_UNSPECIFIED: _ClassVar[OverloadPolicy]
    OVERLOAD_POLICY_DROP: _ClassVar[OverloadPolicy]
    OVERLOAD_POLICY_QUEUE: _ClassVar[OverloadPolicy]
    OVERLOAD_POLICY_ABORT: _ClassVar[OverloadPolicy]

class CaptureSource(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    CAPTURE_SOURCE_UNSPECIFIED: _ClassVar[CaptureSource]
    CAPTURE_SOURCE_JSON_POINTER: _ClassVar[CaptureSource]
    CAPTURE_SOURCE_HEADER: _ClassVar[CaptureSource]
    CAPTURE_SOURCE_BODY: _ClassVar[CaptureSource]
    CAPTURE_SOURCE_REGEX: _ClassVar[CaptureSource]

class Measure(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    MEASURE_UNSPECIFIED: _ClassVar[Measure]
    MEASURE_ARRIVAL_LATENCY: _ClassVar[Measure]
    MEASURE_SERVICE_LATENCY: _ClassVar[Measure]
    MEASURE_TIME_TO_FIRST_BYTE: _ClassVar[Measure]
    MEASURE_CHECKS: _ClassVar[Measure]
    MEASURE_JOURNEYS: _ClassVar[Measure]

class Statistic(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    STATISTIC_UNSPECIFIED: _ClassVar[Statistic]
    STATISTIC_COUNT: _ClassVar[Statistic]
    STATISTIC_ERRORS: _ClassVar[Statistic]
    STATISTIC_ERROR_RATE: _ClassVar[Statistic]
    STATISTIC_RATE: _ClassVar[Statistic]
    STATISTIC_MIN: _ClassVar[Statistic]
    STATISTIC_MAX: _ClassVar[Statistic]
    STATISTIC_MEAN: _ClassVar[Statistic]
    STATISTIC_P50: _ClassVar[Statistic]
    STATISTIC_P75: _ClassVar[Statistic]
    STATISTIC_P90: _ClassVar[Statistic]
    STATISTIC_P95: _ClassVar[Statistic]
    STATISTIC_P99: _ClassVar[Statistic]
    STATISTIC_P999: _ClassVar[Statistic]

class Comparison(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    COMPARISON_UNSPECIFIED: _ClassVar[Comparison]
    COMPARISON_LTE: _ClassVar[Comparison]
    COMPARISON_LT: _ClassVar[Comparison]
    COMPARISON_GTE: _ClassVar[Comparison]
    COMPARISON_GT: _ClassVar[Comparison]

class DataFormat(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    DATA_FORMAT_UNSPECIFIED: _ClassVar[DataFormat]
    DATA_FORMAT_CSV: _ClassVar[DataFormat]
    DATA_FORMAT_JSONL: _ClassVar[DataFormat]
    DATA_FORMAT_GENERATOR: _ClassVar[DataFormat]

class SelectionMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    SELECTION_MODE_UNSPECIFIED: _ClassVar[SelectionMode]
    SELECTION_MODE_CYCLE: _ClassVar[SelectionMode]
    SELECTION_MODE_SEQUENTIAL: _ClassVar[SelectionMode]
    SELECTION_MODE_RANDOM: _ClassVar[SelectionMode]
    SELECTION_MODE_UNIQUE: _ClassVar[SelectionMode]

class PartitionRule(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    PARTITION_RULE_UNSPECIFIED: _ClassVar[PartitionRule]
    PARTITION_RULE_SHARD: _ClassVar[PartitionRule]
    PARTITION_RULE_UNIQUE: _ClassVar[PartitionRule]
    PARTITION_RULE_NONE: _ClassVar[PartitionRule]
    PARTITION_RULE_SHARED: _ClassVar[PartitionRule]

class HookPhase(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    HOOK_PHASE_UNSPECIFIED: _ClassVar[HookPhase]
    HOOK_PHASE_SETUP: _ClassVar[HookPhase]
    HOOK_PHASE_TEARDOWN: _ClassVar[HookPhase]
    HOOK_PHASE_SESSION_INIT: _ClassVar[HookPhase]
OPCODE_UNSPECIFIED: Opcode
OPCODE_OP: Opcode
OPCODE_AWAIT_REG: Opcode
OPCODE_BIND: Opcode
OPCODE_AWAIT: Opcode
OPCODE_STREAM_OPEN: Opcode
OPCODE_STREAM_SEND: Opcode
OPCODE_STREAM_RECV: Opcode
OPCODE_STREAM_CLOSE: Opcode
OPCODE_SET: Opcode
OPCODE_JUMP_IF: Opcode
OPCODE_JUMP: Opcode
OPCODE_LOOP: Opcode
OPCODE_FORK: Opcode
OPCODE_JOIN: Opcode
OPCODE_PAUSE: Opcode
OPCODE_ASSERT: Opcode
OPCODE_TXN_BEGIN: Opcode
OPCODE_TXN_END: Opcode
OPCODE_END: Opcode
OVERLOAD_POLICY_UNSPECIFIED: OverloadPolicy
OVERLOAD_POLICY_DROP: OverloadPolicy
OVERLOAD_POLICY_QUEUE: OverloadPolicy
OVERLOAD_POLICY_ABORT: OverloadPolicy
CAPTURE_SOURCE_UNSPECIFIED: CaptureSource
CAPTURE_SOURCE_JSON_POINTER: CaptureSource
CAPTURE_SOURCE_HEADER: CaptureSource
CAPTURE_SOURCE_BODY: CaptureSource
CAPTURE_SOURCE_REGEX: CaptureSource
MEASURE_UNSPECIFIED: Measure
MEASURE_ARRIVAL_LATENCY: Measure
MEASURE_SERVICE_LATENCY: Measure
MEASURE_TIME_TO_FIRST_BYTE: Measure
MEASURE_CHECKS: Measure
MEASURE_JOURNEYS: Measure
STATISTIC_UNSPECIFIED: Statistic
STATISTIC_COUNT: Statistic
STATISTIC_ERRORS: Statistic
STATISTIC_ERROR_RATE: Statistic
STATISTIC_RATE: Statistic
STATISTIC_MIN: Statistic
STATISTIC_MAX: Statistic
STATISTIC_MEAN: Statistic
STATISTIC_P50: Statistic
STATISTIC_P75: Statistic
STATISTIC_P90: Statistic
STATISTIC_P95: Statistic
STATISTIC_P99: Statistic
STATISTIC_P999: Statistic
COMPARISON_UNSPECIFIED: Comparison
COMPARISON_LTE: Comparison
COMPARISON_LT: Comparison
COMPARISON_GTE: Comparison
COMPARISON_GT: Comparison
DATA_FORMAT_UNSPECIFIED: DataFormat
DATA_FORMAT_CSV: DataFormat
DATA_FORMAT_JSONL: DataFormat
DATA_FORMAT_GENERATOR: DataFormat
SELECTION_MODE_UNSPECIFIED: SelectionMode
SELECTION_MODE_CYCLE: SelectionMode
SELECTION_MODE_SEQUENTIAL: SelectionMode
SELECTION_MODE_RANDOM: SelectionMode
SELECTION_MODE_UNIQUE: SelectionMode
PARTITION_RULE_UNSPECIFIED: PartitionRule
PARTITION_RULE_SHARD: PartitionRule
PARTITION_RULE_UNIQUE: PartitionRule
PARTITION_RULE_NONE: PartitionRule
PARTITION_RULE_SHARED: PartitionRule
HOOK_PHASE_UNSPECIFIED: HookPhase
HOOK_PHASE_SETUP: HookPhase
HOOK_PHASE_TEARDOWN: HookPhase
HOOK_PHASE_SESSION_INIT: HookPhase

class Plan(_message.Message):
    __slots__ = ("header", "capabilities", "scenarios", "steps", "templates", "expressions", "captures", "metrics", "data_sources", "hooks", "allowed_hosts", "thresholds", "source_map")
    HEADER_FIELD_NUMBER: _ClassVar[int]
    CAPABILITIES_FIELD_NUMBER: _ClassVar[int]
    SCENARIOS_FIELD_NUMBER: _ClassVar[int]
    STEPS_FIELD_NUMBER: _ClassVar[int]
    TEMPLATES_FIELD_NUMBER: _ClassVar[int]
    EXPRESSIONS_FIELD_NUMBER: _ClassVar[int]
    CAPTURES_FIELD_NUMBER: _ClassVar[int]
    METRICS_FIELD_NUMBER: _ClassVar[int]
    DATA_SOURCES_FIELD_NUMBER: _ClassVar[int]
    HOOKS_FIELD_NUMBER: _ClassVar[int]
    ALLOWED_HOSTS_FIELD_NUMBER: _ClassVar[int]
    THRESHOLDS_FIELD_NUMBER: _ClassVar[int]
    SOURCE_MAP_FIELD_NUMBER: _ClassVar[int]
    header: Header
    capabilities: _containers.RepeatedCompositeFieldContainer[Capability]
    scenarios: _containers.RepeatedCompositeFieldContainer[Scenario]
    steps: _containers.RepeatedCompositeFieldContainer[Step]
    templates: _containers.RepeatedCompositeFieldContainer[Template]
    expressions: _containers.RepeatedCompositeFieldContainer[Expression]
    captures: _containers.RepeatedCompositeFieldContainer[Capture]
    metrics: _containers.RepeatedCompositeFieldContainer[MetricDef]
    data_sources: _containers.RepeatedCompositeFieldContainer[DataSource]
    hooks: _containers.RepeatedCompositeFieldContainer[Hook]
    allowed_hosts: _containers.RepeatedScalarFieldContainer[str]
    thresholds: _containers.RepeatedCompositeFieldContainer[Threshold]
    source_map: _containers.RepeatedCompositeFieldContainer[SourceMapEntry]
    def __init__(self, header: _Optional[_Union[Header, _Mapping]] = ..., capabilities: _Optional[_Iterable[_Union[Capability, _Mapping]]] = ..., scenarios: _Optional[_Iterable[_Union[Scenario, _Mapping]]] = ..., steps: _Optional[_Iterable[_Union[Step, _Mapping]]] = ..., templates: _Optional[_Iterable[_Union[Template, _Mapping]]] = ..., expressions: _Optional[_Iterable[_Union[Expression, _Mapping]]] = ..., captures: _Optional[_Iterable[_Union[Capture, _Mapping]]] = ..., metrics: _Optional[_Iterable[_Union[MetricDef, _Mapping]]] = ..., data_sources: _Optional[_Iterable[_Union[DataSource, _Mapping]]] = ..., hooks: _Optional[_Iterable[_Union[Hook, _Mapping]]] = ..., allowed_hosts: _Optional[_Iterable[str]] = ..., thresholds: _Optional[_Iterable[_Union[Threshold, _Mapping]]] = ..., source_map: _Optional[_Iterable[_Union[SourceMapEntry, _Mapping]]] = ...) -> None: ...

class Header(_message.Message):
    __slots__ = ("contract_version", "name", "content_digest", "seed", "hard_end_offset_nano", "hard_end_unix_nano")
    CONTRACT_VERSION_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    CONTENT_DIGEST_FIELD_NUMBER: _ClassVar[int]
    SEED_FIELD_NUMBER: _ClassVar[int]
    HARD_END_OFFSET_NANO_FIELD_NUMBER: _ClassVar[int]
    HARD_END_UNIX_NANO_FIELD_NUMBER: _ClassVar[int]
    contract_version: str
    name: str
    content_digest: bytes
    seed: int
    hard_end_offset_nano: int
    hard_end_unix_nano: int
    def __init__(self, contract_version: _Optional[str] = ..., name: _Optional[str] = ..., content_digest: _Optional[bytes] = ..., seed: _Optional[int] = ..., hard_end_offset_nano: _Optional[int] = ..., hard_end_unix_nano: _Optional[int] = ...) -> None: ...

class Capability(_message.Message):
    __slots__ = ("adapter", "min_contract_version", "operation_kinds", "image_digest", "options")
    class OptionsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    ADAPTER_FIELD_NUMBER: _ClassVar[int]
    MIN_CONTRACT_VERSION_FIELD_NUMBER: _ClassVar[int]
    OPERATION_KINDS_FIELD_NUMBER: _ClassVar[int]
    IMAGE_DIGEST_FIELD_NUMBER: _ClassVar[int]
    OPTIONS_FIELD_NUMBER: _ClassVar[int]
    adapter: str
    min_contract_version: str
    operation_kinds: _containers.RepeatedScalarFieldContainer[str]
    image_digest: str
    options: _containers.ScalarMap[str, str]
    def __init__(self, adapter: _Optional[str] = ..., min_contract_version: _Optional[str] = ..., operation_kinds: _Optional[_Iterable[str]] = ..., image_digest: _Optional[str] = ..., options: _Optional[_Mapping[str, str]] = ...) -> None: ...

class Scenario(_message.Message):
    __slots__ = ("entry_step_index", "workload_model", "overload_policy", "variable_slot_count", "in_flight_ceiling", "phases")
    ENTRY_STEP_INDEX_FIELD_NUMBER: _ClassVar[int]
    WORKLOAD_MODEL_FIELD_NUMBER: _ClassVar[int]
    OVERLOAD_POLICY_FIELD_NUMBER: _ClassVar[int]
    VARIABLE_SLOT_COUNT_FIELD_NUMBER: _ClassVar[int]
    IN_FLIGHT_CEILING_FIELD_NUMBER: _ClassVar[int]
    PHASES_FIELD_NUMBER: _ClassVar[int]
    entry_step_index: int
    workload_model: str
    overload_policy: OverloadPolicy
    variable_slot_count: int
    in_flight_ceiling: int
    phases: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, entry_step_index: _Optional[int] = ..., workload_model: _Optional[str] = ..., overload_policy: _Optional[_Union[OverloadPolicy, str]] = ..., variable_slot_count: _Optional[int] = ..., in_flight_ceiling: _Optional[int] = ..., phases: _Optional[_Iterable[str]] = ...) -> None: ...

class Step(_message.Message):
    __slots__ = ("opcode", "capability_index", "kind", "template_index", "capture_indexes", "timeout_nano", "metric_index", "key_expression_index", "handle_slot", "expression_index", "target_step_index", "loop_bound", "body_start_index", "body_end_index", "fail_on_branch_failure", "failure_class")
    OPCODE_FIELD_NUMBER: _ClassVar[int]
    CAPABILITY_INDEX_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    TEMPLATE_INDEX_FIELD_NUMBER: _ClassVar[int]
    CAPTURE_INDEXES_FIELD_NUMBER: _ClassVar[int]
    TIMEOUT_NANO_FIELD_NUMBER: _ClassVar[int]
    METRIC_INDEX_FIELD_NUMBER: _ClassVar[int]
    KEY_EXPRESSION_INDEX_FIELD_NUMBER: _ClassVar[int]
    HANDLE_SLOT_FIELD_NUMBER: _ClassVar[int]
    EXPRESSION_INDEX_FIELD_NUMBER: _ClassVar[int]
    TARGET_STEP_INDEX_FIELD_NUMBER: _ClassVar[int]
    LOOP_BOUND_FIELD_NUMBER: _ClassVar[int]
    BODY_START_INDEX_FIELD_NUMBER: _ClassVar[int]
    BODY_END_INDEX_FIELD_NUMBER: _ClassVar[int]
    FAIL_ON_BRANCH_FAILURE_FIELD_NUMBER: _ClassVar[int]
    FAILURE_CLASS_FIELD_NUMBER: _ClassVar[int]
    opcode: Opcode
    capability_index: int
    kind: str
    template_index: int
    capture_indexes: _containers.RepeatedScalarFieldContainer[int]
    timeout_nano: int
    metric_index: int
    key_expression_index: int
    handle_slot: int
    expression_index: int
    target_step_index: int
    loop_bound: int
    body_start_index: int
    body_end_index: int
    fail_on_branch_failure: bool
    failure_class: int
    def __init__(self, opcode: _Optional[_Union[Opcode, str]] = ..., capability_index: _Optional[int] = ..., kind: _Optional[str] = ..., template_index: _Optional[int] = ..., capture_indexes: _Optional[_Iterable[int]] = ..., timeout_nano: _Optional[int] = ..., metric_index: _Optional[int] = ..., key_expression_index: _Optional[int] = ..., handle_slot: _Optional[int] = ..., expression_index: _Optional[int] = ..., target_step_index: _Optional[int] = ..., loop_bound: _Optional[int] = ..., body_start_index: _Optional[int] = ..., body_end_index: _Optional[int] = ..., fail_on_branch_failure: _Optional[bool] = ..., failure_class: _Optional[int] = ...) -> None: ...

class Template(_message.Message):
    __slots__ = ("segments",)
    SEGMENTS_FIELD_NUMBER: _ClassVar[int]
    segments: _containers.RepeatedCompositeFieldContainer[TemplateSegment]
    def __init__(self, segments: _Optional[_Iterable[_Union[TemplateSegment, _Mapping]]] = ...) -> None: ...

class TemplateSegment(_message.Message):
    __slots__ = ("literal", "slot", "secret", "json_escape")
    LITERAL_FIELD_NUMBER: _ClassVar[int]
    SLOT_FIELD_NUMBER: _ClassVar[int]
    SECRET_FIELD_NUMBER: _ClassVar[int]
    JSON_ESCAPE_FIELD_NUMBER: _ClassVar[int]
    literal: bytes
    slot: int
    secret: str
    json_escape: bool
    def __init__(self, literal: _Optional[bytes] = ..., slot: _Optional[int] = ..., secret: _Optional[str] = ..., json_escape: _Optional[bool] = ...) -> None: ...

class Expression(_message.Message):
    __slots__ = ("cel", "result_type")
    CEL_FIELD_NUMBER: _ClassVar[int]
    RESULT_TYPE_FIELD_NUMBER: _ClassVar[int]
    cel: str
    result_type: str
    def __init__(self, cel: _Optional[str] = ..., result_type: _Optional[str] = ...) -> None: ...

class Capture(_message.Message):
    __slots__ = ("source", "rule", "target_slot")
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    RULE_FIELD_NUMBER: _ClassVar[int]
    TARGET_SLOT_FIELD_NUMBER: _ClassVar[int]
    source: CaptureSource
    rule: str
    target_slot: int
    def __init__(self, source: _Optional[_Union[CaptureSource, str]] = ..., rule: _Optional[str] = ..., target_slot: _Optional[int] = ...) -> None: ...

class MetricDef(_message.Message):
    __slots__ = ("scenario", "step", "measure")
    SCENARIO_FIELD_NUMBER: _ClassVar[int]
    STEP_FIELD_NUMBER: _ClassVar[int]
    MEASURE_FIELD_NUMBER: _ClassVar[int]
    scenario: str
    step: str
    measure: Measure
    def __init__(self, scenario: _Optional[str] = ..., step: _Optional[str] = ..., measure: _Optional[_Union[Measure, str]] = ...) -> None: ...

class DataSource(_message.Message):
    __slots__ = ("location", "format", "selection_mode", "partition_rule")
    LOCATION_FIELD_NUMBER: _ClassVar[int]
    FORMAT_FIELD_NUMBER: _ClassVar[int]
    SELECTION_MODE_FIELD_NUMBER: _ClassVar[int]
    PARTITION_RULE_FIELD_NUMBER: _ClassVar[int]
    location: str
    format: DataFormat
    selection_mode: SelectionMode
    partition_rule: PartitionRule
    def __init__(self, location: _Optional[str] = ..., format: _Optional[_Union[DataFormat, str]] = ..., selection_mode: _Optional[_Union[SelectionMode, str]] = ..., partition_rule: _Optional[_Union[PartitionRule, str]] = ...) -> None: ...

class Hook(_message.Message):
    __slots__ = ("phase", "command")
    PHASE_FIELD_NUMBER: _ClassVar[int]
    COMMAND_FIELD_NUMBER: _ClassVar[int]
    phase: HookPhase
    command: str
    def __init__(self, phase: _Optional[_Union[HookPhase, str]] = ..., command: _Optional[str] = ...) -> None: ...

class Threshold(_message.Message):
    __slots__ = ("metric_index", "statistic", "comparison", "limit", "window", "abort_on_fail", "abort_grace_nano", "slo")
    METRIC_INDEX_FIELD_NUMBER: _ClassVar[int]
    STATISTIC_FIELD_NUMBER: _ClassVar[int]
    COMPARISON_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    WINDOW_FIELD_NUMBER: _ClassVar[int]
    ABORT_ON_FAIL_FIELD_NUMBER: _ClassVar[int]
    ABORT_GRACE_NANO_FIELD_NUMBER: _ClassVar[int]
    SLO_FIELD_NUMBER: _ClassVar[int]
    metric_index: int
    statistic: Statistic
    comparison: Comparison
    limit: float
    window: str
    abort_on_fail: bool
    abort_grace_nano: int
    slo: str
    def __init__(self, metric_index: _Optional[int] = ..., statistic: _Optional[_Union[Statistic, str]] = ..., comparison: _Optional[_Union[Comparison, str]] = ..., limit: _Optional[float] = ..., window: _Optional[str] = ..., abort_on_fail: _Optional[bool] = ..., abort_grace_nano: _Optional[int] = ..., slo: _Optional[str] = ...) -> None: ...

class SourceMapEntry(_message.Message):
    __slots__ = ("step_index", "file", "line", "column")
    STEP_INDEX_FIELD_NUMBER: _ClassVar[int]
    FILE_FIELD_NUMBER: _ClassVar[int]
    LINE_FIELD_NUMBER: _ClassVar[int]
    COLUMN_FIELD_NUMBER: _ClassVar[int]
    step_index: int
    file: str
    line: int
    column: int
    def __init__(self, step_index: _Optional[int] = ..., file: _Optional[str] = ..., line: _Optional[int] = ..., column: _Optional[int] = ...) -> None: ...
