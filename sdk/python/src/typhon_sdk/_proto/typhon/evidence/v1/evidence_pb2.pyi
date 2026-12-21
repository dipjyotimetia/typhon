from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Counters(_message.Message):
    __slots__ = ("values",)
    class ValuesEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: int
        def __init__(self, key: _Optional[str] = ..., value: _Optional[int] = ...) -> None: ...
    VALUES_FIELD_NUMBER: _ClassVar[int]
    values: _containers.ScalarMap[str, int]
    def __init__(self, values: _Optional[_Mapping[str, int]] = ...) -> None: ...

class HistogramConfig(_message.Message):
    __slots__ = ("lowest_trackable_nano", "highest_trackable_nano", "significant_figures")
    LOWEST_TRACKABLE_NANO_FIELD_NUMBER: _ClassVar[int]
    HIGHEST_TRACKABLE_NANO_FIELD_NUMBER: _ClassVar[int]
    SIGNIFICANT_FIGURES_FIELD_NUMBER: _ClassVar[int]
    lowest_trackable_nano: int
    highest_trackable_nano: int
    significant_figures: int
    def __init__(self, lowest_trackable_nano: _Optional[int] = ..., highest_trackable_nano: _Optional[int] = ..., significant_figures: _Optional[int] = ...) -> None: ...

class Histogram(_message.Message):
    __slots__ = ("config", "hdr_compressed", "series_key")
    CONFIG_FIELD_NUMBER: _ClassVar[int]
    HDR_COMPRESSED_FIELD_NUMBER: _ClassVar[int]
    SERIES_KEY_FIELD_NUMBER: _ClassVar[int]
    config: HistogramConfig
    hdr_compressed: bytes
    series_key: str
    def __init__(self, config: _Optional[_Union[HistogramConfig, _Mapping]] = ..., hdr_compressed: _Optional[bytes] = ..., series_key: _Optional[str] = ...) -> None: ...

class IntervalSnapshot(_message.Message):
    __slots__ = ("start_unix_nano", "end_unix_nano", "counters", "histograms")
    START_UNIX_NANO_FIELD_NUMBER: _ClassVar[int]
    END_UNIX_NANO_FIELD_NUMBER: _ClassVar[int]
    COUNTERS_FIELD_NUMBER: _ClassVar[int]
    HISTOGRAMS_FIELD_NUMBER: _ClassVar[int]
    start_unix_nano: int
    end_unix_nano: int
    counters: Counters
    histograms: _containers.RepeatedCompositeFieldContainer[Histogram]
    def __init__(self, start_unix_nano: _Optional[int] = ..., end_unix_nano: _Optional[int] = ..., counters: _Optional[_Union[Counters, _Mapping]] = ..., histograms: _Optional[_Iterable[_Union[Histogram, _Mapping]]] = ...) -> None: ...

class JourneyOutcomes(_message.Message):
    __slots__ = ("journeys_started", "journeys_completed", "journeys_failed", "journeys_interrupted")
    JOURNEYS_STARTED_FIELD_NUMBER: _ClassVar[int]
    JOURNEYS_COMPLETED_FIELD_NUMBER: _ClassVar[int]
    JOURNEYS_FAILED_FIELD_NUMBER: _ClassVar[int]
    JOURNEYS_INTERRUPTED_FIELD_NUMBER: _ClassVar[int]
    journeys_started: int
    journeys_completed: int
    journeys_failed: int
    journeys_interrupted: int
    def __init__(self, journeys_started: _Optional[int] = ..., journeys_completed: _Optional[int] = ..., journeys_failed: _Optional[int] = ..., journeys_interrupted: _Optional[int] = ...) -> None: ...

class ValidityRecord(_message.Message):
    __slots__ = ("signal", "observed", "limit", "comparison", "passed")
    SIGNAL_FIELD_NUMBER: _ClassVar[int]
    OBSERVED_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    COMPARISON_FIELD_NUMBER: _ClassVar[int]
    PASSED_FIELD_NUMBER: _ClassVar[int]
    signal: str
    observed: float
    limit: float
    comparison: str
    passed: bool
    def __init__(self, signal: _Optional[str] = ..., observed: _Optional[float] = ..., limit: _Optional[float] = ..., comparison: _Optional[str] = ..., passed: _Optional[bool] = ...) -> None: ...

class ObjectiveRecord(_message.Message):
    __slots__ = ("threshold_id", "metric_key", "statistic", "observed", "limit", "comparison", "passed")
    THRESHOLD_ID_FIELD_NUMBER: _ClassVar[int]
    METRIC_KEY_FIELD_NUMBER: _ClassVar[int]
    STATISTIC_FIELD_NUMBER: _ClassVar[int]
    OBSERVED_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    COMPARISON_FIELD_NUMBER: _ClassVar[int]
    PASSED_FIELD_NUMBER: _ClassVar[int]
    threshold_id: int
    metric_key: str
    statistic: str
    observed: float
    limit: float
    comparison: str
    passed: bool
    def __init__(self, threshold_id: _Optional[int] = ..., metric_key: _Optional[str] = ..., statistic: _Optional[str] = ..., observed: _Optional[float] = ..., limit: _Optional[float] = ..., comparison: _Optional[str] = ..., passed: _Optional[bool] = ...) -> None: ...

class Manifest(_message.Message):
    __slots__ = ("contract_version", "run_id", "plan_content_digest", "collection_start_unix_nano", "collection_end_unix_nano", "worker_ids", "files", "bundle_digest")
    CONTRACT_VERSION_FIELD_NUMBER: _ClassVar[int]
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    PLAN_CONTENT_DIGEST_FIELD_NUMBER: _ClassVar[int]
    COLLECTION_START_UNIX_NANO_FIELD_NUMBER: _ClassVar[int]
    COLLECTION_END_UNIX_NANO_FIELD_NUMBER: _ClassVar[int]
    WORKER_IDS_FIELD_NUMBER: _ClassVar[int]
    FILES_FIELD_NUMBER: _ClassVar[int]
    BUNDLE_DIGEST_FIELD_NUMBER: _ClassVar[int]
    contract_version: str
    run_id: str
    plan_content_digest: str
    collection_start_unix_nano: int
    collection_end_unix_nano: int
    worker_ids: _containers.RepeatedScalarFieldContainer[str]
    files: _containers.RepeatedCompositeFieldContainer[BundleFile]
    bundle_digest: str
    def __init__(self, contract_version: _Optional[str] = ..., run_id: _Optional[str] = ..., plan_content_digest: _Optional[str] = ..., collection_start_unix_nano: _Optional[int] = ..., collection_end_unix_nano: _Optional[int] = ..., worker_ids: _Optional[_Iterable[str]] = ..., files: _Optional[_Iterable[_Union[BundleFile, _Mapping]]] = ..., bundle_digest: _Optional[str] = ...) -> None: ...

class BundleFile(_message.Message):
    __slots__ = ("path", "media_type", "content_digest", "size_bytes")
    PATH_FIELD_NUMBER: _ClassVar[int]
    MEDIA_TYPE_FIELD_NUMBER: _ClassVar[int]
    CONTENT_DIGEST_FIELD_NUMBER: _ClassVar[int]
    SIZE_BYTES_FIELD_NUMBER: _ClassVar[int]
    path: str
    media_type: str
    content_digest: str
    size_bytes: int
    def __init__(self, path: _Optional[str] = ..., media_type: _Optional[str] = ..., content_digest: _Optional[str] = ..., size_bytes: _Optional[int] = ...) -> None: ...
