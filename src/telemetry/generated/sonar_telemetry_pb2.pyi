import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class SonarType(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    SONAR_TYPE_UNSPECIFIED: _ClassVar[SonarType]
    SONAR_TYPE_MSIS: _ClassVar[SonarType]
    SONAR_TYPE_FLS: _ClassVar[SonarType]
SONAR_TYPE_UNSPECIFIED: SonarType
SONAR_TYPE_MSIS: SonarType
SONAR_TYPE_FLS: SonarType

class SonarFrame(_message.Message):
    __slots__ = ("device_id", "acquisition_time", "sonar_type", "range_m", "gain", "beam_count", "beams", "angular_step")
    DEVICE_ID_FIELD_NUMBER: _ClassVar[int]
    ACQUISITION_TIME_FIELD_NUMBER: _ClassVar[int]
    SONAR_TYPE_FIELD_NUMBER: _ClassVar[int]
    RANGE_M_FIELD_NUMBER: _ClassVar[int]
    GAIN_FIELD_NUMBER: _ClassVar[int]
    BEAM_COUNT_FIELD_NUMBER: _ClassVar[int]
    BEAMS_FIELD_NUMBER: _ClassVar[int]
    ANGULAR_STEP_FIELD_NUMBER: _ClassVar[int]
    device_id: str
    acquisition_time: _timestamp_pb2.Timestamp
    sonar_type: SonarType
    range_m: float
    gain: float
    beam_count: int
    beams: _containers.RepeatedCompositeFieldContainer[BeamData]
    angular_step: int
    def __init__(self, device_id: _Optional[str] = ..., acquisition_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., sonar_type: _Optional[_Union[SonarType, str]] = ..., range_m: _Optional[float] = ..., gain: _Optional[float] = ..., beam_count: _Optional[int] = ..., beams: _Optional[_Iterable[_Union[BeamData, _Mapping]]] = ..., angular_step: _Optional[int] = ...) -> None: ...

class BeamData(_message.Message):
    __slots__ = ("beam_index", "bearing_deg", "intensities")
    BEAM_INDEX_FIELD_NUMBER: _ClassVar[int]
    BEARING_DEG_FIELD_NUMBER: _ClassVar[int]
    INTENSITIES_FIELD_NUMBER: _ClassVar[int]
    beam_index: int
    bearing_deg: float
    intensities: _containers.RepeatedScalarFieldContainer[float]
    def __init__(self, beam_index: _Optional[int] = ..., bearing_deg: _Optional[float] = ..., intensities: _Optional[_Iterable[float]] = ...) -> None: ...

class TelemetryEnvelope(_message.Message):
    __slots__ = ("topic", "publish_timestamp_ms", "frame")
    TOPIC_FIELD_NUMBER: _ClassVar[int]
    PUBLISH_TIMESTAMP_MS_FIELD_NUMBER: _ClassVar[int]
    FRAME_FIELD_NUMBER: _ClassVar[int]
    topic: str
    publish_timestamp_ms: int
    frame: SonarFrame
    def __init__(self, topic: _Optional[str] = ..., publish_timestamp_ms: _Optional[int] = ..., frame: _Optional[_Union[SonarFrame, _Mapping]] = ...) -> None: ...
