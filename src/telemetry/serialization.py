"""Telemetry serialization — protobuf round-trip for SonarFrame.

Provides TelemetrySerializer for converting between domain SonarFrame
objects and protobuf binary wire format. Handles graceful error reporting
with topic/device context on deserialization failures.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum

from google.protobuf.message import DecodeError
from google.protobuf.timestamp_pb2 import Timestamp

from src.telemetry.generated import (
    BeamData as PbBeamData,
    SonarFrame as PbSonarFrame,
    SONAR_TYPE_FLS,
    SONAR_TYPE_MSIS,
    SONAR_TYPE_UNSPECIFIED,
)


class SonarType(Enum):
    """Sonar device type."""

    MSIS = "msis"
    FLS = "fls"


_SONAR_TYPE_TO_PB = {
    SonarType.MSIS: SONAR_TYPE_MSIS,
    SonarType.FLS: SONAR_TYPE_FLS,
}

_PB_TO_SONAR_TYPE = {
    SONAR_TYPE_MSIS: SonarType.MSIS,
    SONAR_TYPE_FLS: SonarType.FLS,
    SONAR_TYPE_UNSPECIFIED: None,
}


@dataclass(frozen=True)
class SonarFrame:
    """Assembled sonar frame with metadata."""

    device_id: str
    timestamp_utc: datetime
    range_m: float
    gain: float
    beam_count: int
    sonar_type: SonarType
    beam_intensities: list[list[float]] = field(default_factory=list)


class DeserializationError(Exception):
    """Raised when telemetry bytes cannot be decoded.

    Includes transport context (topic, device_id) when available.
    """

    def __init__(
        self,
        reason: str,
        topic: str = "",
        device_id: str | None = None,
    ) -> None:
        self.reason = reason
        self.topic = topic
        self.device_id = device_id
        super().__init__(
            f"DeserializationError(topic={topic!r}, device_id={device_id!r}): {reason}"
        )


class TelemetrySerializer:
    """Serializes/deserializes SonarFrame to/from protobuf bytes."""

    @staticmethod
    def serialize(frame: SonarFrame) -> bytes:
        """Serialize a SonarFrame to protobuf binary format."""
        pb_frame = PbSonarFrame()
        pb_frame.device_id = frame.device_id

        # Convert datetime to protobuf Timestamp
        ts = Timestamp()
        ts.FromDatetime(frame.timestamp_utc)
        pb_frame.acquisition_time.CopyFrom(ts)

        pb_frame.sonar_type = _SONAR_TYPE_TO_PB[frame.sonar_type]
        pb_frame.range_m = frame.range_m
        pb_frame.gain = frame.gain
        pb_frame.beam_count = frame.beam_count

        # Add beam data
        for beam_index, intensities in enumerate(frame.beam_intensities):
            beam = PbBeamData()
            beam.beam_index = beam_index
            beam.bearing_deg = (
                (360.0 / len(frame.beam_intensities)) * beam_index
                if frame.beam_intensities
                else 0.0
            )
            beam.intensities.extend(intensities)
            pb_frame.beams.append(beam)

        return pb_frame.SerializeToString()

    @staticmethod
    def deserialize(
        data: bytes,
        topic: str = "",
        device_id: str | None = None,
    ) -> SonarFrame:
        """Deserialize protobuf bytes to a SonarFrame.

        Raises DeserializationError on invalid data, including topic and
        device_id context when available.
        """
        if not isinstance(data, bytes):
            raise DeserializationError(
                reason="expected bytes input",
                topic=topic,
                device_id=device_id,
            )

        pb_frame = PbSonarFrame()
        try:
            pb_frame.ParseFromString(data)
        except DecodeError as exc:
            raise DeserializationError(
                reason=f"protobuf decode failed: {exc}",
                topic=topic,
                device_id=device_id,
            ) from exc

        # Validate required fields
        if not pb_frame.device_id:
            raise DeserializationError(
                reason="missing required field: device_id",
                topic=topic,
                device_id=device_id,
            )

        # Extract device_id for error context going forward
        resolved_device_id = pb_frame.device_id or device_id

        # Convert protobuf Timestamp to datetime
        if pb_frame.HasField("acquisition_time"):
            timestamp_utc = pb_frame.acquisition_time.ToDatetime(tzinfo=timezone.utc)
        else:
            raise DeserializationError(
                reason="missing required field: acquisition_time",
                topic=topic,
                device_id=resolved_device_id,
            )

        # Map protobuf enum to domain enum
        pb_sonar_type = pb_frame.sonar_type
        sonar_type = _PB_TO_SONAR_TYPE.get(pb_sonar_type)
        if sonar_type is None:
            raise DeserializationError(
                reason=f"invalid or unspecified sonar_type: {pb_sonar_type}",
                topic=topic,
                device_id=resolved_device_id,
            )

        # Extract beam intensities
        beam_intensities: list[list[float]] = []
        for beam in pb_frame.beams:
            beam_intensities.append(list(beam.intensities))

        return SonarFrame(
            device_id=pb_frame.device_id,
            timestamp_utc=timestamp_utc,
            range_m=pb_frame.range_m,
            gain=pb_frame.gain,
            beam_count=pb_frame.beam_count,
            sonar_type=sonar_type,
            beam_intensities=beam_intensities,
        )
