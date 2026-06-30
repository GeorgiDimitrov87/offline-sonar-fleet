"""Unit tests for TelemetrySerializer — protobuf round-trip serialization."""

import math
from datetime import datetime, timezone

import pytest

from src.telemetry.serialization import (
    DeserializationError,
    SonarFrame,
    SonarType,
    TelemetrySerializer,
)


class TestSerializeDeserializeRoundTrip:
    """Tests that serialize followed by deserialize produces equivalent frames."""

    def test_fls_frame_round_trip(self):
        """FLS frame serializes and deserializes back correctly."""
        frame = SonarFrame(
            device_id="fls-device-01",
            timestamp_utc=datetime(2024, 6, 15, 12, 0, 0, tzinfo=timezone.utc),
            range_m=50.0,
            gain=0.75,
            beam_count=3,
            sonar_type=SonarType.FLS,
            beam_intensities=[[0.1, 0.2], [0.3, 0.4], [0.5, 0.6]],
        )
        data = TelemetrySerializer.serialize(frame)
        result = TelemetrySerializer.deserialize(data)

        assert result.device_id == frame.device_id
        assert result.timestamp_utc == frame.timestamp_utc
        assert result.sonar_type == frame.sonar_type
        assert result.beam_count == frame.beam_count
        assert len(result.beam_intensities) == len(frame.beam_intensities)

    def test_msis_frame_round_trip(self):
        """MSIS frame serializes and deserializes back correctly."""
        frame = SonarFrame(
            device_id="msis-device-01",
            timestamp_utc=datetime(2024, 3, 20, 8, 15, 30, 500000, tzinfo=timezone.utc),
            range_m=100.0,
            gain=0.5,
            beam_count=4,
            sonar_type=SonarType.MSIS,
            beam_intensities=[[1.0, 2.0], [3.0, 4.0], [5.0, 6.0], [7.0, 8.0]],
        )
        data = TelemetrySerializer.serialize(frame)
        result = TelemetrySerializer.deserialize(data)

        assert result.device_id == frame.device_id
        assert result.timestamp_utc == frame.timestamp_utc
        assert result.sonar_type == SonarType.MSIS
        assert result.beam_count == 4
        assert len(result.beam_intensities) == 4

    def test_empty_beams_round_trip(self):
        """Frame with no beams round-trips correctly."""
        frame = SonarFrame(
            device_id="empty-device",
            timestamp_utc=datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
            range_m=10.0,
            gain=0.0,
            beam_count=0,
            sonar_type=SonarType.FLS,
            beam_intensities=[],
        )
        data = TelemetrySerializer.serialize(frame)
        result = TelemetrySerializer.deserialize(data)

        assert result.device_id == "empty-device"
        assert result.beam_intensities == []
        assert result.beam_count == 0

    def test_float_precision_within_tolerance(self):
        """Float values survive round-trip within float32 precision."""
        frame = SonarFrame(
            device_id="precision-test",
            timestamp_utc=datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
            range_m=123.456,
            gain=0.123456789,
            beam_count=1,
            sonar_type=SonarType.FLS,
            beam_intensities=[[0.123456789, 0.987654321]],
        )
        data = TelemetrySerializer.serialize(frame)
        result = TelemetrySerializer.deserialize(data)

        # Protobuf uses float32, so we expect small precision loss
        assert math.isclose(result.range_m, frame.range_m, rel_tol=1e-6)
        assert math.isclose(result.gain, frame.gain, rel_tol=1e-6)
        for orig, deser in zip(
            frame.beam_intensities[0], result.beam_intensities[0]
        ):
            assert math.isclose(orig, deser, rel_tol=1e-6)

    def test_timestamp_microsecond_preserved(self):
        """Timestamp microseconds survive the round-trip."""
        frame = SonarFrame(
            device_id="ts-test",
            timestamp_utc=datetime(2024, 7, 4, 14, 30, 45, 123456, tzinfo=timezone.utc),
            range_m=25.0,
            gain=0.5,
            beam_count=1,
            sonar_type=SonarType.MSIS,
            beam_intensities=[[1.0]],
        )
        data = TelemetrySerializer.serialize(frame)
        result = TelemetrySerializer.deserialize(data)

        assert result.timestamp_utc == frame.timestamp_utc


class TestDeserializationErrors:
    """Tests for DeserializationError on invalid input."""

    def test_invalid_bytes_raises_error(self):
        """Random bytes that are not valid protobuf raise DeserializationError."""
        with pytest.raises(DeserializationError) as exc_info:
            TelemetrySerializer.deserialize(
                b"this is not valid protobuf data at all!",
                topic="sonar/telemetry/device-x",
                device_id="device-x",
            )
        err = exc_info.value
        assert err.topic == "sonar/telemetry/device-x"
        assert err.device_id == "device-x"
        assert "protobuf decode failed" in err.reason

    def test_empty_bytes_raises_missing_device_id(self):
        """Empty bytes decode to a default protobuf message missing device_id."""
        with pytest.raises(DeserializationError) as exc_info:
            TelemetrySerializer.deserialize(b"", topic="sonar/telemetry/unknown")
        err = exc_info.value
        assert "device_id" in err.reason
        assert err.topic == "sonar/telemetry/unknown"

    def test_missing_acquisition_time_raises_error(self):
        """Protobuf with device_id but no acquisition_time raises error."""
        from src.telemetry.generated import SonarFrame as PbSonarFrame

        pb = PbSonarFrame()
        pb.device_id = "no-time-device"
        data = pb.SerializeToString()

        with pytest.raises(DeserializationError) as exc_info:
            TelemetrySerializer.deserialize(data, topic="test/topic")
        err = exc_info.value
        assert "acquisition_time" in err.reason
        assert err.device_id == "no-time-device"

    def test_unspecified_sonar_type_raises_error(self):
        """Protobuf with SONAR_TYPE_UNSPECIFIED raises DeserializationError."""
        from google.protobuf.timestamp_pb2 import Timestamp

        from src.telemetry.generated import (
            SONAR_TYPE_UNSPECIFIED,
            SonarFrame as PbSonarFrame,
        )

        pb = PbSonarFrame()
        pb.device_id = "bad-type-device"
        ts = Timestamp()
        ts.FromDatetime(datetime(2024, 1, 1, tzinfo=timezone.utc))
        pb.acquisition_time.CopyFrom(ts)
        pb.sonar_type = SONAR_TYPE_UNSPECIFIED
        data = pb.SerializeToString()

        with pytest.raises(DeserializationError) as exc_info:
            TelemetrySerializer.deserialize(data, topic="test/topic")
        err = exc_info.value
        assert "sonar_type" in err.reason
        assert err.device_id == "bad-type-device"

    def test_error_includes_context(self):
        """DeserializationError preserves topic and device_id from caller."""
        with pytest.raises(DeserializationError) as exc_info:
            TelemetrySerializer.deserialize(
                b"\xff\xff\xff\xff",
                topic="sonar/telemetry/device-99",
                device_id="device-99",
            )
        err = exc_info.value
        assert err.topic == "sonar/telemetry/device-99"
        assert err.device_id == "device-99"


class TestSerializeOutput:
    """Tests for the serialize method output format."""

    def test_serialize_returns_bytes(self):
        """Serialize always returns a bytes object."""
        frame = SonarFrame(
            device_id="bytes-check",
            timestamp_utc=datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
            range_m=10.0,
            gain=0.5,
            beam_count=1,
            sonar_type=SonarType.FLS,
            beam_intensities=[[1.0]],
        )
        result = TelemetrySerializer.serialize(frame)
        assert isinstance(result, bytes)
        assert len(result) > 0

    def test_serialize_produces_valid_protobuf(self):
        """Serialized bytes can be parsed by the raw protobuf class."""
        from src.telemetry.generated import SonarFrame as PbSonarFrame

        frame = SonarFrame(
            device_id="proto-valid",
            timestamp_utc=datetime(2024, 6, 1, 0, 0, 0, tzinfo=timezone.utc),
            range_m=75.0,
            gain=0.9,
            beam_count=2,
            sonar_type=SonarType.MSIS,
            beam_intensities=[[1.0, 2.0], [3.0, 4.0]],
        )
        data = TelemetrySerializer.serialize(frame)

        # Parse with raw protobuf — should not raise
        pb = PbSonarFrame()
        pb.ParseFromString(data)
        assert pb.device_id == "proto-valid"
        assert pb.beam_count == 2
        assert len(pb.beams) == 2
