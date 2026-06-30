"""Unit tests for simulator and serialization — Week 1 integration coverage.

Tests specific scenarios from task 1.13:
- MSIS config with 360 steps produces frame with 360 beams
- FLS config with 64 beams produces frame with 64 beams
- Invalid configs (ping_rate=0, gain=2.0, angular_steps=-1) raise with correct parameter name
- Serialization with known payload and edge cases (empty beams, max values)

Requirements: 1.1, 1.2, 1.5, 2.1, 2.2, 14.1
"""

import math
from datetime import datetime, timezone

import pytest

from src.simulator.config import (
    ConfigurationError,
    SimulatorConfig,
    SonarType as ConfigSonarType,
    validate_config,
)
from src.simulator.ping_generator import FLSPingGenerator, MSISPingGenerator
from src.telemetry.serialization import (
    DeserializationError,
    SonarFrame,
    SonarType,
    TelemetrySerializer,
)


class TestMSIS360Steps:
    """Test MSIS config with 360 angular steps produces frame with 360 beams.

    Validates: Requirement 1.1 — MSIS generates one Ping per angular step and
    assembles a complete SonarFrame after a full 360-degree rotation.
    """

    def test_msis_360_steps_produces_360_beams(self):
        """Full 360-step rotation produces a frame with exactly 360 beams."""
        config = SimulatorConfig(
            device_id="msis-360",
            sonar_type=ConfigSonarType.MSIS,
            ping_rate_hz=10.0,
            range_m=75.0,
            gain=0.6,
            angular_steps=360,
        )
        gen = MSISPingGenerator(config, samples_per_beam=32, rng_seed=42)
        frame = gen.generate_full_rotation()

        assert frame.beam_count == 360
        assert len(frame.beam_intensities) == 360
        assert frame.sonar_type == SonarType.MSIS

    def test_msis_360_steps_each_beam_has_correct_samples(self):
        """Each of the 360 beams contains the configured number of samples."""
        config = SimulatorConfig(
            device_id="msis-360-samples",
            sonar_type=ConfigSonarType.MSIS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=0.5,
            angular_steps=360,
        )
        gen = MSISPingGenerator(config, samples_per_beam=64, rng_seed=7)
        frame = gen.generate_full_rotation()

        for beam in frame.beam_intensities:
            assert len(beam) == 64

    def test_msis_360_steps_metadata_correct(self):
        """Frame metadata matches the configuration used."""
        config = SimulatorConfig(
            device_id="msis-meta-360",
            sonar_type=ConfigSonarType.MSIS,
            ping_rate_hz=25.0,
            range_m=100.0,
            gain=0.8,
            angular_steps=360,
        )
        gen = MSISPingGenerator(config, rng_seed=99)
        frame = gen.generate_full_rotation()

        assert frame.device_id == "msis-meta-360"
        assert frame.range_m == 100.0
        assert frame.gain == 0.8
        assert frame.timestamp_utc.tzinfo == timezone.utc


class TestFLS64Beams:
    """Test FLS config with 64 beams produces frame with 64 beams.

    Validates: Requirement 1.2 — FLS generates one SonarFrame per acquisition
    cycle containing the configured number of beams.
    """

    def test_fls_64_beams_produces_64_beams(self):
        """FLS ping with 64 beams produces a frame with exactly 64 beams."""
        config = SimulatorConfig(
            device_id="fls-64",
            sonar_type=ConfigSonarType.FLS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=0.7,
            beam_count=64,
        )
        gen = FLSPingGenerator(config, samples_per_beam=128, rng_seed=42)
        frame = gen.ping()

        assert frame.beam_count == 64
        assert len(frame.beam_intensities) == 64
        assert frame.sonar_type == SonarType.FLS

    def test_fls_64_beams_each_beam_has_correct_samples(self):
        """Each of the 64 beams contains the configured number of samples."""
        config = SimulatorConfig(
            device_id="fls-64-samples",
            sonar_type=ConfigSonarType.FLS,
            ping_rate_hz=15.0,
            range_m=30.0,
            gain=0.5,
            beam_count=64,
        )
        gen = FLSPingGenerator(config, samples_per_beam=256, rng_seed=13)
        frame = gen.ping()

        for beam in frame.beam_intensities:
            assert len(beam) == 256

    def test_fls_64_beams_metadata_correct(self):
        """Frame metadata matches the FLS configuration used."""
        config = SimulatorConfig(
            device_id="fls-meta-64",
            sonar_type=ConfigSonarType.FLS,
            ping_rate_hz=30.0,
            range_m=80.0,
            gain=0.9,
            beam_count=64,
        )
        gen = FLSPingGenerator(config, rng_seed=55)
        frame = gen.ping()

        assert frame.device_id == "fls-meta-64"
        assert frame.range_m == 80.0
        assert frame.gain == 0.9
        assert frame.timestamp_utc.tzinfo == timezone.utc


class TestInvalidConfigs:
    """Test invalid configs raise ConfigurationError with correct parameter name.

    Validates: Requirement 1.5 — Invalid simulation configuration parameters are
    rejected with a descriptive error identifying the invalid parameter.
    """

    def test_ping_rate_zero_raises_with_parameter_name(self):
        """ping_rate_hz=0 is rejected, error identifies 'ping_rate_hz'."""
        config = SimulatorConfig(
            device_id="bad-rate",
            sonar_type=ConfigSonarType.FLS,
            ping_rate_hz=0,
            range_m=50.0,
            gain=0.5,
            beam_count=32,
        )
        with pytest.raises(ConfigurationError) as exc_info:
            validate_config(config)

        assert exc_info.value.parameter == "ping_rate_hz"
        assert "ping_rate_hz" in str(exc_info.value)

    def test_gain_two_raises_with_parameter_name(self):
        """gain=2.0 is rejected, error identifies 'gain'."""
        config = SimulatorConfig(
            device_id="bad-gain",
            sonar_type=ConfigSonarType.FLS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=2.0,
            beam_count=32,
        )
        with pytest.raises(ConfigurationError) as exc_info:
            validate_config(config)

        assert exc_info.value.parameter == "gain"
        assert "gain" in str(exc_info.value)

    def test_angular_steps_negative_one_raises_with_parameter_name(self):
        """angular_steps=-1 is rejected for MSIS, error identifies 'angular_steps'."""
        config = SimulatorConfig(
            device_id="bad-steps",
            sonar_type=ConfigSonarType.MSIS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=0.5,
            angular_steps=-1,
        )
        with pytest.raises(ConfigurationError) as exc_info:
            validate_config(config)

        assert exc_info.value.parameter == "angular_steps"
        assert "angular_steps" in str(exc_info.value)

    def test_invalid_config_not_clamped(self):
        """Invalid parameters are never clamped — the entire config is rejected."""
        config = SimulatorConfig(
            device_id="no-clamp",
            sonar_type=ConfigSonarType.FLS,
            ping_rate_hz=0,
            range_m=50.0,
            gain=2.0,  # Also invalid, but ping_rate checked first
            beam_count=32,
        )
        with pytest.raises(ConfigurationError):
            validate_config(config)


class TestSerializationKnownPayload:
    """Test serialization with known payload and edge cases.

    Validates: Requirements 2.1, 2.2 — Serialization/deserialization interop.
    """

    def test_known_fls_frame_round_trip(self):
        """A known FLS frame serializes and deserializes to equivalent values."""
        frame = SonarFrame(
            device_id="fls-known-001",
            timestamp_utc=datetime(2024, 6, 15, 12, 30, 45, 123456, tzinfo=timezone.utc),
            range_m=42.5,
            gain=0.75,
            beam_count=3,
            sonar_type=SonarType.FLS,
            beam_intensities=[
                [0.0, 0.25, 0.5, 0.75, 1.0],
                [0.1, 0.2, 0.3, 0.4, 0.5],
                [1.0, 0.9, 0.8, 0.7, 0.6],
            ],
        )
        data = TelemetrySerializer.serialize(frame)
        result = TelemetrySerializer.deserialize(data)

        assert result.device_id == "fls-known-001"
        assert result.timestamp_utc == frame.timestamp_utc
        assert result.sonar_type == SonarType.FLS
        assert result.beam_count == 3
        assert len(result.beam_intensities) == 3
        # Check intensities survive round-trip (float32 precision)
        for orig_beam, deser_beam in zip(frame.beam_intensities, result.beam_intensities):
            assert len(deser_beam) == len(orig_beam)
            for o, d in zip(orig_beam, deser_beam):
                assert math.isclose(o, d, rel_tol=1e-6)

    def test_empty_beams_serialization(self):
        """Frame with zero beams (empty beam_intensities) round-trips correctly."""
        frame = SonarFrame(
            device_id="empty-beams-device",
            timestamp_utc=datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
            range_m=10.0,
            gain=0.0,
            beam_count=0,
            sonar_type=SonarType.FLS,
            beam_intensities=[],
        )
        data = TelemetrySerializer.serialize(frame)
        result = TelemetrySerializer.deserialize(data)

        assert result.device_id == "empty-beams-device"
        assert result.beam_count == 0
        assert result.beam_intensities == []
        assert result.gain == 0.0

    def test_max_gain_value_serialization(self):
        """Frame with gain=1.0 (maximum) round-trips correctly."""
        frame = SonarFrame(
            device_id="max-gain",
            timestamp_utc=datetime(2024, 12, 31, 23, 59, 59, tzinfo=timezone.utc),
            range_m=200.0,
            gain=1.0,
            beam_count=1,
            sonar_type=SonarType.MSIS,
            beam_intensities=[[1.0, 1.0, 1.0]],
        )
        data = TelemetrySerializer.serialize(frame)
        result = TelemetrySerializer.deserialize(data)

        assert math.isclose(result.gain, 1.0, rel_tol=1e-6)
        assert math.isclose(result.range_m, 200.0, rel_tol=1e-6)

    def test_max_intensity_values_serialization(self):
        """Frame with maximum intensity values (1.0) round-trips correctly."""
        frame = SonarFrame(
            device_id="max-intensity",
            timestamp_utc=datetime(2024, 6, 1, 0, 0, 0, tzinfo=timezone.utc),
            range_m=50.0,
            gain=0.5,
            beam_count=2,
            sonar_type=SonarType.FLS,
            beam_intensities=[[1.0, 1.0, 1.0, 1.0], [1.0, 1.0, 1.0, 1.0]],
        )
        data = TelemetrySerializer.serialize(frame)
        result = TelemetrySerializer.deserialize(data)

        for beam in result.beam_intensities:
            for value in beam:
                assert math.isclose(value, 1.0, rel_tol=1e-6)

    def test_zero_intensity_values_serialization(self):
        """Frame with zero intensity values round-trips correctly."""
        frame = SonarFrame(
            device_id="zero-intensity",
            timestamp_utc=datetime(2024, 6, 1, 0, 0, 0, tzinfo=timezone.utc),
            range_m=25.0,
            gain=0.3,
            beam_count=2,
            sonar_type=SonarType.FLS,
            beam_intensities=[[0.0, 0.0, 0.0], [0.0, 0.0, 0.0]],
        )
        data = TelemetrySerializer.serialize(frame)
        result = TelemetrySerializer.deserialize(data)

        for beam in result.beam_intensities:
            for value in beam:
                assert value == 0.0

    def test_large_beam_count_serialization(self):
        """Frame with a large number of beams (256) serializes correctly."""
        beams = [[0.5] * 10 for _ in range(256)]
        frame = SonarFrame(
            device_id="large-frame",
            timestamp_utc=datetime(2024, 6, 1, 12, 0, 0, tzinfo=timezone.utc),
            range_m=150.0,
            gain=0.4,
            beam_count=256,
            sonar_type=SonarType.FLS,
            beam_intensities=beams,
        )
        data = TelemetrySerializer.serialize(frame)
        result = TelemetrySerializer.deserialize(data)

        assert result.beam_count == 256
        assert len(result.beam_intensities) == 256

    def test_serialized_bytes_are_non_empty(self):
        """Serialization always produces non-empty bytes."""
        frame = SonarFrame(
            device_id="non-empty-check",
            timestamp_utc=datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
            range_m=10.0,
            gain=0.5,
            beam_count=1,
            sonar_type=SonarType.FLS,
            beam_intensities=[[0.5]],
        )
        data = TelemetrySerializer.serialize(frame)
        assert isinstance(data, bytes)
        assert len(data) > 0

    def test_deserialization_of_corrupted_data_raises(self):
        """Corrupted bytes raise DeserializationError."""
        with pytest.raises(DeserializationError) as exc_info:
            TelemetrySerializer.deserialize(
                b"\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01",
                topic="sonar/telemetry/corrupt-device",
                device_id="corrupt-device",
            )
        err = exc_info.value
        assert err.topic == "sonar/telemetry/corrupt-device"
