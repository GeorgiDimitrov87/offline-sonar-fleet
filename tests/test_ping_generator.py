"""Unit tests for MSIS ping generator and frame assembler."""

import pytest
from datetime import timezone

from src.simulator.config import SimulatorConfig, SonarType as ConfigSonarType
from src.simulator.ping_generator import MSISPingGenerator, DEFAULT_SAMPLES_PER_BEAM
from src.telemetry.serialization import SonarFrame, SonarType


class TestMSISPingGenerator:
    """Tests for MSISPingGenerator."""

    def _make_msis_config(
        self, angular_steps: int = 36, device_id: str = "msis-001"
    ) -> SimulatorConfig:
        return SimulatorConfig(
            device_id=device_id,
            sonar_type=ConfigSonarType.MSIS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=0.5,
            angular_steps=angular_steps,
        )

    def test_generate_ping_returns_correct_length(self):
        config = self._make_msis_config()
        gen = MSISPingGenerator(config, rng_seed=42)
        beam = gen.generate_ping()
        assert len(beam) == DEFAULT_SAMPLES_PER_BEAM

    def test_generate_ping_custom_samples(self):
        config = self._make_msis_config()
        gen = MSISPingGenerator(config, samples_per_beam=64, rng_seed=42)
        beam = gen.generate_ping()
        assert len(beam) == 64

    def test_generate_ping_intensities_in_range(self):
        config = self._make_msis_config()
        gen = MSISPingGenerator(config, rng_seed=42)
        beam = gen.generate_ping()
        assert all(0.0 <= v <= 1.0 for v in beam)

    def test_add_ping_advances_step(self):
        config = self._make_msis_config(angular_steps=10)
        gen = MSISPingGenerator(config, rng_seed=42)
        assert gen.current_step == 0
        gen.add_ping()
        assert gen.current_step == 1

    def test_is_rotation_complete_false_initially(self):
        config = self._make_msis_config(angular_steps=10)
        gen = MSISPingGenerator(config, rng_seed=42)
        assert not gen.is_rotation_complete

    def test_is_rotation_complete_after_all_steps(self):
        config = self._make_msis_config(angular_steps=5)
        gen = MSISPingGenerator(config, rng_seed=42)
        for _ in range(5):
            gen.add_ping()
        assert gen.is_rotation_complete

    def test_assemble_frame_raises_if_incomplete(self):
        config = self._make_msis_config(angular_steps=10)
        gen = MSISPingGenerator(config, rng_seed=42)
        gen.add_ping()  # Only 1 of 10
        with pytest.raises(ValueError, match="Rotation incomplete"):
            gen.assemble_frame()

    def test_assemble_frame_produces_correct_beam_count(self):
        config = self._make_msis_config(angular_steps=36)
        gen = MSISPingGenerator(config, rng_seed=42)
        for _ in range(36):
            gen.add_ping()
        frame = gen.assemble_frame()
        assert frame.beam_count == 36
        assert len(frame.beam_intensities) == 36

    def test_assemble_frame_metadata(self):
        config = self._make_msis_config(angular_steps=10, device_id="test-dev-001")
        gen = MSISPingGenerator(config, rng_seed=42)
        for _ in range(10):
            gen.add_ping()
        frame = gen.assemble_frame()

        assert frame.device_id == "test-dev-001"
        assert frame.range_m == 50.0
        assert frame.gain == 0.5
        assert frame.sonar_type == SonarType.MSIS
        assert frame.beam_count == 10
        assert frame.timestamp_utc.tzinfo == timezone.utc

    def test_assemble_frame_resets_state(self):
        config = self._make_msis_config(angular_steps=5)
        gen = MSISPingGenerator(config, rng_seed=42)
        for _ in range(5):
            gen.add_ping()
        gen.assemble_frame()
        # After assembly, state should be reset
        assert gen.current_step == 0
        assert not gen.is_rotation_complete

    def test_generate_full_rotation_produces_frame(self):
        config = self._make_msis_config(angular_steps=20)
        gen = MSISPingGenerator(config, rng_seed=42)
        frame = gen.generate_full_rotation()
        assert isinstance(frame, SonarFrame)
        assert frame.beam_count == 20
        assert len(frame.beam_intensities) == 20

    def test_generate_full_rotation_all_beams_correct_length(self):
        config = self._make_msis_config(angular_steps=10)
        gen = MSISPingGenerator(config, samples_per_beam=32, rng_seed=42)
        frame = gen.generate_full_rotation()
        for beam in frame.beam_intensities:
            assert len(beam) == 32

    def test_multiple_rotations_independent(self):
        """Two consecutive rotations produce independent frames."""
        config = self._make_msis_config(angular_steps=5)
        gen = MSISPingGenerator(config, rng_seed=42)

        frame1 = gen.generate_full_rotation()
        frame2 = gen.generate_full_rotation()

        assert frame1.beam_count == 5
        assert frame2.beam_count == 5
        # Both should have valid timestamps
        assert frame1.timestamp_utc is not None
        assert frame2.timestamp_utc is not None

    def test_beam_count_equals_angular_steps(self):
        """For MSIS, beam_count in the frame equals angular_steps."""
        config = self._make_msis_config(angular_steps=360)
        gen = MSISPingGenerator(config, rng_seed=42)
        frame = gen.generate_full_rotation()
        assert frame.beam_count == config.angular_steps
        assert len(frame.beam_intensities) == config.angular_steps

    def test_deterministic_with_seed(self):
        """Same seed produces same beam data."""
        config = self._make_msis_config(angular_steps=3)
        gen1 = MSISPingGenerator(config, rng_seed=123)
        gen2 = MSISPingGenerator(config, rng_seed=123)

        frame1 = gen1.generate_full_rotation()
        frame2 = gen2.generate_full_rotation()

        assert frame1.beam_intensities == frame2.beam_intensities
