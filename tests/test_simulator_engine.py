"""Unit tests for the simulator engine."""

import asyncio

import pytest

from src.simulator.config import (
    ConfigurationError,
    SimulatorConfig,
    SonarType,
)
from src.simulator.engine import DeviceSimulation, SimulatorEngine
from src.telemetry.serialization import SonarFrame


def _make_fls_config(device_id: str = "fls-001", ping_rate_hz: float = 10.0) -> SimulatorConfig:
    """Helper to create a valid FLS config."""
    return SimulatorConfig(
        device_id=device_id,
        sonar_type=SonarType.FLS,
        ping_rate_hz=ping_rate_hz,
        range_m=50.0,
        gain=0.5,
        beam_count=8,
    )


def _make_msis_config(device_id: str = "msis-001", ping_rate_hz: float = 10.0) -> SimulatorConfig:
    """Helper to create a valid MSIS config."""
    return SimulatorConfig(
        device_id=device_id,
        sonar_type=SonarType.MSIS,
        ping_rate_hz=ping_rate_hz,
        range_m=50.0,
        gain=0.5,
        angular_steps=4,
    )


class TestDeviceSimulation:
    """Tests for DeviceSimulation."""

    def test_create_with_valid_config(self):
        config = _make_fls_config()
        device = DeviceSimulation(config=config)
        assert device.config == config
        assert device.is_running is False

    def test_create_with_invalid_config_raises(self):
        config = SimulatorConfig(
            device_id="bad",
            sonar_type=SonarType.FLS,
            ping_rate_hz=0.0,  # invalid
            range_m=50.0,
            gain=0.5,
            beam_count=8,
        )
        with pytest.raises(ConfigurationError):
            DeviceSimulation(config=config)

    @pytest.mark.asyncio
    async def test_run_produces_frames(self):
        config = _make_fls_config(ping_rate_hz=50.0)
        device = DeviceSimulation(config=config)
        frames: list[SonarFrame] = []

        async def collect_frames():
            await device.run(on_frame=frames.append)

        task = asyncio.create_task(collect_frames())
        # Let it run for a short time
        await asyncio.sleep(0.15)
        device.stop()
        await task

        assert len(frames) > 0
        assert device.is_running is False

    @pytest.mark.asyncio
    async def test_fls_frame_has_correct_beam_count(self):
        config = _make_fls_config(ping_rate_hz=50.0)
        device = DeviceSimulation(config=config)
        frames: list[SonarFrame] = []

        task = asyncio.create_task(device.run(on_frame=frames.append))
        await asyncio.sleep(0.1)
        device.stop()
        await task

        assert len(frames) > 0
        for frame in frames:
            assert frame.beam_count == 8
            assert len(frame.beam_intensities) == 8

    @pytest.mark.asyncio
    async def test_msis_frame_has_correct_beam_count(self):
        config = _make_msis_config(ping_rate_hz=50.0)
        device = DeviceSimulation(config=config)
        frames: list[SonarFrame] = []

        task = asyncio.create_task(device.run(on_frame=frames.append))
        await asyncio.sleep(0.3)
        device.stop()
        await task

        assert len(frames) > 0
        for frame in frames:
            assert frame.beam_count == 4
            assert len(frame.beam_intensities) == 4

    @pytest.mark.asyncio
    async def test_stop_is_idempotent(self):
        config = _make_fls_config(ping_rate_hz=50.0)
        device = DeviceSimulation(config=config)
        # Stop without starting should not raise
        device.stop()
        device.stop()


class TestSimulatorEngine:
    """Tests for SimulatorEngine."""

    def test_create_with_valid_configs(self):
        configs = [_make_fls_config(f"dev-{i}") for i in range(5)]
        engine = SimulatorEngine(configs)
        assert engine.get_device_count() == 0  # Not started yet
        assert engine.is_running is False

    def test_create_empty_configs_raises(self):
        with pytest.raises(ConfigurationError) as exc_info:
            SimulatorEngine([])
        assert exc_info.value.parameter == "device_count"

    def test_create_too_many_configs_raises(self):
        configs = [_make_fls_config(f"dev-{i}") for i in range(101)]
        with pytest.raises(ConfigurationError) as exc_info:
            SimulatorEngine(configs)
        assert exc_info.value.parameter == "device_count"

    def test_create_with_invalid_config_raises(self):
        configs = [
            _make_fls_config("good-device"),
            SimulatorConfig(
                device_id="bad",
                sonar_type=SonarType.FLS,
                ping_rate_hz=0.0,  # invalid
                range_m=50.0,
                gain=0.5,
                beam_count=8,
            ),
        ]
        with pytest.raises(ConfigurationError):
            SimulatorEngine(configs)

    @pytest.mark.asyncio
    async def test_start_and_stop(self):
        configs = [_make_fls_config(f"dev-{i}", ping_rate_hz=50.0) for i in range(3)]
        engine = SimulatorEngine(configs)

        await engine.start()
        assert engine.is_running is True
        assert engine.get_device_count() == 3

        await engine.stop()
        assert engine.is_running is False
        assert engine.get_device_count() == 0

    @pytest.mark.asyncio
    async def test_start_produces_frames(self):
        configs = [_make_fls_config("dev-0", ping_rate_hz=50.0)]
        frames: list[SonarFrame] = []
        engine = SimulatorEngine(configs, on_frame=frames.append)

        await engine.start()
        await asyncio.sleep(0.15)
        await engine.stop()

        assert len(frames) > 0
        assert all(f.device_id == "dev-0" for f in frames)

    @pytest.mark.asyncio
    async def test_multiple_devices_produce_frames(self):
        configs = [
            _make_fls_config("fls-a", ping_rate_hz=50.0),
            _make_fls_config("fls-b", ping_rate_hz=50.0),
        ]
        frames: list[SonarFrame] = []
        engine = SimulatorEngine(configs, on_frame=frames.append)

        await engine.start()
        await asyncio.sleep(0.15)
        await engine.stop()

        device_ids = {f.device_id for f in frames}
        assert "fls-a" in device_ids
        assert "fls-b" in device_ids

    @pytest.mark.asyncio
    async def test_start_already_running_raises(self):
        configs = [_make_fls_config("dev-0", ping_rate_hz=10.0)]
        engine = SimulatorEngine(configs)

        await engine.start()
        with pytest.raises(RuntimeError):
            await engine.start()
        await engine.stop()

    @pytest.mark.asyncio
    async def test_stop_when_not_running_is_noop(self):
        configs = [_make_fls_config("dev-0")]
        engine = SimulatorEngine(configs)
        await engine.stop()  # Should not raise

    @pytest.mark.asyncio
    async def test_rate_limiting_fls(self):
        """Verify FLS device emits at approximately the configured rate ±10%."""
        ping_rate = 20.0
        configs = [_make_fls_config("dev-0", ping_rate_hz=ping_rate)]
        frames: list[SonarFrame] = []
        engine = SimulatorEngine(configs, on_frame=frames.append)

        await engine.start()
        duration = 0.5
        await asyncio.sleep(duration)
        await engine.stop()

        # Expected frames = ping_rate * duration = 20 * 0.5 = 10
        expected = ping_rate * duration
        tolerance = expected * 0.10
        assert abs(len(frames) - expected) <= tolerance + 1  # +1 for timing granularity

    @pytest.mark.asyncio
    async def test_max_devices(self):
        """Verify engine supports 100 concurrent devices."""
        configs = [_make_fls_config(f"dev-{i}", ping_rate_hz=1.0) for i in range(100)]
        engine = SimulatorEngine(configs)

        await engine.start()
        assert engine.get_device_count() == 100
        await engine.stop()
