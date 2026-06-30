"""Tests for SimulatorMQTTBridge — wiring simulator to MQTT publisher.

Verifies:
- Frames are serialized and published to the correct topic
- Prometheus metrics (pings_generated, frames_assembled, publish_latency, buffer_size) are updated
- The on_frame callback integrates properly with SimulatorEngine
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from prometheus_client import REGISTRY

from src.simulator.mqtt_bridge import (
    SimulatorMQTTBridge,
    buffer_size,
    frames_assembled,
    pings_generated,
    publish_latency,
)
from src.telemetry.serialization import SonarFrame, SonarType, TelemetrySerializer
from src.transport.mqtt_client import MQTTConfig, SonarPublisher


def _make_frame(
    device_id: str = "device-001",
    sonar_type: SonarType = SonarType.FLS,
    beam_count: int = 4,
) -> SonarFrame:
    """Create a test SonarFrame."""
    return SonarFrame(
        device_id=device_id,
        timestamp_utc=datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc),
        range_m=50.0,
        gain=0.8,
        beam_count=beam_count,
        sonar_type=sonar_type,
        beam_intensities=[[0.5, 0.6] for _ in range(beam_count)],
    )


@pytest.fixture(autouse=True)
def reset_metrics():
    """Reset Prometheus metrics between tests to avoid cross-contamination."""
    # Collect metric names to reset
    collectors_to_reset = [pings_generated, frames_assembled, publish_latency, buffer_size]
    for collector in collectors_to_reset:
        # Clear all label combinations
        collector._metrics.clear()
    yield


@pytest.fixture
def mock_publisher():
    """Create a mock SonarPublisher for testing."""
    publisher = MagicMock(spec=SonarPublisher)
    publisher.connect = AsyncMock()
    publisher.disconnect = AsyncMock()
    publisher.publish = AsyncMock()
    publisher.buffered_count = 0
    publisher.is_connected = True
    return publisher


@pytest.fixture
def bridge(mock_publisher):
    """Create a SimulatorMQTTBridge with a mock publisher."""
    return SimulatorMQTTBridge(mock_publisher)


class TestSimulatorMQTTBridgeLifecycle:
    """Test bridge start/stop lifecycle."""

    async def test_start_connects_publisher(self, bridge, mock_publisher):
        """Bridge.start() should connect the MQTT publisher."""
        await bridge.start()
        mock_publisher.connect.assert_awaited_once()

    async def test_stop_disconnects_publisher(self, bridge, mock_publisher):
        """Bridge.stop() should disconnect the MQTT publisher."""
        await bridge.start()
        await bridge.stop()
        mock_publisher.disconnect.assert_awaited_once()

    async def test_publisher_property(self, bridge, mock_publisher):
        """Bridge exposes the underlying publisher."""
        assert bridge.publisher is mock_publisher


class TestOnFrameCallback:
    """Test the on_frame callback behavior."""

    async def test_on_frame_publishes_serialized_frame(self, bridge, mock_publisher):
        """on_frame should serialize the frame and publish it."""
        frame = _make_frame(device_id="sonar-fls-001")
        expected_payload = TelemetrySerializer.serialize(frame)

        bridge.on_frame(frame)

        # Allow the async task to run
        await asyncio.sleep(0.05)

        mock_publisher.publish.assert_awaited_once_with(
            "sonar-fls-001", expected_payload
        )

    async def test_on_frame_publishes_to_correct_topic(self, bridge, mock_publisher):
        """on_frame should publish using the device_id."""
        frame = _make_frame(device_id="msis-unit-42")

        bridge.on_frame(frame)
        await asyncio.sleep(0.05)

        mock_publisher.publish.assert_awaited_once()
        call_args = mock_publisher.publish.call_args
        assert call_args[0][0] == "msis-unit-42"

    async def test_on_frame_multiple_frames(self, bridge, mock_publisher):
        """on_frame should handle multiple sequential frames."""
        frames = [
            _make_frame(device_id=f"device-{i:03d}")
            for i in range(3)
        ]

        for frame in frames:
            bridge.on_frame(frame)

        await asyncio.sleep(0.1)

        assert mock_publisher.publish.await_count == 3

    async def test_on_frame_handles_publish_error(self, bridge, mock_publisher):
        """on_frame should not crash if publish raises an exception."""
        mock_publisher.publish.side_effect = Exception("broker down")
        frame = _make_frame()

        # Should not raise
        bridge.on_frame(frame)
        await asyncio.sleep(0.05)

        # The publish was attempted
        mock_publisher.publish.assert_awaited_once()


class TestPrometheusMetrics:
    """Test Prometheus metrics are updated by on_frame."""

    async def test_pings_generated_counter(self, bridge, mock_publisher):
        """pings_generated should increment by beam_count for each frame."""
        frame = _make_frame(device_id="dev-001", sonar_type=SonarType.FLS, beam_count=8)

        bridge.on_frame(frame)
        await asyncio.sleep(0.05)

        metric_value = pings_generated.labels(
            device_id="dev-001", sonar_type="fls"
        )._value.get()
        assert metric_value == 8.0

    async def test_frames_assembled_counter(self, bridge, mock_publisher):
        """frames_assembled should increment by 1 for each frame."""
        frame = _make_frame(device_id="dev-002", sonar_type=SonarType.MSIS)

        bridge.on_frame(frame)
        await asyncio.sleep(0.05)

        metric_value = frames_assembled.labels(
            device_id="dev-002", sonar_type="msis"
        )._value.get()
        assert metric_value == 1.0

    async def test_frames_assembled_increments(self, bridge, mock_publisher):
        """frames_assembled should increment with each call."""
        frame = _make_frame(device_id="dev-003", sonar_type=SonarType.FLS)

        bridge.on_frame(frame)
        bridge.on_frame(frame)
        bridge.on_frame(frame)
        await asyncio.sleep(0.05)

        metric_value = frames_assembled.labels(
            device_id="dev-003", sonar_type="fls"
        )._value.get()
        assert metric_value == 3.0

    async def test_publish_latency_observed(self, bridge, mock_publisher):
        """publish_latency should be observed after publishing."""
        frame = _make_frame(device_id="dev-004")

        bridge.on_frame(frame)
        await asyncio.sleep(0.05)

        # Check that a sample was observed (count > 0)
        metric = publish_latency.labels(device_id="dev-004")
        # Access the histogram's sample count
        assert metric._sum.get() > 0

    async def test_buffer_size_gauge(self, bridge, mock_publisher):
        """buffer_size should reflect the publisher's buffered_count."""
        mock_publisher.buffered_count = 5
        frame = _make_frame(device_id="dev-005")

        bridge.on_frame(frame)
        await asyncio.sleep(0.05)

        metric_value = buffer_size.labels(device_id="dev-005")._value.get()
        assert metric_value == 5.0

    async def test_pings_generated_per_device(self, bridge, mock_publisher):
        """pings_generated should track independently per device."""
        frame_a = _make_frame(device_id="dev-a", beam_count=4)
        frame_b = _make_frame(device_id="dev-b", beam_count=16)

        bridge.on_frame(frame_a)
        bridge.on_frame(frame_b)
        await asyncio.sleep(0.05)

        val_a = pings_generated.labels(device_id="dev-a", sonar_type="fls")._value.get()
        val_b = pings_generated.labels(device_id="dev-b", sonar_type="fls")._value.get()
        assert val_a == 4.0
        assert val_b == 16.0


class TestIntegrationWithEngine:
    """Test that the bridge callback works when passed to SimulatorEngine."""

    async def test_engine_calls_bridge_on_frame(self, mock_publisher):
        """SimulatorEngine should invoke bridge.on_frame for each generated frame."""
        from src.simulator.config import SimulatorConfig as SimConfig
        from src.simulator.config import SonarType as SimSonarType
        from src.simulator.engine import SimulatorEngine

        bridge = SimulatorMQTTBridge(mock_publisher)

        configs = [
            SimConfig(
                device_id="test-fls-001",
                sonar_type=SimSonarType.FLS,
                ping_rate_hz=50.0,
                range_m=30.0,
                gain=0.5,
                beam_count=4,
            ),
        ]

        engine = SimulatorEngine(configs, on_frame=bridge.on_frame)
        await engine.start()

        # Let the engine run briefly to generate at least one frame
        await asyncio.sleep(0.1)

        await engine.stop()

        # The publisher should have been called at least once
        assert mock_publisher.publish.await_count >= 1
