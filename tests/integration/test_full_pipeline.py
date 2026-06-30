"""Integration test: full processing pipeline end-to-end.

Exercises the complete path:
  SimulatorEngine → SonarPublisher → MQTT → SonarSubscriber → IngestionService
  → ProcessingService → TimeSeriesStore (in-memory fake)

Measures p95 latency under 10 devices × 10 pps load and verifies it stays
below 500ms per Requirement 4.3.

Requirements: 4.3, 14.2

Skip conditions:
- Docker is not available or not running
- Mosquitto image cannot be pulled
"""

from __future__ import annotations

import asyncio
import os
import shutil
import socket
import subprocess
import tempfile
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Sequence

import numpy as np
import pytest

from src.ingestion.service import IngestionService
from src.processing.service import DerivedMetrics, ProcessingService
from src.simulator.config import SimulatorConfig, SonarType as ConfigSonarType
from src.simulator.engine import SimulatorEngine
from src.simulator.mqtt_bridge import SimulatorMQTTBridge
from src.telemetry.serialization import SonarFrame, TelemetrySerializer
from src.transport.mqtt_client import MQTTConfig, SonarPublisher, SonarSubscriber


# --------------------------------------------------------------------------
# Helpers: Docker management
# --------------------------------------------------------------------------


def _docker_available() -> bool:
    """Check if Docker is available and running."""
    docker_path = shutil.which("docker")
    if docker_path is None:
        return False
    try:
        result = subprocess.run(
            ["docker", "info"],
            capture_output=True,
            timeout=10,
        )
        return result.returncode == 0
    except (subprocess.TimeoutExpired, OSError):
        return False


def _find_free_port() -> int:
    """Find a free TCP port on localhost."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_for_port(host: str, port: int, timeout: float = 15.0) -> bool:
    """Wait until a TCP port is accepting connections."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return True
        except (ConnectionRefusedError, OSError):
            time.sleep(0.2)
    return False


# --------------------------------------------------------------------------
# In-memory fake TimeSeriesStore (satisfies the Protocol)
# --------------------------------------------------------------------------


class FakeTimeSeriesStore:
    """In-memory store that records all writes for assertion.

    Tracks per-write timestamps for latency measurement.
    """

    def __init__(self) -> None:
        self.metrics_written: list[DerivedMetrics] = []
        self.write_timestamps: list[float] = []
        self._available = True

    async def write(self, metrics: DerivedMetrics) -> None:
        """Record a single metrics write."""
        self.metrics_written.append(metrics)
        self.write_timestamps.append(time.perf_counter())

    async def write_batch(self, metrics: list[DerivedMetrics]) -> None:
        """Record a batch metrics write."""
        now = time.perf_counter()
        for m in metrics:
            self.metrics_written.append(m)
            self.write_timestamps.append(now)

    @property
    def is_available(self) -> bool:
        """Always available for testing."""
        return self._available


# --------------------------------------------------------------------------
# Latency tracker — records per-frame pipeline latency
# --------------------------------------------------------------------------


class LatencyTracker:
    """Tracks end-to-end pipeline latency per frame.

    Records the timestamp when a frame is generated (publish time) and when
    it completes processing (store write time), then computes p95 latency.
    """

    def __init__(self) -> None:
        self.publish_times: dict[str, list[float]] = defaultdict(list)
        self.process_times: list[float] = []
        self._frame_count = 0

    def record_publish(self, device_id: str) -> None:
        """Record when a frame is published."""
        self.publish_times[device_id].append(time.perf_counter())

    def record_processed(self) -> None:
        """Record when a frame finishes processing."""
        self.process_times.append(time.perf_counter())
        self._frame_count += 1

    @property
    def frame_count(self) -> int:
        return self._frame_count


# --------------------------------------------------------------------------
# Instrumented processing service that tracks latency
# --------------------------------------------------------------------------


class InstrumentedProcessingService(ProcessingService):
    """Processing service that calls a callback after each frame is processed."""

    def __init__(
        self,
        store: FakeTimeSeriesStore,
        on_processed: callable | None = None,
        buffer_limit: int = 10000,
    ) -> None:
        super().__init__(store=store, buffer_limit=buffer_limit)
        self._on_processed = on_processed

    async def process_frame(self, frame: SonarFrame) -> DerivedMetrics:
        """Process frame and notify callback."""
        result = await super().process_frame(frame)
        if self._on_processed is not None:
            self._on_processed()
        return result


# --------------------------------------------------------------------------
# Fixtures
# --------------------------------------------------------------------------

# Skip all tests in this module if Docker is unavailable
pytestmark = pytest.mark.skipif(
    not _docker_available(),
    reason="Docker is not available or not running",
)


@pytest.fixture(scope="module")
def mosquitto_broker():
    """Start a Mosquitto container without authentication for pipeline testing.

    Yields (host, port) tuple. Cleans up the container after tests.
    """
    port = _find_free_port()
    container_name = f"nanot-test-pipeline-{port}"

    # Create minimal config for anonymous access
    config_dir = tempfile.mkdtemp(prefix="mosquitto_pipeline_")
    config_path = os.path.join(config_dir, "mosquitto.conf")
    with open(config_path, "w") as f:
        f.write("listener 1883 0.0.0.0\n")
        f.write("allow_anonymous true\n")
        f.write("log_type error\n")
        # Increase max inflight messages for high throughput
        f.write("max_inflight_messages 0\n")
        f.write("max_queued_messages 10000\n")

    try:
        result = subprocess.run(
            [
                "docker", "run", "-d",
                "--name", container_name,
                "-p", f"127.0.0.1:{port}:1883",
                "-v", f"{config_path}:/mosquitto/config/mosquitto.conf:ro",
                "eclipse-mosquitto:2",
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        if result.returncode != 0:
            pytest.skip(f"Failed to start Mosquitto container: {result.stderr}")

        if not _wait_for_port("127.0.0.1", port, timeout=15.0):
            subprocess.run(
                ["docker", "rm", "-f", container_name],
                capture_output=True,
                timeout=10,
            )
            pytest.skip("Mosquitto container did not become ready in time")

        yield ("127.0.0.1", port)

    finally:
        subprocess.run(
            ["docker", "rm", "-f", container_name],
            capture_output=True,
            timeout=10,
        )
        shutil.rmtree(config_dir, ignore_errors=True)


# --------------------------------------------------------------------------
# Integration Tests: Full Processing Pipeline
# --------------------------------------------------------------------------


class TestFullProcessingPipeline:
    """Test end-to-end pipeline: frames → MQTT → ingestion → processing → store.

    Validates: Requirements 4.3, 14.2
    """

    @pytest.mark.asyncio
    async def test_pipeline_processes_frames_end_to_end(self, mosquitto_broker):
        """Frames generated by the simulator flow through the entire pipeline
        and arrive at the time-series store with correct metadata."""
        host, port = mosquitto_broker

        mqtt_config = MQTTConfig(broker_host=host, broker_port=port)

        # Set up components
        store = FakeTimeSeriesStore()
        processing = ProcessingService(store=store)
        publisher = SonarPublisher(mqtt_config)
        subscriber = SonarSubscriber(mqtt_config, topic_pattern="sonar/telemetry/+")
        ingestion = IngestionService(subscriber=subscriber, processor=processing)

        try:
            await publisher.connect()
            await subscriber.connect()
            await asyncio.sleep(0.5)

            # Create a simulator with 3 FLS devices at 10 pps
            configs = [
                SimulatorConfig(
                    device_id=f"pipeline-dev-{i:02d}",
                    sonar_type=ConfigSonarType.FLS,
                    ping_rate_hz=10.0,
                    range_m=50.0,
                    gain=0.7,
                    beam_count=4,
                )
                for i in range(3)
            ]

            bridge = SimulatorMQTTBridge(publisher)
            engine = SimulatorEngine(configs, on_frame=bridge.on_frame)

            # Start the engine for a short burst
            await engine.start()

            # Run ingestion in parallel, collecting frames for ~1 second
            frames_target = 20  # Expect ~30 frames (3 devices × 10 pps × 1s)
            frames_collected = 0

            async def run_ingestion():
                nonlocal frames_collected
                async for topic, payload in subscriber.messages():
                    await ingestion.handle_message(topic, payload)
                    frames_collected += 1
                    if frames_collected >= frames_target:
                        break

            await asyncio.wait_for(run_ingestion(), timeout=10.0)
            await engine.stop()

            # Verify frames reached the store
            assert len(store.metrics_written) >= frames_target
            # Verify we got frames from all 3 devices
            device_ids = {m.device_id for m in store.metrics_written}
            assert len(device_ids) == 3
            for i in range(3):
                assert f"pipeline-dev-{i:02d}" in device_ids

            # Verify metrics have valid values
            for m in store.metrics_written:
                assert m.mean_intensity >= 0.0
                assert m.ping_count > 0

        finally:
            await engine.stop()
            await publisher.disconnect()
            await subscriber.disconnect()

    @pytest.mark.asyncio
    async def test_pipeline_handles_multiple_device_types(self, mosquitto_broker):
        """The pipeline correctly processes both MSIS and FLS frames."""
        host, port = mosquitto_broker

        mqtt_config = MQTTConfig(broker_host=host, broker_port=port)

        store = FakeTimeSeriesStore()
        processing = ProcessingService(store=store)
        publisher = SonarPublisher(mqtt_config)
        subscriber = SonarSubscriber(mqtt_config, topic_pattern="sonar/telemetry/+")
        ingestion = IngestionService(subscriber=subscriber, processor=processing)

        try:
            await publisher.connect()
            await subscriber.connect()
            await asyncio.sleep(0.5)

            # Manually publish one FLS and one MSIS frame
            from src.simulator.ping_generator import FLSPingGenerator, MSISPingGenerator

            fls_config = SimulatorConfig(
                device_id="mixed-fls-01",
                sonar_type=ConfigSonarType.FLS,
                ping_rate_hz=10.0,
                range_m=40.0,
                gain=0.6,
                beam_count=8,
            )
            msis_config = SimulatorConfig(
                device_id="mixed-msis-01",
                sonar_type=ConfigSonarType.MSIS,
                ping_rate_hz=10.0,
                range_m=60.0,
                gain=0.8,
                angular_steps=4,
            )

            fls_gen = FLSPingGenerator(fls_config, samples_per_beam=16, rng_seed=42)
            msis_gen = MSISPingGenerator(msis_config, samples_per_beam=16, rng_seed=42)

            fls_frame = fls_gen.ping()
            msis_frame = msis_gen.generate_full_rotation()

            # Publish both
            fls_payload = TelemetrySerializer.serialize(fls_frame)
            msis_payload = TelemetrySerializer.serialize(msis_frame)

            await publisher.publish("mixed-fls-01", fls_payload)
            await publisher.publish("mixed-msis-01", msis_payload)

            # Consume both messages
            consumed = 0

            async def consume_messages():
                nonlocal consumed
                async for topic, payload in subscriber.messages():
                    await ingestion.handle_message(topic, payload)
                    consumed += 1
                    if consumed >= 2:
                        break

            await asyncio.wait_for(consume_messages(), timeout=5.0)

            # Verify both frames were processed
            assert len(store.metrics_written) == 2
            device_ids = {m.device_id for m in store.metrics_written}
            assert "mixed-fls-01" in device_ids
            assert "mixed-msis-01" in device_ids

        finally:
            await publisher.disconnect()
            await subscriber.disconnect()

    @pytest.mark.asyncio
    async def test_p95_latency_under_load(self, mosquitto_broker):
        """Measure p95 processing latency under 10 devices × 10 pps load.

        The pipeline must achieve < 500ms p95 latency per Requirement 4.3.
        We generate frames from 10 devices at 10 pps for ~2 seconds and
        measure the time from frame publication to store write completion.

        Validates: Requirement 4.3
        """
        host, port = mosquitto_broker

        mqtt_config = MQTTConfig(broker_host=host, broker_port=port)

        # Track publish times per frame for latency calculation
        publish_times: list[float] = []
        process_complete_times: list[float] = []
        frames_processed_event = asyncio.Event()
        target_frames = 100  # 10 devices × 10 pps × 1s = 100 frames minimum

        store = FakeTimeSeriesStore()

        # Custom processing service that records completion times
        class LatencyTrackingProcessor(ProcessingService):
            async def process_frame(self, frame: SonarFrame) -> DerivedMetrics:
                result = await super().process_frame(frame)
                process_complete_times.append(time.perf_counter())
                if len(process_complete_times) >= target_frames:
                    frames_processed_event.set()
                return result

        processing = LatencyTrackingProcessor(store=store)
        publisher = SonarPublisher(mqtt_config)
        subscriber = SonarSubscriber(mqtt_config, topic_pattern="sonar/telemetry/+")
        ingestion = IngestionService(subscriber=subscriber, processor=processing)

        try:
            await publisher.connect()
            await subscriber.connect()
            await asyncio.sleep(0.5)

            # Create 10 FLS devices at 10 pps
            configs = [
                SimulatorConfig(
                    device_id=f"latency-dev-{i:02d}",
                    sonar_type=ConfigSonarType.FLS,
                    ping_rate_hz=10.0,
                    range_m=50.0,
                    gain=0.7,
                    beam_count=4,
                )
                for i in range(10)
            ]

            # Use bridge's on_frame to also record publish times
            original_bridge = SimulatorMQTTBridge(publisher)

            def tracking_on_frame(frame: SonarFrame) -> None:
                publish_times.append(time.perf_counter())
                original_bridge.on_frame(frame)

            engine = SimulatorEngine(configs, on_frame=tracking_on_frame)

            # Start the pipeline
            await engine.start()

            # Run ingestion consuming messages until we have enough
            async def run_ingestion():
                async for topic, payload in subscriber.messages():
                    await ingestion.handle_message(topic, payload)
                    if frames_processed_event.is_set():
                        break

            # Wait for target frames to be processed (timeout at 15s)
            await asyncio.wait_for(run_ingestion(), timeout=15.0)
            await engine.stop()

            # Calculate per-frame latencies
            # Match publish_times[i] with process_complete_times[i]
            # (frames are processed in the order they arrive)
            num_measured = min(len(publish_times), len(process_complete_times))
            assert num_measured >= target_frames, (
                f"Only processed {num_measured} frames, expected >= {target_frames}"
            )

            latencies = [
                process_complete_times[i] - publish_times[i]
                for i in range(num_measured)
            ]

            # Calculate p95 latency
            p95_latency = float(np.percentile(latencies, 95))

            # Log the results for diagnostics
            p50_latency = float(np.percentile(latencies, 50))
            p99_latency = float(np.percentile(latencies, 99))
            mean_latency = float(np.mean(latencies))
            max_latency = float(np.max(latencies))

            print(f"\n--- Pipeline Latency Results ---")
            print(f"  Frames measured: {num_measured}")
            print(f"  Mean latency:    {mean_latency * 1000:.2f} ms")
            print(f"  P50 latency:     {p50_latency * 1000:.2f} ms")
            print(f"  P95 latency:     {p95_latency * 1000:.2f} ms")
            print(f"  P99 latency:     {p99_latency * 1000:.2f} ms")
            print(f"  Max latency:     {max_latency * 1000:.2f} ms")
            print(f"  Target:          < 500.00 ms (p95)")
            print(f"--- End ---\n")

            # Assert p95 < 500ms (Requirement 4.3)
            assert p95_latency < 0.5, (
                f"P95 latency {p95_latency * 1000:.2f} ms exceeds 500ms target"
            )

        finally:
            await engine.stop()
            await publisher.disconnect()
            await subscriber.disconnect()

    @pytest.mark.asyncio
    async def test_pipeline_continues_after_processing_error(self, mosquitto_broker):
        """The pipeline continues processing subsequent frames even when one
        frame fails during processing (Requirement 4.4)."""
        host, port = mosquitto_broker

        mqtt_config = MQTTConfig(broker_host=host, broker_port=port)

        store = FakeTimeSeriesStore()
        processing = ProcessingService(store=store)
        publisher = SonarPublisher(mqtt_config)
        subscriber = SonarSubscriber(mqtt_config, topic_pattern="sonar/telemetry/+")
        ingestion = IngestionService(subscriber=subscriber, processor=processing)

        try:
            await publisher.connect()
            await subscriber.connect()
            await asyncio.sleep(0.5)

            from src.simulator.ping_generator import FLSPingGenerator

            # Publish a valid frame, then a corrupted one, then another valid frame
            config = SimulatorConfig(
                device_id="error-test-dev",
                sonar_type=ConfigSonarType.FLS,
                ping_rate_hz=10.0,
                range_m=50.0,
                gain=0.7,
                beam_count=4,
            )
            gen = FLSPingGenerator(config, samples_per_beam=8, rng_seed=42)

            # Valid frame 1
            frame1 = gen.ping()
            payload1 = TelemetrySerializer.serialize(frame1)
            await publisher.publish("error-test-dev", payload1)

            # Invalid payload (will cause deserialization error in ingestion)
            await publisher.publish("error-test-dev", b"corrupted-data-not-protobuf")

            # Valid frame 2
            frame2 = gen.ping()
            payload2 = TelemetrySerializer.serialize(frame2)
            await publisher.publish("error-test-dev", payload2)

            # Consume all 3 messages
            consumed = 0

            async def consume_messages():
                nonlocal consumed
                async for topic, payload in subscriber.messages():
                    await ingestion.handle_message(topic, payload)
                    consumed += 1
                    if consumed >= 3:
                        break

            await asyncio.wait_for(consume_messages(), timeout=10.0)

            # Only 2 valid frames should have been processed
            assert len(store.metrics_written) == 2
            assert all(m.device_id == "error-test-dev" for m in store.metrics_written)

        finally:
            await publisher.disconnect()
            await subscriber.disconnect()

    @pytest.mark.asyncio
    async def test_pipeline_buffers_when_store_unavailable(self, mosquitto_broker):
        """When the store is unavailable, processing buffers metrics and
        flushes them when the store becomes available (Requirement 4.5)."""
        host, port = mosquitto_broker

        mqtt_config = MQTTConfig(broker_host=host, broker_port=port)

        store = FakeTimeSeriesStore()
        # Make store unavailable initially
        store._available = False
        processing = ProcessingService(store=store, buffer_limit=100)
        publisher = SonarPublisher(mqtt_config)
        subscriber = SonarSubscriber(mqtt_config, topic_pattern="sonar/telemetry/+")
        ingestion = IngestionService(subscriber=subscriber, processor=processing)

        try:
            await publisher.connect()
            await subscriber.connect()
            await asyncio.sleep(0.5)

            from src.simulator.ping_generator import FLSPingGenerator

            config = SimulatorConfig(
                device_id="buffer-test-dev",
                sonar_type=ConfigSonarType.FLS,
                ping_rate_hz=10.0,
                range_m=50.0,
                gain=0.7,
                beam_count=4,
            )
            gen = FLSPingGenerator(config, samples_per_beam=8, rng_seed=42)

            # Publish 5 frames while store is unavailable
            for _ in range(5):
                frame = gen.ping()
                payload = TelemetrySerializer.serialize(frame)
                await publisher.publish("buffer-test-dev", payload)

            # Consume all 5 messages
            consumed = 0

            async def consume_unavailable():
                nonlocal consumed
                async for topic, payload in subscriber.messages():
                    await ingestion.handle_message(topic, payload)
                    consumed += 1
                    if consumed >= 5:
                        break

            await asyncio.wait_for(consume_unavailable(), timeout=10.0)

            # Nothing should be written to store (it's unavailable)
            assert len(store.metrics_written) == 0
            # But processing should have buffered them
            assert len(processing._buffer) == 5

            # Now make store available and process one more frame to trigger flush
            store._available = True
            frame = gen.ping()
            payload = TelemetrySerializer.serialize(frame)
            await publisher.publish("buffer-test-dev", payload)

            async def consume_one_more():
                async for topic, payload in subscriber.messages():
                    await ingestion.handle_message(topic, payload)
                    break

            await asyncio.wait_for(consume_one_more(), timeout=5.0)

            # Buffer should have been flushed + the new frame written
            assert len(store.metrics_written) == 6
            assert len(processing._buffer) == 0

        finally:
            await publisher.disconnect()
            await subscriber.disconnect()
