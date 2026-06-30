"""Integration test: chaos recovery timing validation.

Validates:
- Broker recovery < 60s after restoration (Requirement 8.3, 8.4)
- Rescheduled processing service resumes correctly (Requirement 8.5)

This test exercises the recovery timing assertions from a local test-automation
perspective using Docker containers, complementing the cluster-level chaos tests
in tests/chaos/.

Requirements: 8.3, 8.4, 8.5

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
from datetime import datetime, timezone

import pytest

from src.ingestion.service import IngestionService
from src.processing.service import DerivedMetrics, ProcessingService
from src.simulator.config import SimulatorConfig, SonarType as ConfigSonarType
from src.simulator.engine import SimulatorEngine
from src.simulator.mqtt_bridge import SimulatorMQTTBridge
from src.telemetry.serialization import SonarFrame, SonarType, TelemetrySerializer
from src.transport.mqtt_client import MQTTConfig, SonarPublisher, SonarSubscriber


# --------------------------------------------------------------------------
# Constants
# --------------------------------------------------------------------------

# Maximum acceptable recovery time after broker restoration (seconds)
MAX_RECOVERY_SECONDS = 60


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


def _wait_for_port_closed(host: str, port: int, timeout: float = 15.0) -> bool:
    """Wait until a TCP port stops accepting connections."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                time.sleep(0.2)
        except (ConnectionRefusedError, OSError):
            return True
    return False


# --------------------------------------------------------------------------
# In-memory fake TimeSeriesStore
# --------------------------------------------------------------------------


class FakeTimeSeriesStore:
    """In-memory store that records all writes for assertion."""

    def __init__(self) -> None:
        self.metrics_written: list[DerivedMetrics] = []
        self._available = True

    async def write(self, metrics: DerivedMetrics) -> None:
        self.metrics_written.append(metrics)

    async def write_batch(self, metrics: list[DerivedMetrics]) -> None:
        self.metrics_written.extend(metrics)

    @property
    def is_available(self) -> bool:
        return self._available


# --------------------------------------------------------------------------
# Fixtures
# --------------------------------------------------------------------------

# Skip all tests in this module if Docker is unavailable
pytestmark = pytest.mark.skipif(
    not _docker_available(),
    reason="Docker is not available or not running",
)


@pytest.fixture
def mosquitto_container():
    """Provide a managed Mosquitto container that can be stopped and restarted.

    Yields a controller object with start/stop/restart and connection info.
    """
    port = _find_free_port()
    container_name = f"nanot-chaos-recovery-{port}"

    config_dir = tempfile.mkdtemp(prefix="mosquitto_chaos_")
    config_path = os.path.join(config_dir, "mosquitto.conf")
    with open(config_path, "w") as f:
        f.write("listener 1883 0.0.0.0\n")
        f.write("allow_anonymous true\n")
        f.write("log_type error\n")
        f.write("max_inflight_messages 0\n")
        f.write("max_queued_messages 10000\n")

    class MosquittoController:
        """Controls a Docker Mosquitto container for chaos testing."""

        def __init__(self):
            self.host = "127.0.0.1"
            self.port = port
            self.container_name = container_name
            self._running = False

        def start(self) -> bool:
            """Start (or restart) the Mosquitto container."""
            result = subprocess.run(
                [
                    "docker", "run", "-d",
                    "--name", self.container_name,
                    "-p", f"127.0.0.1:{self.port}:1883",
                    "-v", f"{config_path}:/mosquitto/config/mosquitto.conf:ro",
                    "eclipse-mosquitto:2",
                ],
                capture_output=True,
                text=True,
                timeout=30,
            )
            if result.returncode != 0:
                return False
            ready = _wait_for_port(self.host, self.port, timeout=15.0)
            self._running = ready
            return ready

        def stop(self) -> None:
            """Stop and remove the container (simulating broker outage)."""
            subprocess.run(
                ["docker", "rm", "-f", self.container_name],
                capture_output=True,
                timeout=10,
            )
            _wait_for_port_closed(self.host, self.port, timeout=10.0)
            self._running = False

        def restart(self) -> bool:
            """Restart: remove old container and start a new one on same port."""
            self.stop()
            # Small pause to ensure port is released
            time.sleep(0.5)
            return self.start()

        @property
        def running(self) -> bool:
            return self._running

    controller = MosquittoController()
    started = controller.start()
    if not started:
        shutil.rmtree(config_dir, ignore_errors=True)
        pytest.skip("Failed to start Mosquitto container for chaos test")

    try:
        yield controller
    finally:
        controller.stop()
        shutil.rmtree(config_dir, ignore_errors=True)


# --------------------------------------------------------------------------
# Integration Tests: Chaos Recovery Timing
# --------------------------------------------------------------------------


class TestBrokerRecoveryTiming:
    """Validate that broker recovery completes within 60 seconds.

    Simulates a broker outage by stopping the Docker container, then
    restarts it and measures how long until the publisher reconnects
    and the ingestion subscriber resumes receiving messages.

    Validates: Requirements 8.3, 8.4
    """

    @pytest.mark.asyncio
    async def test_broker_recovery_within_60_seconds(
        self, mosquitto_container
    ) -> None:
        """After a broker outage and restoration, the system recovers
        (publisher reconnects, subscriber receives messages) within 60s.

        Procedure:
        1. Connect publisher and subscriber, verify messages flow
        2. Stop the broker container (outage)
        3. Verify publisher detects disconnection and buffers frames
        4. Restart the broker container (restoration)
        5. Measure time until messages flow again
        6. Assert recovery time < 60 seconds
        """
        host = mosquitto_container.host
        port = mosquitto_container.port

        mqtt_config = MQTTConfig(
            broker_host=host,
            broker_port=port,
            reconnect_base_delay_s=1.0,
            reconnect_max_delay_s=10.0,
            buffer_size=500,
        )

        publisher = SonarPublisher(mqtt_config)
        subscriber = SonarSubscriber(mqtt_config, topic_pattern="sonar/telemetry/+")

        try:
            await publisher.connect()
            await subscriber.connect()
            await asyncio.sleep(0.5)

            # Step 1: Verify messages flow before outage
            test_frame = SonarFrame(
                device_id="chaos-dev-01",
                timestamp_utc=datetime(2024, 8, 1, 10, 0, 0, tzinfo=timezone.utc),
                range_m=50.0,
                gain=0.7,
                beam_count=4,
                sonar_type=SonarType.FLS,
                beam_intensities=[[0.5, 0.5], [0.6, 0.6], [0.7, 0.7], [0.8, 0.8]],
            )
            payload = TelemetrySerializer.serialize(test_frame)
            await publisher.publish("chaos-dev-01", payload)

            # Verify pre-outage delivery
            pre_outage_received = False

            async def receive_one():
                nonlocal pre_outage_received
                async for topic, msg in subscriber.messages():
                    pre_outage_received = True
                    break

            await asyncio.wait_for(receive_one(), timeout=5.0)
            assert pre_outage_received, "Messages did not flow before outage"

            # Step 2: Stop broker (simulate outage)
            mosquitto_container.stop()

            # Step 3: Wait for disconnection to be detected
            await asyncio.sleep(2.0)
            assert not publisher.is_connected, (
                "Publisher did not detect broker disconnection"
            )

            # Publish a frame while disconnected — it should be buffered
            await publisher.publish("chaos-dev-01", payload)
            assert publisher.buffered_count > 0, (
                "Publisher did not buffer frames during outage"
            )

            # Step 4: Restart broker (restoration) and start timing
            restoration_start = time.time()
            restarted = mosquitto_container.restart()
            assert restarted, "Failed to restart broker container"

            # Step 5: Wait for recovery — publisher reconnects and subscriber
            # can receive messages again
            recovery_detected = False
            recovery_time = None

            # Create a new subscriber since the old one may need to reconnect
            subscriber2 = SonarSubscriber(mqtt_config, topic_pattern="sonar/telemetry/+")

            # Poll for publisher reconnection and send a new message
            deadline = time.time() + MAX_RECOVERY_SECONDS
            while time.time() < deadline:
                if publisher.is_connected:
                    # Publisher reconnected — now verify messages flow
                    try:
                        await subscriber2.connect()
                        await asyncio.sleep(0.5)

                        # Publish a verification message
                        await publisher.publish("chaos-dev-01", payload)

                        async def receive_recovery_msg():
                            nonlocal recovery_detected, recovery_time
                            async for topic, msg in subscriber2.messages():
                                recovery_detected = True
                                recovery_time = time.time()
                                break

                        await asyncio.wait_for(receive_recovery_msg(), timeout=5.0)
                        break
                    except (asyncio.TimeoutError, Exception):
                        await subscriber2.disconnect()
                        subscriber2 = SonarSubscriber(
                            mqtt_config, topic_pattern="sonar/telemetry/+"
                        )
                        await asyncio.sleep(1.0)
                        continue
                await asyncio.sleep(1.0)

            # Step 6: Assert recovery within 60 seconds
            assert recovery_detected, (
                f"System did not recover within {MAX_RECOVERY_SECONDS}s "
                "after broker restoration"
            )

            total_recovery = recovery_time - restoration_start
            assert total_recovery < MAX_RECOVERY_SECONDS, (
                f"Recovery took {total_recovery:.1f}s, which exceeds the "
                f"{MAX_RECOVERY_SECONDS}s limit (Requirements 8.3, 8.4)"
            )

            print(
                f"\n--- Broker Recovery Timing ---\n"
                f"  Recovery time: {total_recovery:.1f}s "
                f"(limit: {MAX_RECOVERY_SECONDS}s)\n"
                f"--- PASSED ---\n"
            )

        finally:
            await publisher.disconnect()
            await subscriber.disconnect()
            try:
                await subscriber2.disconnect()
            except Exception:
                pass

    @pytest.mark.asyncio
    async def test_buffered_frames_delivered_after_recovery(
        self, mosquitto_container
    ) -> None:
        """Frames buffered during broker outage are delivered after recovery.

        This validates that the publisher's buffer-and-flush mechanism works
        end-to-end during a broker outage/recovery cycle.

        Validates: Requirements 3.4, 8.3
        """
        host = mosquitto_container.host
        port = mosquitto_container.port

        mqtt_config = MQTTConfig(
            broker_host=host,
            broker_port=port,
            reconnect_base_delay_s=1.0,
            reconnect_max_delay_s=5.0,
            buffer_size=100,
        )

        publisher = SonarPublisher(mqtt_config)

        try:
            await publisher.connect()
            await asyncio.sleep(0.5)

            # Stop broker
            mosquitto_container.stop()
            await asyncio.sleep(2.0)

            # Publish several frames while disconnected
            frames_buffered = 5
            for i in range(frames_buffered):
                frame = SonarFrame(
                    device_id=f"buffer-dev-{i:02d}",
                    timestamp_utc=datetime(2024, 8, 1, 10, 0, i, tzinfo=timezone.utc),
                    range_m=50.0,
                    gain=0.7,
                    beam_count=2,
                    sonar_type=SonarType.FLS,
                    beam_intensities=[[0.5, 0.5], [0.6, 0.6]],
                )
                payload = TelemetrySerializer.serialize(frame)
                await publisher.publish(frame.device_id, payload)

            assert publisher.buffered_count == frames_buffered, (
                f"Expected {frames_buffered} buffered, "
                f"got {publisher.buffered_count}"
            )

            # Restart broker
            restarted = mosquitto_container.restart()
            assert restarted, "Failed to restart broker"

            # Wait for publisher to reconnect and flush buffer
            deadline = time.time() + MAX_RECOVERY_SECONDS
            while time.time() < deadline:
                if publisher.is_connected and publisher.buffered_count == 0:
                    break
                await asyncio.sleep(0.5)

            assert publisher.is_connected, "Publisher did not reconnect"
            assert publisher.buffered_count == 0, (
                f"Buffer was not flushed after recovery "
                f"(remaining: {publisher.buffered_count})"
            )

        finally:
            await publisher.disconnect()


class TestProcessingServiceRescheduling:
    """Validate that a rescheduled processing service resumes correctly.

    Simulates the Kubernetes rescheduling behavior: when a ProcessingService
    instance fails, a new instance is created and resumes processing frames
    from the ingestion pipeline without data loss in the new instance.

    Validates: Requirement 8.5
    """

    @pytest.mark.asyncio
    async def test_rescheduled_processing_resumes(
        self, mosquitto_container
    ) -> None:
        """After a processing service failure and rescheduling (new instance),
        processing resumes correctly for incoming frames.

        Simulates:
        1. Original processing service handles frames
        2. Processing service "fails" (instance discarded)
        3. New processing service instance created (rescheduling)
        4. New instance resumes processing subsequent frames correctly
        """
        host = mosquitto_container.host
        port = mosquitto_container.port

        mqtt_config = MQTTConfig(broker_host=host, broker_port=port)

        publisher = SonarPublisher(mqtt_config)
        subscriber = SonarSubscriber(mqtt_config, topic_pattern="sonar/telemetry/+")

        try:
            await publisher.connect()
            await subscriber.connect()
            await asyncio.sleep(0.5)

            # Phase 1: Original processing service handles frames
            store_v1 = FakeTimeSeriesStore()
            processing_v1 = ProcessingService(store=store_v1)
            ingestion = IngestionService(subscriber=subscriber, processor=processing_v1)

            # Publish and consume frames with original processor
            for i in range(3):
                frame = SonarFrame(
                    device_id="resched-dev-01",
                    timestamp_utc=datetime(
                        2024, 8, 1, 10, 0, i, tzinfo=timezone.utc
                    ),
                    range_m=50.0,
                    gain=0.7,
                    beam_count=4,
                    sonar_type=SonarType.FLS,
                    beam_intensities=[
                        [0.5, 0.5], [0.6, 0.6], [0.7, 0.7], [0.8, 0.8]
                    ],
                )
                payload = TelemetrySerializer.serialize(frame)
                await publisher.publish("resched-dev-01", payload)

            consumed_v1 = 0

            async def consume_v1():
                nonlocal consumed_v1
                async for topic, msg in subscriber.messages():
                    await ingestion.handle_message(topic, msg)
                    consumed_v1 += 1
                    if consumed_v1 >= 3:
                        break

            await asyncio.wait_for(consume_v1(), timeout=10.0)

            assert len(store_v1.metrics_written) == 3, (
                f"Original processor should have handled 3 frames, "
                f"got {len(store_v1.metrics_written)}"
            )

            # Phase 2: Simulate processing service failure
            # (In Kubernetes, the pod terminates and the Deployment controller
            # schedules a new pod. We simulate by discarding the old instance.)
            del processing_v1

            # Phase 3: Create new processing service (rescheduled)
            store_v2 = FakeTimeSeriesStore()
            processing_v2 = ProcessingService(store=store_v2)

            # Re-wire ingestion to the new processor
            ingestion._processor = processing_v2

            # Phase 4: Publish new frames and verify the rescheduled
            # processor handles them correctly
            for i in range(3):
                frame = SonarFrame(
                    device_id="resched-dev-01",
                    timestamp_utc=datetime(
                        2024, 8, 1, 10, 1, i, tzinfo=timezone.utc
                    ),
                    range_m=55.0,
                    gain=0.8,
                    beam_count=4,
                    sonar_type=SonarType.FLS,
                    beam_intensities=[
                        [0.3, 0.3], [0.4, 0.4], [0.5, 0.5], [0.6, 0.6]
                    ],
                )
                payload = TelemetrySerializer.serialize(frame)
                await publisher.publish("resched-dev-01", payload)

            consumed_v2 = 0

            async def consume_v2():
                nonlocal consumed_v2
                async for topic, msg in subscriber.messages():
                    await ingestion.handle_message(topic, msg)
                    consumed_v2 += 1
                    if consumed_v2 >= 3:
                        break

            await asyncio.wait_for(consume_v2(), timeout=10.0)

            # Verify rescheduled processor resumed correctly
            assert len(store_v2.metrics_written) == 3, (
                f"Rescheduled processor should have handled 3 frames, "
                f"got {len(store_v2.metrics_written)}"
            )

            # Verify metrics are computed correctly by new instance
            for metrics in store_v2.metrics_written:
                assert metrics.device_id == "resched-dev-01"
                assert metrics.mean_intensity > 0.0
                assert metrics.ping_count > 0

            print(
                "\n--- Processing Service Rescheduling ---\n"
                "  Original processor: 3 frames processed\n"
                "  Rescheduled processor: 3 frames processed\n"
                "  Processing resumed correctly after rescheduling\n"
                "--- PASSED ---\n"
            )

        finally:
            await publisher.disconnect()
            await subscriber.disconnect()

    @pytest.mark.asyncio
    async def test_rescheduled_processing_handles_store_unavailability(
        self, mosquitto_container
    ) -> None:
        """A rescheduled processing service correctly handles store
        unavailability by buffering, same as the original instance.

        This validates that the rescheduled instance preserves the
        buffer-on-unavailability behavior (Requirement 4.5) after
        rescheduling (Requirement 8.5).
        """
        host = mosquitto_container.host
        port = mosquitto_container.port

        mqtt_config = MQTTConfig(broker_host=host, broker_port=port)

        publisher = SonarPublisher(mqtt_config)
        subscriber = SonarSubscriber(mqtt_config, topic_pattern="sonar/telemetry/+")

        try:
            await publisher.connect()
            await subscriber.connect()
            await asyncio.sleep(0.5)

            # Create rescheduled processing service with unavailable store
            store = FakeTimeSeriesStore()
            store._available = False
            processing = ProcessingService(store=store, buffer_limit=50)
            ingestion = IngestionService(subscriber=subscriber, processor=processing)

            # Publish frames while store is unavailable
            for i in range(3):
                frame = SonarFrame(
                    device_id="resched-buffer-dev",
                    timestamp_utc=datetime(
                        2024, 8, 1, 11, 0, i, tzinfo=timezone.utc
                    ),
                    range_m=45.0,
                    gain=0.6,
                    beam_count=2,
                    sonar_type=SonarType.FLS,
                    beam_intensities=[[0.4, 0.4], [0.5, 0.5]],
                )
                payload = TelemetrySerializer.serialize(frame)
                await publisher.publish("resched-buffer-dev", payload)

            consumed = 0

            async def consume_frames():
                nonlocal consumed
                async for topic, msg in subscriber.messages():
                    await ingestion.handle_message(topic, msg)
                    consumed += 1
                    if consumed >= 3:
                        break

            await asyncio.wait_for(consume_frames(), timeout=10.0)

            # Verify frames are buffered (not written to store)
            assert len(store.metrics_written) == 0
            assert len(processing._buffer) == 3

            # Make store available and process one more frame to trigger flush
            store._available = True
            frame = SonarFrame(
                device_id="resched-buffer-dev",
                timestamp_utc=datetime(2024, 8, 1, 11, 0, 10, tzinfo=timezone.utc),
                range_m=45.0,
                gain=0.6,
                beam_count=2,
                sonar_type=SonarType.FLS,
                beam_intensities=[[0.4, 0.4], [0.5, 0.5]],
            )
            payload = TelemetrySerializer.serialize(frame)
            await publisher.publish("resched-buffer-dev", payload)

            async def consume_one():
                async for topic, msg in subscriber.messages():
                    await ingestion.handle_message(topic, msg)
                    break

            await asyncio.wait_for(consume_one(), timeout=5.0)

            # Buffer should be flushed + new frame written
            assert len(store.metrics_written) == 4
            assert len(processing._buffer) == 0

        finally:
            await publisher.disconnect()
            await subscriber.disconnect()
