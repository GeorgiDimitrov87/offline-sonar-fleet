"""Integration test: telemetry pub/sub end-to-end.

Starts a Mosquitto container via Docker, publishes frames from the simulator,
and verifies that the ingestion service receives and validates them. Also tests
MQTT authentication: valid credentials connect, invalid credentials are rejected.

Requirements: 3.2, 3.5, 14.2

Skip conditions:
- Docker is not available or not running
- Mosquitto image cannot be pulled
"""

from __future__ import annotations

import asyncio
import os
import shutil
import subprocess
import tempfile
import time
from datetime import datetime, timezone

import pytest

from src.ingestion.service import IngestionService
from src.simulator.config import SimulatorConfig, SonarType as ConfigSonarType
from src.simulator.ping_generator import FLSPingGenerator
from src.telemetry.serialization import SonarFrame, SonarType, TelemetrySerializer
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
    import socket
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_for_port(host: str, port: int, timeout: float = 15.0) -> bool:
    """Wait until a TCP port is accepting connections."""
    import socket
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return True
        except (ConnectionRefusedError, OSError):
            time.sleep(0.2)
    return False


# --------------------------------------------------------------------------
# Fixtures
# --------------------------------------------------------------------------

# Skip all tests in this module if Docker is unavailable
pytestmark = pytest.mark.skipif(
    not _docker_available(),
    reason="Docker is not available or not running",
)


@pytest.fixture(scope="module")
def mosquitto_no_auth():
    """Start a Mosquitto container without authentication.

    Yields (host, port) tuple. Cleans up the container after tests.
    """
    port = _find_free_port()
    container_name = f"nanot-test-mosquitto-noauth-{port}"

    # Create a minimal mosquitto config that allows anonymous access
    config_dir = tempfile.mkdtemp(prefix="mosquitto_noauth_")
    config_path = os.path.join(config_dir, "mosquitto.conf")
    with open(config_path, "w") as f:
        f.write("listener 1883 0.0.0.0\n")
        f.write("allow_anonymous true\n")
        f.write("log_type all\n")

    try:
        # Start Mosquitto container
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

        # Wait for the broker to be ready
        if not _wait_for_port("127.0.0.1", port, timeout=15.0):
            subprocess.run(
                ["docker", "rm", "-f", container_name],
                capture_output=True,
                timeout=10,
            )
            pytest.skip("Mosquitto container did not become ready in time")

        yield ("127.0.0.1", port)

    finally:
        # Cleanup
        subprocess.run(
            ["docker", "rm", "-f", container_name],
            capture_output=True,
            timeout=10,
        )
        # Clean up temp config
        shutil.rmtree(config_dir, ignore_errors=True)


@pytest.fixture(scope="module")
def mosquitto_with_auth():
    """Start a Mosquitto container with username/password authentication.

    Yields (host, port, username, password) tuple.
    """
    port = _find_free_port()
    container_name = f"nanot-test-mosquitto-auth-{port}"

    # Create config and password file
    config_dir = tempfile.mkdtemp(prefix="mosquitto_auth_")
    config_path = os.path.join(config_dir, "mosquitto.conf")
    password_path = os.path.join(config_dir, "passwords.txt")

    username = "sonar_user"
    password = "sonar_pass_test"

    with open(config_path, "w") as f:
        f.write("listener 1883 0.0.0.0\n")
        f.write("allow_anonymous false\n")
        f.write("password_file /mosquitto/config/passwords.txt\n")
        f.write("log_type all\n")

    try:
        # Generate password file using mosquitto_passwd inside a temp container
        # We also chmod the file so it's readable by the mosquitto user in the
        # running container (bind-mounted files need proper permissions).
        result = subprocess.run(
            [
                "docker", "run", "--rm",
                "-v", f"{config_dir}:/mosquitto/config",
                "eclipse-mosquitto:2",
                "sh", "-c",
                f"mosquitto_passwd -b -c /mosquitto/config/passwords.txt "
                f"{username} {password} && "
                f"chmod 644 /mosquitto/config/passwords.txt",
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        if result.returncode != 0:
            pytest.skip(
                f"Failed to generate Mosquitto password file: {result.stderr}"
            )

        # Start Mosquitto container with auth
        result = subprocess.run(
            [
                "docker", "run", "-d",
                "--name", container_name,
                "-p", f"127.0.0.1:{port}:1883",
                "-v", f"{config_path}:/mosquitto/config/mosquitto.conf:ro",
                "-v", f"{password_path}:/mosquitto/config/passwords.txt:ro",
                "eclipse-mosquitto:2",
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        if result.returncode != 0:
            pytest.skip(f"Failed to start auth Mosquitto container: {result.stderr}")

        # Wait for the broker to be ready
        if not _wait_for_port("127.0.0.1", port, timeout=15.0):
            subprocess.run(
                ["docker", "rm", "-f", container_name],
                capture_output=True,
                timeout=10,
            )
            pytest.skip("Auth Mosquitto container did not become ready in time")

        yield ("127.0.0.1", port, username, password)

    finally:
        subprocess.run(
            ["docker", "rm", "-f", container_name],
            capture_output=True,
            timeout=10,
        )
        shutil.rmtree(config_dir, ignore_errors=True)


# --------------------------------------------------------------------------
# Mock processor to capture forwarded frames
# --------------------------------------------------------------------------

class MockProcessor:
    """A mock processing service that captures frames forwarded by ingestion."""

    def __init__(self) -> None:
        self.frames: list[SonarFrame] = []
        self._frame_event = asyncio.Event()

    async def process_frame(self, frame: SonarFrame) -> None:
        """Capture a processed frame."""
        self.frames.append(frame)
        self._frame_event.set()

    async def wait_for_frames(self, count: int, timeout: float = 10.0) -> bool:
        """Wait until at least `count` frames have been received."""
        deadline = asyncio.get_event_loop().time() + timeout
        while len(self.frames) < count:
            remaining = deadline - asyncio.get_event_loop().time()
            if remaining <= 0:
                return False
            self._frame_event.clear()
            try:
                await asyncio.wait_for(self._frame_event.wait(), timeout=remaining)
            except asyncio.TimeoutError:
                return False
        return True


# --------------------------------------------------------------------------
# Integration Tests: Telemetry Pub/Sub End-to-End
# --------------------------------------------------------------------------

class TestTelemetryPubSubEndToEnd:
    """Test that frames published by the simulator are received by the subscriber
    and correctly validated/deserialized by the ingestion service.

    Validates: Requirements 3.2, 14.2
    """

    @pytest.mark.asyncio
    async def test_single_frame_published_and_received(self, mosquitto_no_auth):
        """A single frame published by the publisher is received and deserialized
        by the ingestion service via MQTT."""
        host, port = mosquitto_no_auth

        config = MQTTConfig(broker_host=host, broker_port=port)

        publisher = SonarPublisher(config)
        subscriber = SonarSubscriber(config, topic_pattern="sonar/telemetry/+")
        processor = MockProcessor()

        try:
            await publisher.connect()
            await subscriber.connect()

            # Give subscription time to register
            await asyncio.sleep(0.3)

            ingestion = IngestionService(subscriber=subscriber, processor=processor)

            # Generate a frame using the FLS ping generator
            sim_config = SimulatorConfig(
                device_id="fls-integration-01",
                sonar_type=ConfigSonarType.FLS,
                ping_rate_hz=10.0,
                range_m=50.0,
                gain=0.7,
                beam_count=8,
            )
            gen = FLSPingGenerator(sim_config, samples_per_beam=16, rng_seed=42)
            frame = gen.ping()

            # Serialize and publish
            payload = TelemetrySerializer.serialize(frame)
            await publisher.publish("fls-integration-01", payload)

            # Run ingestion in background, consuming one message
            async def consume_one():
                async for topic, msg_payload in subscriber.messages():
                    await ingestion.handle_message(topic, msg_payload)
                    break

            await asyncio.wait_for(consume_one(), timeout=5.0)

            # Verify the frame was received and validated
            assert len(processor.frames) == 1
            received = processor.frames[0]
            assert received.device_id == "fls-integration-01"
            assert received.beam_count == 8
            assert received.sonar_type == SonarType.FLS
            assert received.range_m == frame.range_m
            assert len(received.beam_intensities) == 8

        finally:
            await publisher.disconnect()
            await subscriber.disconnect()

    @pytest.mark.asyncio
    async def test_multiple_frames_from_simulator(self, mosquitto_no_auth):
        """Multiple frames published in sequence are all received and validated."""
        host, port = mosquitto_no_auth

        config = MQTTConfig(broker_host=host, broker_port=port)

        publisher = SonarPublisher(config)
        subscriber = SonarSubscriber(config, topic_pattern="sonar/telemetry/+")
        processor = MockProcessor()

        try:
            await publisher.connect()
            await subscriber.connect()
            await asyncio.sleep(0.3)

            ingestion = IngestionService(subscriber=subscriber, processor=processor)

            # Generate multiple frames from different devices
            devices = ["device-A", "device-B", "device-C"]
            frames_to_send = 3

            for device_id in devices:
                sim_config = SimulatorConfig(
                    device_id=device_id,
                    sonar_type=ConfigSonarType.FLS,
                    ping_rate_hz=10.0,
                    range_m=30.0,
                    gain=0.5,
                    beam_count=4,
                )
                gen = FLSPingGenerator(sim_config, samples_per_beam=8, rng_seed=99)
                frame = gen.ping()
                payload = TelemetrySerializer.serialize(frame)
                await publisher.publish(device_id, payload)

            # Consume all messages
            consumed = 0

            async def consume_messages():
                nonlocal consumed
                async for topic, msg_payload in subscriber.messages():
                    await ingestion.handle_message(topic, msg_payload)
                    consumed += 1
                    if consumed >= frames_to_send:
                        break

            await asyncio.wait_for(consume_messages(), timeout=10.0)

            # Verify all frames were received
            assert len(processor.frames) == 3
            received_ids = {f.device_id for f in processor.frames}
            assert received_ids == {"device-A", "device-B", "device-C"}

        finally:
            await publisher.disconnect()
            await subscriber.disconnect()

    @pytest.mark.asyncio
    async def test_ingestion_validates_and_deserializes_correctly(self, mosquitto_no_auth):
        """The ingestion service correctly validates topic and deserializes
        the frame payload from the MQTT message."""
        host, port = mosquitto_no_auth

        config = MQTTConfig(broker_host=host, broker_port=port)

        publisher = SonarPublisher(config)
        subscriber = SonarSubscriber(config, topic_pattern="sonar/telemetry/+")
        processor = MockProcessor()

        try:
            await publisher.connect()
            await subscriber.connect()
            await asyncio.sleep(0.3)

            ingestion = IngestionService(subscriber=subscriber, processor=processor)

            # Create a frame with known values
            original_frame = SonarFrame(
                device_id="validate-test-01",
                timestamp_utc=datetime(2024, 6, 15, 12, 0, 0, tzinfo=timezone.utc),
                range_m=75.0,
                gain=0.85,
                beam_count=4,
                sonar_type=SonarType.FLS,
                beam_intensities=[
                    [0.1, 0.2, 0.3],
                    [0.4, 0.5, 0.6],
                    [0.7, 0.8, 0.9],
                    [1.0, 0.0, 0.5],
                ],
            )

            payload = TelemetrySerializer.serialize(original_frame)
            await publisher.publish("validate-test-01", payload)

            # Consume the message
            async def consume_one():
                async for topic, msg_payload in subscriber.messages():
                    await ingestion.handle_message(topic, msg_payload)
                    break

            await asyncio.wait_for(consume_one(), timeout=5.0)

            # Verify deserialization fidelity
            assert len(processor.frames) == 1
            received = processor.frames[0]
            assert received.device_id == original_frame.device_id
            assert received.timestamp_utc == original_frame.timestamp_utc
            assert received.sonar_type == original_frame.sonar_type
            assert received.beam_count == original_frame.beam_count
            assert len(received.beam_intensities) == len(original_frame.beam_intensities)

        finally:
            await publisher.disconnect()
            await subscriber.disconnect()

    @pytest.mark.asyncio
    async def test_invalid_payload_rejected_by_ingestion(self, mosquitto_no_auth):
        """Invalid (non-protobuf) payloads are rejected by the ingestion service
        and do not reach the processor."""
        host, port = mosquitto_no_auth

        config = MQTTConfig(broker_host=host, broker_port=port)

        publisher = SonarPublisher(config)
        subscriber = SonarSubscriber(config, topic_pattern="sonar/telemetry/+")
        processor = MockProcessor()

        try:
            await publisher.connect()
            await subscriber.connect()
            await asyncio.sleep(0.3)

            ingestion = IngestionService(subscriber=subscriber, processor=processor)

            # Publish garbage data
            await publisher.publish("bad-device", b"this is not a valid protobuf")

            # Consume the message
            async def consume_one():
                async for topic, msg_payload in subscriber.messages():
                    await ingestion.handle_message(topic, msg_payload)
                    break

            await asyncio.wait_for(consume_one(), timeout=5.0)

            # The frame should NOT reach the processor
            assert len(processor.frames) == 0

        finally:
            await publisher.disconnect()
            await subscriber.disconnect()


# --------------------------------------------------------------------------
# Integration Tests: MQTT Authentication
# --------------------------------------------------------------------------

class TestMQTTAuthentication:
    """Test MQTT authentication: valid credentials connect, invalid are rejected.

    Validates: Requirements 3.5, 14.2
    """

    @pytest.mark.asyncio
    async def test_valid_credentials_connect_successfully(self, mosquitto_with_auth):
        """A publisher with valid credentials connects successfully."""
        host, port, username, password = mosquitto_with_auth

        config = MQTTConfig(
            broker_host=host,
            broker_port=port,
            username=username,
            password=password,
        )

        publisher = SonarPublisher(config)
        try:
            await asyncio.wait_for(publisher.connect(), timeout=10.0)
            assert publisher.is_connected
        finally:
            await publisher.disconnect()

    @pytest.mark.asyncio
    async def test_valid_credentials_subscriber_connects(self, mosquitto_with_auth):
        """A subscriber with valid credentials connects successfully."""
        host, port, username, password = mosquitto_with_auth

        config = MQTTConfig(
            broker_host=host,
            broker_port=port,
            username=username,
            password=password,
        )

        subscriber = SonarSubscriber(config, topic_pattern="sonar/telemetry/+")
        try:
            await asyncio.wait_for(subscriber.connect(), timeout=10.0)
            assert subscriber.is_connected
        finally:
            await subscriber.disconnect()

    @pytest.mark.asyncio
    async def test_invalid_credentials_rejected(self, mosquitto_with_auth):
        """A publisher with invalid credentials fails to connect."""
        host, port, _, _ = mosquitto_with_auth

        config = MQTTConfig(
            broker_host=host,
            broker_port=port,
            username="wrong_user",
            password="wrong_pass",
        )

        publisher = SonarPublisher(config)

        # The connect should either timeout (never gets connected event)
        # or raise an error. With MQTTv5, the broker sends a CONNACK with
        # a non-zero reason code, so the on_connect callback won't set
        # the _connected event.
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(publisher.connect(), timeout=5.0)

        assert not publisher.is_connected

        # Cleanup
        if publisher._client is not None:
            publisher._client.loop_stop()

    @pytest.mark.asyncio
    async def test_no_credentials_rejected_when_auth_required(self, mosquitto_with_auth):
        """A publisher with no credentials is rejected when auth is required."""
        host, port, _, _ = mosquitto_with_auth

        config = MQTTConfig(
            broker_host=host,
            broker_port=port,
            # No username/password
        )

        publisher = SonarPublisher(config)

        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(publisher.connect(), timeout=5.0)

        assert not publisher.is_connected

        # Cleanup
        if publisher._client is not None:
            publisher._client.loop_stop()

    @pytest.mark.asyncio
    async def test_authenticated_pubsub_end_to_end(self, mosquitto_with_auth):
        """Full pub/sub flow works with valid authentication credentials."""
        host, port, username, password = mosquitto_with_auth

        config = MQTTConfig(
            broker_host=host,
            broker_port=port,
            username=username,
            password=password,
        )

        publisher = SonarPublisher(config)
        subscriber = SonarSubscriber(config, topic_pattern="sonar/telemetry/+")
        processor = MockProcessor()

        try:
            await asyncio.wait_for(publisher.connect(), timeout=10.0)
            await asyncio.wait_for(subscriber.connect(), timeout=10.0)
            await asyncio.sleep(0.3)

            ingestion = IngestionService(subscriber=subscriber, processor=processor)

            # Publish a frame
            frame = SonarFrame(
                device_id="auth-device-01",
                timestamp_utc=datetime(2024, 7, 1, 8, 0, 0, tzinfo=timezone.utc),
                range_m=40.0,
                gain=0.6,
                beam_count=4,
                sonar_type=SonarType.FLS,
                beam_intensities=[[0.5, 0.5], [0.5, 0.5], [0.5, 0.5], [0.5, 0.5]],
            )
            payload = TelemetrySerializer.serialize(frame)
            await publisher.publish("auth-device-01", payload)

            # Consume and validate
            async def consume_one():
                async for topic, msg_payload in subscriber.messages():
                    await ingestion.handle_message(topic, msg_payload)
                    break

            await asyncio.wait_for(consume_one(), timeout=5.0)

            assert len(processor.frames) == 1
            assert processor.frames[0].device_id == "auth-device-01"

        finally:
            await publisher.disconnect()
            await subscriber.disconnect()
