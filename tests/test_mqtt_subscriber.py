"""Unit tests for SonarSubscriber MQTT client.

Tests the subscriber's initialization, topic pattern configuration,
connection state management, and message queue delivery.
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.transport.mqtt_client import MQTTConfig, SonarSubscriber


class TestMQTTConfig:
    """Tests for MQTTConfig dataclass."""

    def test_default_values(self) -> None:
        config = MQTTConfig(broker_host="localhost")
        assert config.broker_host == "localhost"
        assert config.broker_port == 1883
        assert config.username is None
        assert config.password is None
        assert config.tls_enabled is False
        assert config.buffer_size == 1000
        assert config.reconnect_base_delay_s == 1.0
        assert config.reconnect_max_delay_s == 60.0

    def test_custom_values(self) -> None:
        config = MQTTConfig(
            broker_host="broker.example.com",
            broker_port=8883,
            username="user",
            password="pass",
            tls_enabled=True,
            buffer_size=500,
            reconnect_base_delay_s=2.0,
            reconnect_max_delay_s=120.0,
        )
        assert config.broker_host == "broker.example.com"
        assert config.broker_port == 8883
        assert config.username == "user"
        assert config.password == "pass"
        assert config.tls_enabled is True
        assert config.buffer_size == 500
        assert config.reconnect_base_delay_s == 2.0
        assert config.reconnect_max_delay_s == 120.0

    def test_immutable(self) -> None:
        config = MQTTConfig(broker_host="localhost")
        with pytest.raises(Exception):
            config.broker_host = "other"  # type: ignore[misc]


class TestSonarSubscriberInit:
    """Tests for SonarSubscriber initialization."""

    def test_default_topic_pattern(self) -> None:
        config = MQTTConfig(broker_host="localhost")
        sub = SonarSubscriber(config)
        assert sub._topic_pattern == "sonar/telemetry/+"

    def test_custom_topic_pattern(self) -> None:
        config = MQTTConfig(broker_host="localhost")
        sub = SonarSubscriber(config, topic_pattern="custom/topic/#")
        assert sub._topic_pattern == "custom/topic/#"

    def test_initially_disconnected(self) -> None:
        config = MQTTConfig(broker_host="localhost")
        sub = SonarSubscriber(config)
        assert sub.is_connected is False


class TestSonarSubscriberCallbacks:
    """Tests for SonarSubscriber internal callbacks."""

    def test_on_message_queues_message(self) -> None:
        """Verify that on_message puts (topic, payload) into the async queue."""
        config = MQTTConfig(broker_host="localhost")
        sub = SonarSubscriber(config)

        # Simulate having an event loop
        loop = asyncio.new_event_loop()
        sub._loop = loop

        # Create a mock message
        mock_msg = MagicMock()
        mock_msg.topic = "sonar/telemetry/device-01"
        mock_msg.payload = b"\x01\x02\x03"

        # Call _on_message (it uses call_soon_threadsafe)
        sub._on_message(MagicMock(), None, mock_msg)

        # Run the event loop briefly to process the call_soon_threadsafe
        loop.run_until_complete(asyncio.sleep(0.01))

        assert not sub._message_queue.empty()
        topic, payload = sub._message_queue.get_nowait()
        assert topic == "sonar/telemetry/device-01"
        assert payload == b"\x01\x02\x03"

        loop.close()

    def test_on_connect_sets_connected_event(self) -> None:
        """Verify that successful connection sets the connected event."""
        config = MQTTConfig(broker_host="localhost")
        sub = SonarSubscriber(config)

        loop = asyncio.new_event_loop()
        sub._loop = loop

        # Mock the client
        mock_client = MagicMock()
        mock_flags = MagicMock()
        mock_reason = MagicMock()
        mock_reason.__eq__ = lambda self, other: other == 0
        mock_reason.is_failure = False

        sub._on_connect(mock_client, None, mock_flags, mock_reason)

        loop.run_until_complete(asyncio.sleep(0.01))

        assert sub._connected.is_set()
        mock_client.subscribe.assert_called_once_with("sonar/telemetry/+")

        loop.close()

    def test_on_disconnect_clears_connected_event(self) -> None:
        """Verify that disconnection clears the connected event."""
        config = MQTTConfig(broker_host="localhost")
        sub = SonarSubscriber(config)

        loop = asyncio.new_event_loop()
        sub._loop = loop
        sub._connected.set()

        mock_flags = MagicMock()
        mock_reason = MagicMock()

        sub._on_disconnect(MagicMock(), None, mock_flags, mock_reason)

        loop.run_until_complete(asyncio.sleep(0.01))

        assert not sub._connected.is_set()

        loop.close()


class TestSonarSubscriberMessages:
    """Tests for the messages() async iterator."""

    @pytest.mark.asyncio
    async def test_messages_yields_queued_items(self) -> None:
        """Verify messages() yields items from the internal queue."""
        config = MQTTConfig(broker_host="localhost")
        sub = SonarSubscriber(config)

        # Pre-load the queue with messages
        await sub._message_queue.put(("sonar/telemetry/dev-1", b"payload1"))
        await sub._message_queue.put(("sonar/telemetry/dev-2", b"payload2"))

        received = []
        async for topic, payload in sub.messages():
            received.append((topic, payload))
            if len(received) == 2:
                break

        assert received == [
            ("sonar/telemetry/dev-1", b"payload1"),
            ("sonar/telemetry/dev-2", b"payload2"),
        ]

    @pytest.mark.asyncio
    async def test_messages_blocks_until_available(self) -> None:
        """Verify messages() blocks when no messages are available."""
        config = MQTTConfig(broker_host="localhost")
        sub = SonarSubscriber(config)

        received = []

        async def consume():
            async for topic, payload in sub.messages():
                received.append((topic, payload))
                if len(received) == 1:
                    break

        async def produce():
            await asyncio.sleep(0.05)
            await sub._message_queue.put(("sonar/telemetry/dev-1", b"data"))

        await asyncio.gather(consume(), produce())

        assert received == [("sonar/telemetry/dev-1", b"data")]
