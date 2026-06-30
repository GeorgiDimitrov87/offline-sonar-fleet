"""MQTT transport layer for sonar telemetry.

Provides the SonarPublisher and SonarSubscriber clients for publishing and
subscribing to sonar telemetry topics. Uses paho-mqtt >= 2.0 with asyncio
integration for non-blocking operation.

SonarPublisher handles:
- Publishing serialized sonar frames to device-specific topics
- Buffering frames during broker unavailability (configurable buffer size)
- Exponential backoff reconnection with random jitter
- FIFO flush of buffered frames on reconnect

SonarSubscriber handles:
- Subscribing to sonar telemetry topics via wildcard pattern
- Yielding messages as an async iterator
- Automatic reconnection and re-subscription
"""

from __future__ import annotations

import asyncio
import logging
import random
from collections import deque
from dataclasses import dataclass, field
from typing import AsyncIterator

import paho.mqtt.client as mqtt

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class MQTTConfig:
    """MQTT connection configuration.

    Attributes:
        broker_host: Hostname or IP of the MQTT broker.
        broker_port: Port number (default 1883).
        username: Optional username for authentication.
        password: Optional password for authentication.
        tls_enabled: Whether to use TLS (default False).
        buffer_size: Max buffered frames during disconnect (default 1000).
        reconnect_base_delay_s: Base delay for exponential backoff (default 1.0s).
        reconnect_max_delay_s: Maximum reconnection delay (default 60.0s).
    """

    broker_host: str
    broker_port: int = 1883
    username: str | None = None
    password: str | None = None
    tls_enabled: bool = False
    buffer_size: int = 1000
    reconnect_base_delay_s: float = 1.0
    reconnect_max_delay_s: float = 60.0


class SonarPublisher:
    """Publishes serialized sonar frames to MQTT.

    Handles connection management, exponential backoff reconnection with
    random jitter, and frame buffering during broker unavailability. When
    the broker connection is lost, frames are buffered up to the configured
    ``buffer_size``. On reconnect, buffered frames are flushed in FIFO order.

    Topic format: ``sonar/telemetry/{device_id}``
    """

    def __init__(self, config: MQTTConfig) -> None:
        self._config = config
        self._client: mqtt.Client | None = None
        self._connected = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._buffer: deque[tuple[str, bytes]] = deque(
            maxlen=config.buffer_size,
        )
        self._reconnect_task: asyncio.Task[None] | None = None
        self._flushing = False

    @property
    def is_connected(self) -> bool:
        """Whether the publisher is currently connected to the broker."""
        return self._connected.is_set()

    @property
    def buffered_count(self) -> int:
        """Number of frames currently held in the buffer."""
        return len(self._buffer)

    @staticmethod
    def topic_for_device(device_id: str) -> str:
        """Compute the MQTT topic for a given device.

        Returns:
            Topic string in the format ``sonar/telemetry/{device_id}``.
        """
        return f"sonar/telemetry/{device_id}"

    async def connect(self) -> None:
        """Connect to the MQTT broker.

        Sets up paho-mqtt callbacks, configures reconnection parameters,
        and initiates the connection. Waits until the connection is
        established before returning.
        """
        self._loop = asyncio.get_running_loop()

        self._client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            protocol=mqtt.MQTTv5,
        )

        # Configure authentication if provided
        if self._config.username is not None:
            self._client.username_pw_set(
                self._config.username,
                self._config.password,
            )

        # Configure TLS if enabled
        if self._config.tls_enabled:
            self._client.tls_set()

        # Set up callbacks
        self._client.on_connect = self._on_connect
        self._client.on_disconnect = self._on_disconnect

        # Connect asynchronously
        self._client.connect_async(
            self._config.broker_host,
            self._config.broker_port,
        )
        self._client.loop_start()

        # Wait for connection to be established
        await self._connected.wait()

    async def publish(self, device_id: str, payload: bytes) -> None:
        """Publish a serialized frame to the device's telemetry topic.

        If the broker is unavailable, the frame is buffered. When the buffer
        is full (exceeds ``config.buffer_size``), the oldest frames are
        dropped to make room for new ones.

        Args:
            device_id: The device identifier used to compute the topic.
            payload: Serialized sonar frame bytes.
        """
        topic = self.topic_for_device(device_id)

        if self.is_connected:
            self._do_publish(topic, payload)
        else:
            # Buffer the frame; deque maxlen handles dropping oldest
            self._buffer.append((topic, payload))
            logger.debug(
                "Buffered frame for %s (buffer: %d/%d)",
                device_id,
                len(self._buffer),
                self._config.buffer_size,
            )

    async def disconnect(self) -> None:
        """Disconnect from the MQTT broker and stop the network loop."""
        if self._reconnect_task is not None and not self._reconnect_task.done():
            self._reconnect_task.cancel()
            try:
                await self._reconnect_task
            except asyncio.CancelledError:
                pass
            self._reconnect_task = None

        if self._client is not None:
            self._client.loop_stop()
            self._client.disconnect()
            self._connected.clear()
            logger.info("Publisher disconnected from MQTT broker.")

    def _do_publish(self, topic: str, payload: bytes) -> None:
        """Perform the actual MQTT publish via paho-mqtt."""
        if self._client is not None:
            result = self._client.publish(topic, payload, qos=1)
            if result.rc != mqtt.MQTT_ERR_SUCCESS:
                logger.warning(
                    "Publish to %s failed (rc=%d), buffering.",
                    topic,
                    result.rc,
                )
                self._buffer.append((topic, payload))

    def _on_connect(
        self,
        client: mqtt.Client,
        userdata: object,
        flags: mqtt.ConnectFlags,
        reason_code: mqtt.ReasonCode,
        properties: mqtt.Properties | None = None,
    ) -> None:
        """Callback invoked when connection to the broker is established."""
        if reason_code == 0 or reason_code.is_failure is False:
            logger.info(
                "Publisher connected to MQTT broker at %s:%d",
                self._config.broker_host,
                self._config.broker_port,
            )
            if self._loop is not None:
                self._loop.call_soon_threadsafe(self._connected.set)
                # Schedule buffer flush on reconnect
                if len(self._buffer) > 0:
                    self._loop.call_soon_threadsafe(self._schedule_flush)
        else:
            logger.error(
                "Publisher connection failed with reason code: %s",
                reason_code,
            )

    def _on_disconnect(
        self,
        client: mqtt.Client,
        userdata: object,
        disconnect_flags: mqtt.DisconnectFlags,
        reason_code: mqtt.ReasonCode,
        properties: mqtt.Properties | None = None,
    ) -> None:
        """Callback invoked when disconnected from the broker.

        Clears the connected event and starts the reconnection task with
        exponential backoff and jitter.
        """
        logger.warning(
            "Publisher disconnected from MQTT broker (reason: %s).",
            reason_code,
        )
        if self._loop is not None:
            self._loop.call_soon_threadsafe(self._connected.clear)
            self._loop.call_soon_threadsafe(self._schedule_reconnect)

    def _schedule_reconnect(self) -> None:
        """Schedule the exponential backoff reconnection task."""
        if (
            self._reconnect_task is not None
            and not self._reconnect_task.done()
        ):
            return  # Already reconnecting
        self._reconnect_task = asyncio.ensure_future(self._reconnect_loop())

    def _schedule_flush(self) -> None:
        """Schedule the buffer flush task."""
        asyncio.ensure_future(self._flush_buffer())

    async def _reconnect_loop(self) -> None:
        """Attempt reconnection with exponential backoff and jitter.

        Starts at ``reconnect_base_delay_s`` and doubles the delay on each
        failed attempt, up to ``reconnect_max_delay_s``. A random jitter
        of ±25% is applied to each delay to avoid thundering herd.
        """
        delay = self._config.reconnect_base_delay_s

        while not self.is_connected:
            # Apply jitter: ±25% of the current delay
            jitter = delay * 0.25 * (2 * random.random() - 1)
            actual_delay = max(0.0, delay + jitter)

            logger.info(
                "Publisher reconnecting in %.2fs (base delay: %.2fs)...",
                actual_delay,
                delay,
            )
            await asyncio.sleep(actual_delay)

            if self.is_connected:
                break

            try:
                if self._client is not None:
                    self._client.reconnect()
            except (OSError, mqtt.WebsocketConnectionError) as exc:
                logger.warning("Reconnect attempt failed: %s", exc)

            # Exponential backoff
            delay = min(delay * 2, self._config.reconnect_max_delay_s)

        logger.info("Publisher reconnection successful.")

    async def _flush_buffer(self) -> None:
        """Flush buffered frames in FIFO order after reconnection.

        Only one flush operation runs at a time. If the connection is lost
        during flush, remaining frames stay in the buffer for the next
        reconnection.
        """
        if self._flushing:
            return
        self._flushing = True

        try:
            while self._buffer and self.is_connected:
                topic, payload = self._buffer.popleft()
                self._do_publish(topic, payload)
                # Yield control to avoid blocking the event loop
                await asyncio.sleep(0)
        finally:
            self._flushing = False


class SonarSubscriber:
    """Subscribes to sonar telemetry topics via MQTT.

    Connects to the MQTT broker and subscribes to a wildcard topic pattern
    (default: ``sonar/telemetry/+``) to receive messages from all devices.
    The ``messages()`` async iterator yields ``(topic, payload)`` tuples as
    messages arrive.

    Handles reconnection gracefully — when the broker connection is lost,
    the client will automatically reconnect with exponential backoff and
    re-subscribe to the configured topic pattern.
    """

    def __init__(
        self,
        config: MQTTConfig,
        topic_pattern: str = "sonar/telemetry/+",
    ) -> None:
        self._config = config
        self._topic_pattern = topic_pattern
        self._client: mqtt.Client | None = None
        self._message_queue: asyncio.Queue[tuple[str, bytes]] = asyncio.Queue()
        self._connected = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None

    @property
    def is_connected(self) -> bool:
        """Whether the subscriber is currently connected to the broker."""
        return self._connected.is_set()

    async def connect(self) -> None:
        """Connect to the MQTT broker and subscribe to the topic pattern.

        Sets up paho-mqtt callbacks, configures reconnection parameters,
        and initiates the connection. Waits until the connection is established
        and the subscription is confirmed before returning.
        """
        self._loop = asyncio.get_running_loop()

        self._client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            protocol=mqtt.MQTTv5,
        )

        # Configure authentication if provided
        if self._config.username is not None:
            self._client.username_pw_set(
                self._config.username,
                self._config.password,
            )

        # Configure TLS if enabled
        if self._config.tls_enabled:
            self._client.tls_set()

        # Configure reconnection with exponential backoff
        self._client.reconnect_delay_set(
            min_delay=int(self._config.reconnect_base_delay_s),
            max_delay=int(self._config.reconnect_max_delay_s),
        )

        # Set up callbacks
        self._client.on_connect = self._on_connect
        self._client.on_disconnect = self._on_disconnect
        self._client.on_message = self._on_message

        # Connect asynchronously
        self._client.connect_async(
            self._config.broker_host,
            self._config.broker_port,
        )
        self._client.loop_start()

        # Wait for connection to be established
        await self._connected.wait()

    def _on_connect(
        self,
        client: mqtt.Client,
        userdata: object,
        flags: mqtt.ConnectFlags,
        reason_code: mqtt.ReasonCode,
        properties: mqtt.Properties | None = None,
    ) -> None:
        """Callback invoked when connection to the broker is established.

        Subscribes to the configured topic pattern on every (re)connection
        so that subscriptions are restored after reconnection.
        """
        if reason_code == 0 or reason_code.is_failure is False:
            logger.info(
                "Connected to MQTT broker at %s:%d",
                self._config.broker_host,
                self._config.broker_port,
            )
            # Subscribe on every connect/reconnect
            client.subscribe(self._topic_pattern)
            # Signal that we are connected
            if self._loop is not None:
                self._loop.call_soon_threadsafe(self._connected.set)
        else:
            logger.error(
                "Connection failed with reason code: %s",
                reason_code,
            )

    def _on_disconnect(
        self,
        client: mqtt.Client,
        userdata: object,
        disconnect_flags: mqtt.DisconnectFlags,
        reason_code: mqtt.ReasonCode,
        properties: mqtt.Properties | None = None,
    ) -> None:
        """Callback invoked when disconnected from the broker.

        Clears the connected event. Paho-mqtt handles automatic reconnection
        via its internal loop when reconnect_on_failure is True (default).
        """
        logger.warning(
            "Disconnected from MQTT broker (reason: %s). Will reconnect.",
            reason_code,
        )
        if self._loop is not None:
            self._loop.call_soon_threadsafe(self._connected.clear)

    def _on_message(
        self,
        client: mqtt.Client,
        userdata: object,
        message: mqtt.MQTTMessage,
    ) -> None:
        """Callback invoked when a message is received.

        Puts the (topic, payload) tuple into the async queue for consumption
        by the messages() async iterator.
        """
        if self._loop is not None:
            self._loop.call_soon_threadsafe(
                self._message_queue.put_nowait,
                (message.topic, message.payload),
            )

    async def messages(self) -> AsyncIterator[tuple[str, bytes]]:
        """Async iterator that yields (topic, payload) tuples.

        Blocks until a message is available in the queue. Yields messages
        indefinitely as they arrive from the MQTT broker.

        Yields:
            Tuple of (topic: str, payload: bytes) for each received message.
        """
        while True:
            msg = await self._message_queue.get()
            yield msg

    async def disconnect(self) -> None:
        """Disconnect from the MQTT broker and stop the network loop."""
        if self._client is not None:
            self._client.loop_stop()
            self._client.disconnect()
            self._connected.clear()
            logger.info("Disconnected from MQTT broker.")
