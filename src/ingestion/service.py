"""Ingestion service — validates, deserializes, and forwards telemetry.

Receives (topic, payload) tuples from SonarSubscriber, validates the topic
against the expected regex pattern, deserializes the frame via
TelemetrySerializer, and forwards valid frames to the ProcessingService.

Exposes Prometheus counters for observability:
- ingestion_messages_received_total
- ingestion_messages_valid_total
- ingestion_messages_invalid_total
- ingestion_deserialization_errors_total
- ingestion_invalid_topic_total
"""

from __future__ import annotations

import logging
import re
from typing import TYPE_CHECKING

from prometheus_client import Counter

from src.telemetry.serialization import DeserializationError, TelemetrySerializer

if TYPE_CHECKING:
    from src.transport.mqtt_client import SonarSubscriber

logger = logging.getLogger(__name__)

# Topic validation regex per design spec
_VALID_TOPIC_RE = re.compile(r"^sonar/telemetry/[a-zA-Z0-9_-]+$")


class IngestionService:
    """Receives, validates, and forwards telemetry messages.

    The service consumes messages from a SonarSubscriber, validates the topic
    against the expected pattern, deserializes the protobuf payload, and
    forwards valid SonarFrames to the processing layer.

    Attributes:
        messages_received: Counter of all messages received (valid or not).
        messages_valid: Counter of successfully processed messages.
        messages_invalid: Counter of messages that failed validation or
            deserialization.
        deserialization_errors: Counter of deserialization failures.
        invalid_topic_count: Counter of messages discarded due to
            unrecognized topics.
    """

    # Prometheus counters
    messages_received: Counter = Counter(
        "ingestion_messages_received_total",
        "Total messages received by the ingestion service",
        ["topic"],
    )
    messages_valid: Counter = Counter(
        "ingestion_messages_valid_total",
        "Total messages successfully validated and forwarded",
        ["device_id"],
    )
    messages_invalid: Counter = Counter(
        "ingestion_messages_invalid_total",
        "Total messages that failed validation or deserialization",
        ["topic"],
    )
    deserialization_errors: Counter = Counter(
        "ingestion_deserialization_errors_total",
        "Total deserialization failures",
        ["device_id", "reason"],
    )
    invalid_topic_count: Counter = Counter(
        "ingestion_invalid_topic_total",
        "Total messages discarded due to unrecognized topics",
        ["topic"],
    )

    def __init__(self, subscriber: SonarSubscriber, processor: object) -> None:
        """Initialize the ingestion service.

        Args:
            subscriber: MQTT subscriber that yields (topic, payload) tuples.
            processor: Processing service with a ``process_frame(frame)``
                coroutine that accepts validated SonarFrame instances.
        """
        self._subscriber = subscriber
        self._processor = processor

    async def start(self) -> None:
        """Begin consuming messages from the MQTT subscriber.

        Iterates over the subscriber's message stream and processes each
        message through handle_message. Runs indefinitely until cancelled.
        """
        async for topic, payload in self._subscriber.messages():
            await self.handle_message(topic, payload)

    async def handle_message(self, topic: str, payload: bytes) -> None:
        """Validate topic, deserialize frame, and forward to processing.

        Processing flow:
        1. Increment messages_received counter.
        2. Validate the topic against the expected regex pattern.
        3. If invalid topic: increment invalid_topic_count, discard.
        4. Extract device_id from the topic.
        5. Deserialize the payload using TelemetrySerializer.
        6. If deserialization fails: record error with topic and device_id,
           increment deserialization_errors and messages_invalid.
        7. If successful: forward frame to processor, increment messages_valid.

        Args:
            topic: The MQTT topic the message was received on.
            payload: The raw bytes of the telemetry message.
        """
        self.messages_received.labels(topic=topic).inc()

        # Step 1: Validate topic
        if not self.is_valid_topic(topic):
            self.invalid_topic_count.labels(topic=topic).inc()
            logger.debug("Discarding message on unrecognized topic: %s", topic)
            return

        # Step 2: Extract device_id from topic
        device_id = self._extract_device_id(topic)

        # Step 3: Deserialize the payload
        try:
            frame = TelemetrySerializer.deserialize(
                data=payload,
                topic=topic,
                device_id=device_id,
            )
        except DeserializationError as exc:
            self.deserialization_errors.labels(
                device_id=exc.device_id or device_id or "unknown",
                reason=exc.reason,
            ).inc()
            self.messages_invalid.labels(topic=topic).inc()
            logger.warning(
                "Deserialization failed for topic=%s device_id=%s: %s",
                topic,
                device_id,
                exc.reason,
            )
            return

        # Step 4: Forward to processing
        self.messages_valid.labels(device_id=frame.device_id).inc()
        await self._processor.process_frame(frame)

    @staticmethod
    def is_valid_topic(topic: str) -> bool:
        """Check if topic matches the expected sonar telemetry pattern.

        Valid topics match: ``^sonar/telemetry/[a-zA-Z0-9_-]+$``

        Args:
            topic: The MQTT topic string to validate.

        Returns:
            True if the topic is valid, False otherwise.
        """
        return _VALID_TOPIC_RE.match(topic) is not None

    @staticmethod
    def _extract_device_id(topic: str) -> str:
        """Extract device_id from a validated topic string.

        Assumes the topic matches the pattern ``sonar/telemetry/{device_id}``.

        Args:
            topic: A validated MQTT topic string.

        Returns:
            The device_id portion of the topic.
        """
        # Topic format: sonar/telemetry/{device_id}
        parts = topic.split("/")
        return parts[2] if len(parts) >= 3 else ""
