"""Property-based tests for MQTT transport layer.

Tests correctness properties from the NanoT Sonar Fleet design document
using Hypothesis for input generation.
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock

from hypothesis import given, settings
from hypothesis import strategies as st

from src.ingestion.service import IngestionService
from src.transport.mqtt_client import MQTTConfig, SonarPublisher


# Strategy for valid device_id strings: [a-zA-Z0-9_-]+
_valid_device_ids = st.text(
    alphabet=st.sampled_from(
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
    ),
    min_size=1,
    max_size=64,
)


class TestMQTTTopicEncodesDeviceIdentity:
    """Property 7: MQTT Topic Encodes Device Identity.

    *For any* valid device_id string matching [a-zA-Z0-9_-]+, the MQTT topic
    returned by ``SonarPublisher.topic_for_device(device_id)`` SHALL be in
    the format ``sonar/telemetry/{device_id}``, contain the exact device_id,
    and be round-trippable (the device_id can be extracted from the topic).

    **Validates: Requirements 3.1**
    """

    @given(device_id=_valid_device_ids)
    @settings(max_examples=200)
    def test_topic_format(self, device_id: str) -> None:
        """The topic is in the format sonar/telemetry/{device_id}.

        **Validates: Requirements 3.1**
        """
        topic = SonarPublisher.topic_for_device(device_id)
        assert topic == f"sonar/telemetry/{device_id}", (
            f"Expected topic 'sonar/telemetry/{device_id}', got '{topic}'"
        )

    @given(device_id=_valid_device_ids)
    @settings(max_examples=200)
    def test_topic_contains_device_id(self, device_id: str) -> None:
        """The topic contains the exact device_id that was passed in.

        **Validates: Requirements 3.1**
        """
        topic = SonarPublisher.topic_for_device(device_id)
        assert device_id in topic, (
            f"device_id '{device_id}' not found in topic '{topic}'"
        )

    @given(device_id=_valid_device_ids)
    @settings(max_examples=200)
    def test_topic_round_trip(self, device_id: str) -> None:
        """The device_id can be extracted from the topic (round-trip).

        **Validates: Requirements 3.1**
        """
        topic = SonarPublisher.topic_for_device(device_id)

        # Extract device_id by splitting on the known prefix
        prefix = "sonar/telemetry/"
        assert topic.startswith(prefix), (
            f"Topic '{topic}' does not start with '{prefix}'"
        )
        extracted_device_id = topic[len(prefix):]
        assert extracted_device_id == device_id, (
            f"Round-trip failed: input '{device_id}', "
            f"extracted '{extracted_device_id}'"
        )


# Strategies for generating invalid topic strings
# Invalid topics are any strings that do NOT match ^sonar/telemetry/[a-zA-Z0-9_-]+$

# Strategy: completely empty string
_empty_topics = st.just("")

# Strategy: wrong prefix (not starting with "sonar/telemetry/")
_wrong_prefix_topics = st.text(min_size=1, max_size=100).filter(
    lambda s: not s.startswith("sonar/telemetry/")
)

# Strategy: correct prefix but empty device_id portion
_empty_device_id_topics = st.just("sonar/telemetry/")

# Strategy: correct prefix but device_id contains invalid chars (not [a-zA-Z0-9_-])
_invalid_device_chars = st.text(
    alphabet=st.sampled_from("!@#$%^&*()+=[]{}|;:',.<>?/ \t\n\"\\`~"),
    min_size=1,
    max_size=32,
).map(lambda s: f"sonar/telemetry/{s}")

# Strategy: correct prefix with valid device_id but extra path segments
_extra_segments_topics = st.text(
    alphabet=st.sampled_from(
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
    ),
    min_size=1,
    max_size=16,
).flatmap(
    lambda device_id: st.text(
        alphabet=st.sampled_from(
            "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
        ),
        min_size=1,
        max_size=16,
    ).map(lambda extra: f"sonar/telemetry/{device_id}/{extra}")
)

# Strategy: other sonar topics (status, control) that are not telemetry
_other_sonar_topics = st.text(
    alphabet=st.sampled_from(
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
    ),
    min_size=1,
    max_size=16,
).flatmap(
    lambda device_id: st.sampled_from(["status", "control", "command", "config"]).map(
        lambda channel: f"sonar/{channel}/{device_id}"
    )
)

# Combined strategy: all invalid topics
_invalid_topics = st.one_of(
    _empty_topics,
    _wrong_prefix_topics,
    _empty_device_id_topics,
    _invalid_device_chars,
    _extra_segments_topics,
    _other_sonar_topics,
)


class TestUnrecognizedTopicDiscard:
    """Property 9: Unrecognized Topic Discard.

    *For any* MQTT topic string that does not match the pattern
    ``sonar/telemetry/{valid_device_id}`` (where valid_device_id matches
    ``[a-zA-Z0-9_-]+``), the Ingestion_Service SHALL discard the message
    (processor not called) and the invalid_topic_count metric SHALL
    increment by one.

    **Validates: Requirements 3.6**
    """

    @given(topic=_invalid_topics)
    @settings(max_examples=200)
    def test_invalid_topic_is_rejected(self, topic: str) -> None:
        """is_valid_topic returns False for any invalid topic string.

        **Validates: Requirements 3.6**
        """
        assert IngestionService.is_valid_topic(topic) is False, (
            f"Expected topic '{topic!r}' to be invalid, but is_valid_topic "
            f"returned True"
        )

    @given(topic=_invalid_topics)
    @settings(max_examples=200)
    def test_invalid_topic_discards_message(self, topic: str) -> None:
        """handle_message discards messages on invalid topics without
        calling the processor.

        **Validates: Requirements 3.6**
        """
        # Set up mocks
        mock_subscriber = MagicMock()
        mock_processor = AsyncMock()

        service = IngestionService(
            subscriber=mock_subscriber, processor=mock_processor
        )

        # Run handle_message
        asyncio.run(service.handle_message(topic, b"\x00\x01\x02"))

        # Processor should NOT have been called (message discarded)
        mock_processor.process_frame.assert_not_called()

    @given(topic=_invalid_topics)
    @settings(max_examples=200)
    def test_invalid_topic_increments_counter(self, topic: str) -> None:
        """handle_message increments invalid_topic_count for invalid topics.

        **Validates: Requirements 3.6**
        """
        # Set up mocks
        mock_subscriber = MagicMock()
        mock_processor = AsyncMock()

        service = IngestionService(
            subscriber=mock_subscriber, processor=mock_processor
        )

        # Get counter value before
        before = service.invalid_topic_count.labels(topic=topic)._value.get()

        # Run handle_message
        asyncio.run(service.handle_message(topic, b"\x00\x01\x02"))

        # Get counter value after
        after = service.invalid_topic_count.labels(topic=topic)._value.get()

        # Counter should have incremented by exactly 1
        assert after - before == 1.0, (
            f"Expected invalid_topic_count to increment by 1 for "
            f"topic '{topic!r}', but got delta={after - before}"
        )


# --- Property 8: MQTT Buffer Retention During Disconnect ---

# Strategy for buffer_size: small values to keep tests fast, but enough to exercise the deque behavior
_buffer_sizes = st.integers(min_value=1, max_value=100)

# Strategy for frame payloads: unique byte sequences to identify frames
_frame_payloads = st.binary(min_size=1, max_size=128)

# Strategy for number of frames to publish (can exceed buffer_size)
_frame_counts = st.integers(min_value=1, max_value=200)


class TestMQTTBufferRetentionDuringDisconnect:
    """Property 8: MQTT Buffer Retention During Disconnect.

    *For any* sequence of SonarFrames produced while the MQTT broker is
    unavailable, if the sequence length is at most the configured buffer_size,
    then ALL frames SHALL be retained in the buffer. If the sequence exceeds
    buffer_size, exactly buffer_size most-recent frames SHALL be retained.

    **Validates: Requirements 3.4**
    """

    @given(
        buffer_size=_buffer_sizes,
        payloads=st.lists(_frame_payloads, min_size=1, max_size=200),
    )
    @settings(max_examples=200)
    def test_buffer_retains_all_when_within_limit(
        self, buffer_size: int, payloads: list[bytes]
    ) -> None:
        """When frame count <= buffer_size, ALL frames are retained.

        **Validates: Requirements 3.4**
        """
        config = MQTTConfig(broker_host="localhost", buffer_size=buffer_size)
        publisher = SonarPublisher(config)

        # Publisher is not connected (never called connect), so all publishes buffer
        assert not publisher.is_connected

        # Publish frames while disconnected
        loop = asyncio.new_event_loop()
        try:
            for i, payload in enumerate(payloads):
                loop.run_until_complete(
                    publisher.publish(f"device-{i}", payload)
                )
        finally:
            loop.close()

        n = len(payloads)
        if n <= buffer_size:
            # All frames should be retained
            assert publisher.buffered_count == n, (
                f"Expected all {n} frames retained (buffer_size={buffer_size}), "
                f"but got {publisher.buffered_count}"
            )

    @given(
        buffer_size=_buffer_sizes,
        payloads=st.lists(_frame_payloads, min_size=2, max_size=200),
    )
    @settings(max_examples=200)
    def test_buffer_retains_most_recent_when_exceeds_limit(
        self, buffer_size: int, payloads: list[bytes]
    ) -> None:
        """When frame count > buffer_size, exactly buffer_size most-recent
        frames are retained.

        **Validates: Requirements 3.4**
        """
        # Only run this test when we actually exceed the buffer
        n = len(payloads)
        if n <= buffer_size:
            return  # skip, handled by other test

        config = MQTTConfig(broker_host="localhost", buffer_size=buffer_size)
        publisher = SonarPublisher(config)

        assert not publisher.is_connected

        # Publish all frames while disconnected
        loop = asyncio.new_event_loop()
        try:
            for i, payload in enumerate(payloads):
                loop.run_until_complete(
                    publisher.publish(f"device-{i}", payload)
                )
        finally:
            loop.close()

        # Buffer should contain exactly buffer_size frames
        assert publisher.buffered_count == buffer_size, (
            f"Expected exactly {buffer_size} frames in buffer after "
            f"publishing {n} frames, but got {publisher.buffered_count}"
        )

    @given(
        buffer_size=_buffer_sizes,
        payloads=st.lists(_frame_payloads, min_size=2, max_size=200),
    )
    @settings(max_examples=200)
    def test_buffer_contains_most_recent_frames(
        self, buffer_size: int, payloads: list[bytes]
    ) -> None:
        """When buffer overflows, the retained frames are the most-recent ones
        (oldest are dropped by the deque).

        **Validates: Requirements 3.4**
        """
        n = len(payloads)
        if n <= buffer_size:
            return  # skip, only testing overflow case

        config = MQTTConfig(broker_host="localhost", buffer_size=buffer_size)
        publisher = SonarPublisher(config)

        assert not publisher.is_connected

        # Publish all frames while disconnected
        loop = asyncio.new_event_loop()
        try:
            for i, payload in enumerate(payloads):
                loop.run_until_complete(
                    publisher.publish(f"device-{i}", payload)
                )
        finally:
            loop.close()

        # The buffer (deque) should contain the last buffer_size frames
        # Access internal buffer to verify contents
        buffered_items = list(publisher._buffer)
        expected_items = [
            (f"sonar/telemetry/device-{i}", payloads[i])
            for i in range(n - buffer_size, n)
        ]

        assert buffered_items == expected_items, (
            f"Buffer should contain the {buffer_size} most-recent frames. "
            f"Expected topics from device-{n - buffer_size} to device-{n - 1}, "
            f"but got different contents."
        )
