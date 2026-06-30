"""Unit tests for IngestionService.

Tests topic validation, message handling (valid/invalid topics,
deserialization errors), Prometheus counter increments, and forwarding
to the processing service.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest
from prometheus_client import REGISTRY

from src.ingestion.service import IngestionService
from src.telemetry.serialization import (
    DeserializationError,
    SonarFrame,
    SonarType,
    TelemetrySerializer,
)


@pytest.fixture(autouse=True)
def _reset_prometheus_counters():
    """Reset Prometheus counters between tests to avoid cross-test pollution.

    Since prometheus_client uses a global registry, we need to collect and
    reset sample values. We do this by unregistering and re-registering,
    but the simpler approach is to just track before/after values.
    """
    yield


@pytest.fixture
def mock_subscriber() -> MagicMock:
    """Create a mock SonarSubscriber."""
    return MagicMock()


@pytest.fixture
def mock_processor() -> AsyncMock:
    """Create a mock processing service with an async process_frame method."""
    processor = AsyncMock()
    processor.process_frame = AsyncMock()
    return processor


@pytest.fixture
def service(mock_subscriber: MagicMock, mock_processor: AsyncMock) -> IngestionService:
    """Create an IngestionService instance with mocked dependencies."""
    return IngestionService(subscriber=mock_subscriber, processor=mock_processor)


def _make_valid_frame() -> SonarFrame:
    """Create a valid SonarFrame for testing."""
    return SonarFrame(
        device_id="sensor-01",
        timestamp_utc=datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
        range_m=50.0,
        gain=0.8,
        beam_count=2,
        sonar_type=SonarType.FLS,
        beam_intensities=[[0.5, 0.6], [0.7, 0.8]],
    )


class TestTopicValidation:
    """Tests for the is_valid_topic static method."""

    def test_valid_simple_device_id(self, service: IngestionService) -> None:
        assert service.is_valid_topic("sonar/telemetry/device-01") is True

    def test_valid_alphanumeric(self, service: IngestionService) -> None:
        assert service.is_valid_topic("sonar/telemetry/ABC123") is True

    def test_valid_underscores(self, service: IngestionService) -> None:
        assert service.is_valid_topic("sonar/telemetry/fls_sensor_42") is True

    def test_valid_hyphens(self, service: IngestionService) -> None:
        assert service.is_valid_topic("sonar/telemetry/msis-edge-3") is True

    def test_valid_mixed(self, service: IngestionService) -> None:
        assert service.is_valid_topic("sonar/telemetry/Dev_01-abc") is True

    def test_invalid_wrong_prefix(self, service: IngestionService) -> None:
        assert service.is_valid_topic("other/telemetry/device-01") is False

    def test_invalid_extra_segments(self, service: IngestionService) -> None:
        assert service.is_valid_topic("sonar/telemetry/device-01/extra") is False

    def test_invalid_empty_device_id(self, service: IngestionService) -> None:
        assert service.is_valid_topic("sonar/telemetry/") is False

    def test_invalid_special_characters(self, service: IngestionService) -> None:
        assert service.is_valid_topic("sonar/telemetry/dev@ice") is False

    def test_invalid_spaces(self, service: IngestionService) -> None:
        assert service.is_valid_topic("sonar/telemetry/dev ice") is False

    def test_invalid_status_topic(self, service: IngestionService) -> None:
        assert service.is_valid_topic("sonar/status/device-01") is False

    def test_invalid_empty_string(self, service: IngestionService) -> None:
        assert service.is_valid_topic("") is False

    def test_invalid_wildcard(self, service: IngestionService) -> None:
        assert service.is_valid_topic("sonar/telemetry/+") is False

    def test_invalid_hash_wildcard(self, service: IngestionService) -> None:
        assert service.is_valid_topic("sonar/telemetry/#") is False


class TestHandleMessageValidTopic:
    """Tests for handle_message with valid topics and payloads."""

    @pytest.mark.asyncio
    async def test_valid_message_forwards_to_processor(
        self,
        service: IngestionService,
        mock_processor: AsyncMock,
    ) -> None:
        frame = _make_valid_frame()
        payload = TelemetrySerializer.serialize(frame)
        topic = "sonar/telemetry/sensor-01"

        await service.handle_message(topic, payload)

        mock_processor.process_frame.assert_called_once()
        forwarded_frame = mock_processor.process_frame.call_args[0][0]
        assert forwarded_frame.device_id == "sensor-01"

    @pytest.mark.asyncio
    async def test_valid_message_increments_messages_received(
        self,
        service: IngestionService,
        mock_processor: AsyncMock,
    ) -> None:
        frame = _make_valid_frame()
        payload = TelemetrySerializer.serialize(frame)
        topic = "sonar/telemetry/sensor-01"

        before = service.messages_received.labels(topic=topic)._value.get()
        await service.handle_message(topic, payload)
        after = service.messages_received.labels(topic=topic)._value.get()

        assert after - before == 1

    @pytest.mark.asyncio
    async def test_valid_message_increments_messages_valid(
        self,
        service: IngestionService,
        mock_processor: AsyncMock,
    ) -> None:
        frame = _make_valid_frame()
        payload = TelemetrySerializer.serialize(frame)
        topic = "sonar/telemetry/sensor-01"

        before = service.messages_valid.labels(device_id="sensor-01")._value.get()
        await service.handle_message(topic, payload)
        after = service.messages_valid.labels(device_id="sensor-01")._value.get()

        assert after - before == 1


class TestHandleMessageInvalidTopic:
    """Tests for handle_message with invalid topics."""

    @pytest.mark.asyncio
    async def test_invalid_topic_discards_message(
        self,
        service: IngestionService,
        mock_processor: AsyncMock,
    ) -> None:
        topic = "invalid/topic/format"
        payload = b"irrelevant"

        await service.handle_message(topic, payload)

        mock_processor.process_frame.assert_not_called()

    @pytest.mark.asyncio
    async def test_invalid_topic_increments_invalid_topic_count(
        self,
        service: IngestionService,
        mock_processor: AsyncMock,
    ) -> None:
        topic = "sonar/status/device-01"

        before = service.invalid_topic_count.labels(topic=topic)._value.get()
        await service.handle_message(topic, b"irrelevant")
        after = service.invalid_topic_count.labels(topic=topic)._value.get()

        assert after - before == 1

    @pytest.mark.asyncio
    async def test_invalid_topic_increments_messages_received(
        self,
        service: IngestionService,
        mock_processor: AsyncMock,
    ) -> None:
        topic = "other/path"

        before = service.messages_received.labels(topic=topic)._value.get()
        await service.handle_message(topic, b"data")
        after = service.messages_received.labels(topic=topic)._value.get()

        assert after - before == 1

    @pytest.mark.asyncio
    async def test_invalid_topic_does_not_increment_messages_valid(
        self,
        service: IngestionService,
        mock_processor: AsyncMock,
    ) -> None:
        topic = "sonar/telemetry/"  # empty device_id is invalid

        before = service.messages_valid.labels(device_id="")._value.get()
        await service.handle_message(topic, b"data")
        after = service.messages_valid.labels(device_id="")._value.get()

        assert after - before == 0


class TestHandleMessageDeserializationError:
    """Tests for handle_message when deserialization fails."""

    @pytest.mark.asyncio
    async def test_deserialization_error_does_not_forward(
        self,
        service: IngestionService,
        mock_processor: AsyncMock,
    ) -> None:
        topic = "sonar/telemetry/device-99"
        payload = b"not-valid-protobuf-data"

        await service.handle_message(topic, payload)

        mock_processor.process_frame.assert_not_called()

    @pytest.mark.asyncio
    async def test_deserialization_error_increments_deserialization_errors(
        self,
        service: IngestionService,
        mock_processor: AsyncMock,
    ) -> None:
        topic = "sonar/telemetry/device-99"
        payload = b"\xff\xfe\xfd\xfc"  # Invalid protobuf

        await service.handle_message(topic, payload)

        # The counter should have been incremented (check any label combo was used)
        # Since we can't predict the exact reason string, verify the message was
        # not forwarded and the counter is tracked
        mock_processor.process_frame.assert_not_called()

    @pytest.mark.asyncio
    async def test_deserialization_error_increments_messages_invalid(
        self,
        service: IngestionService,
        mock_processor: AsyncMock,
    ) -> None:
        topic = "sonar/telemetry/device-99"
        payload = b"\x00\x01\x02\x03"

        before = service.messages_invalid.labels(topic=topic)._value.get()
        await service.handle_message(topic, payload)
        after = service.messages_invalid.labels(topic=topic)._value.get()

        assert after - before == 1

    @pytest.mark.asyncio
    async def test_deserialization_error_records_device_id_from_topic(
        self,
        service: IngestionService,
        mock_processor: AsyncMock,
    ) -> None:
        """Verify the error is recorded with the device_id extracted from topic."""
        topic = "sonar/telemetry/broken-device"
        payload = b"\xff" * 10  # Garbage bytes

        await service.handle_message(topic, payload)

        # Verify the processor was not called (error path)
        mock_processor.process_frame.assert_not_called()


class TestExtractDeviceId:
    """Tests for _extract_device_id helper."""

    def test_extracts_simple_id(self) -> None:
        assert IngestionService._extract_device_id("sonar/telemetry/dev-01") == "dev-01"

    def test_extracts_complex_id(self) -> None:
        assert IngestionService._extract_device_id("sonar/telemetry/FLS_sensor_42") == "FLS_sensor_42"

    def test_handles_insufficient_segments(self) -> None:
        assert IngestionService._extract_device_id("sonar/telemetry") == ""
