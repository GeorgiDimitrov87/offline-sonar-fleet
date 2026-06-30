"""Unit tests for TimeSeriesStore.

Tests the VictoriaMetrics remote-write client including write/write_batch,
is_available health check, protobuf encoding, and error handling.
"""

from __future__ import annotations

import struct
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from src.storage.tsdb import DerivedMetrics, TimeSeriesStore, TimeSeriesStoreError


@pytest.fixture
def sample_metrics() -> DerivedMetrics:
    """Create sample DerivedMetrics for testing."""
    return DerivedMetrics(
        device_id="sensor-01",
        timestamp=datetime(2024, 6, 15, 12, 0, 0, tzinfo=timezone.utc),
        mean_intensity=0.75,
        ping_count=42,
        frame_rate=10.0,
    )


@pytest.fixture
def store() -> TimeSeriesStore:
    """Create a TimeSeriesStore instance for testing."""
    return TimeSeriesStore(endpoint="http://localhost:8428", timeout_s=2.0)


class TestDerivedMetrics:
    """Tests for the DerivedMetrics dataclass."""

    def test_create_derived_metrics(self) -> None:
        """Test basic creation of DerivedMetrics."""
        ts = datetime(2024, 1, 1, tzinfo=timezone.utc)
        m = DerivedMetrics(
            device_id="dev-1",
            timestamp=ts,
            mean_intensity=0.5,
            ping_count=10,
            frame_rate=5.0,
        )
        assert m.device_id == "dev-1"
        assert m.timestamp == ts
        assert m.mean_intensity == 0.5
        assert m.ping_count == 10
        assert m.frame_rate == 5.0

    def test_derived_metrics_equality(self) -> None:
        """Test DerivedMetrics equality comparison."""
        ts = datetime(2024, 1, 1, tzinfo=timezone.utc)
        m1 = DerivedMetrics("dev-1", ts, 0.5, 10, 5.0)
        m2 = DerivedMetrics("dev-1", ts, 0.5, 10, 5.0)
        assert m1 == m2


class TestTimeSeriesStoreInit:
    """Tests for TimeSeriesStore initialization."""

    def test_endpoint_trailing_slash_stripped(self) -> None:
        """Test that trailing slash is stripped from endpoint."""
        store = TimeSeriesStore(endpoint="http://host:8428/")
        assert store._write_url == "http://host:8428/api/v1/write"
        assert store._health_url == "http://host:8428/health"

    def test_default_timeout(self) -> None:
        """Test default timeout is 5.0 seconds."""
        store = TimeSeriesStore(endpoint="http://host:8428")
        assert store._timeout_s == 5.0

    def test_custom_timeout(self) -> None:
        """Test custom timeout is respected."""
        store = TimeSeriesStore(endpoint="http://host:8428", timeout_s=10.0)
        assert store._timeout_s == 10.0


class TestTimeSeriesStoreWrite:
    """Tests for write and write_batch methods."""

    @pytest.mark.asyncio
    async def test_write_sends_post_request(
        self, store: TimeSeriesStore, sample_metrics: DerivedMetrics
    ) -> None:
        """Test that write sends a POST to /api/v1/write."""
        mock_response = httpx.Response(204)
        with patch.object(store._client, "post", new_callable=AsyncMock) as mock_post:
            mock_post.return_value = mock_response
            await store.write(sample_metrics)

            mock_post.assert_called_once()
            call_kwargs = mock_post.call_args
            assert call_kwargs.kwargs["headers"]["Content-Type"] == "application/x-protobuf"
            assert call_kwargs.kwargs["headers"]["Content-Encoding"] == "snappy"
            assert call_kwargs.kwargs["headers"]["X-Prometheus-Remote-Write-Version"] == "0.1.0"

    @pytest.mark.asyncio
    async def test_write_batch_empty_list_is_noop(self, store: TimeSeriesStore) -> None:
        """Test that write_batch with empty list does nothing."""
        with patch.object(store._client, "post", new_callable=AsyncMock) as mock_post:
            await store.write_batch([])
            mock_post.assert_not_called()

    @pytest.mark.asyncio
    async def test_write_batch_multiple_metrics(
        self, store: TimeSeriesStore, sample_metrics: DerivedMetrics
    ) -> None:
        """Test that write_batch handles multiple metrics."""
        metrics = [
            sample_metrics,
            DerivedMetrics(
                device_id="sensor-02",
                timestamp=datetime(2024, 6, 15, 12, 0, 1, tzinfo=timezone.utc),
                mean_intensity=0.80,
                ping_count=100,
                frame_rate=15.0,
            ),
        ]
        mock_response = httpx.Response(204)
        with patch.object(store._client, "post", new_callable=AsyncMock) as mock_post:
            mock_post.return_value = mock_response
            await store.write_batch(metrics)
            mock_post.assert_called_once()

    @pytest.mark.asyncio
    async def test_write_raises_on_server_error(
        self, store: TimeSeriesStore, sample_metrics: DerivedMetrics
    ) -> None:
        """Test that write raises TimeSeriesStoreError on non-2xx status."""
        mock_response = httpx.Response(500, text="Internal Server Error")
        with patch.object(store._client, "post", new_callable=AsyncMock) as mock_post:
            mock_post.return_value = mock_response
            with pytest.raises(TimeSeriesStoreError) as exc_info:
                await store.write(sample_metrics)
            assert exc_info.value.status_code == 500
            assert "500" in str(exc_info.value)

    @pytest.mark.asyncio
    async def test_write_raises_on_client_error(
        self, store: TimeSeriesStore, sample_metrics: DerivedMetrics
    ) -> None:
        """Test that write raises TimeSeriesStoreError on 4xx status."""
        mock_response = httpx.Response(400, text="Bad Request")
        with patch.object(store._client, "post", new_callable=AsyncMock) as mock_post:
            mock_post.return_value = mock_response
            with pytest.raises(TimeSeriesStoreError) as exc_info:
                await store.write(sample_metrics)
            assert exc_info.value.status_code == 400

    @pytest.mark.asyncio
    async def test_write_raises_on_network_error(
        self, store: TimeSeriesStore, sample_metrics: DerivedMetrics
    ) -> None:
        """Test that write raises TimeSeriesStoreError on connection failure."""
        with patch.object(store._client, "post", new_callable=AsyncMock) as mock_post:
            mock_post.side_effect = httpx.ConnectError("Connection refused")
            with pytest.raises(TimeSeriesStoreError) as exc_info:
                await store.write(sample_metrics)
            assert "Connection refused" in str(exc_info.value)
            assert exc_info.value.status_code is None

    @pytest.mark.asyncio
    async def test_write_sets_available_on_success(
        self, store: TimeSeriesStore, sample_metrics: DerivedMetrics
    ) -> None:
        """Test that successful write sets internal _available flag."""
        mock_response = httpx.Response(204)
        with patch.object(store._client, "post", new_callable=AsyncMock) as mock_post:
            mock_post.return_value = mock_response
            assert store._available is False
            await store.write(sample_metrics)
            assert store._available is True

    @pytest.mark.asyncio
    async def test_write_clears_available_on_failure(
        self, store: TimeSeriesStore, sample_metrics: DerivedMetrics
    ) -> None:
        """Test that failed write clears internal _available flag."""
        store._available = True
        with patch.object(store._client, "post", new_callable=AsyncMock) as mock_post:
            mock_post.side_effect = httpx.ConnectError("Connection refused")
            with pytest.raises(TimeSeriesStoreError):
                await store.write(sample_metrics)
            assert store._available is False


class TestTimeSeriesStoreHealthCheck:
    """Tests for the is_available health check."""

    @pytest.mark.asyncio
    async def test_is_available_returns_true_on_success(
        self, store: TimeSeriesStore
    ) -> None:
        """Test is_available returns True on 200 response."""
        mock_response = httpx.Response(200, text="OK")
        with patch.object(store._client, "get", new_callable=AsyncMock) as mock_get:
            mock_get.return_value = mock_response
            result = await store.is_available
            assert result is True

    @pytest.mark.asyncio
    async def test_is_available_returns_false_on_server_error(
        self, store: TimeSeriesStore
    ) -> None:
        """Test is_available returns False on 5xx response."""
        mock_response = httpx.Response(503, text="Service Unavailable")
        with patch.object(store._client, "get", new_callable=AsyncMock) as mock_get:
            mock_get.return_value = mock_response
            result = await store.is_available
            assert result is False

    @pytest.mark.asyncio
    async def test_is_available_returns_false_on_network_error(
        self, store: TimeSeriesStore
    ) -> None:
        """Test is_available returns False on connection failure."""
        with patch.object(store._client, "get", new_callable=AsyncMock) as mock_get:
            mock_get.side_effect = httpx.ConnectError("Connection refused")
            result = await store.is_available
            assert result is False


class TestProtobufEncoding:
    """Tests for the internal protobuf encoding methods."""

    def test_encode_varint_single_byte(self) -> None:
        """Test varint encoding for values that fit in one byte."""
        assert TimeSeriesStore._encode_varint(0) == b"\x00"
        assert TimeSeriesStore._encode_varint(1) == b"\x01"
        assert TimeSeriesStore._encode_varint(127) == b"\x7f"

    def test_encode_varint_multi_byte(self) -> None:
        """Test varint encoding for values that need multiple bytes."""
        # 128 = 0x80 -> 0x80 0x01
        assert TimeSeriesStore._encode_varint(128) == b"\x80\x01"
        # 300 = 0x12C -> 0xAC 0x02
        assert TimeSeriesStore._encode_varint(300) == b"\xac\x02"

    def test_encode_label(self) -> None:
        """Test that label encoding produces valid protobuf."""
        result = TimeSeriesStore._encode_label("__name__", "test_metric")
        # Should contain both strings encoded as protobuf fields
        assert b"__name__" in result
        assert b"test_metric" in result

    def test_encode_sample_contains_value_and_timestamp(self) -> None:
        """Test that sample encoding contains both value and timestamp."""
        result = TimeSeriesStore._encode_sample(1.5, 1000)
        # Double 1.5 in little-endian
        expected_double = struct.pack("<d", 1.5)
        assert expected_double in result

    def test_encode_write_request_produces_bytes(
        self, sample_metrics: DerivedMetrics
    ) -> None:
        """Test that encode_write_request produces non-empty bytes."""
        store = TimeSeriesStore(endpoint="http://localhost:8428")
        result = store._encode_write_request([sample_metrics])
        assert isinstance(result, bytes)
        assert len(result) > 0

    def test_encode_write_request_multiple_metrics(self) -> None:
        """Test encoding multiple metrics produces larger output."""
        store = TimeSeriesStore(endpoint="http://localhost:8428")
        ts = datetime(2024, 1, 1, tzinfo=timezone.utc)
        m1 = DerivedMetrics("dev-1", ts, 0.5, 10, 5.0)
        m2 = DerivedMetrics("dev-2", ts, 0.8, 20, 10.0)

        single = store._encode_write_request([m1])
        double = store._encode_write_request([m1, m2])
        assert len(double) > len(single)


class TestTimeSeriesStoreClose:
    """Tests for graceful shutdown."""

    @pytest.mark.asyncio
    async def test_close_closes_client(self, store: TimeSeriesStore) -> None:
        """Test that close() closes the underlying HTTP client."""
        with patch.object(store._client, "aclose", new_callable=AsyncMock) as mock_close:
            await store.close()
            mock_close.assert_called_once()
