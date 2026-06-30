"""Time-series store client — writes metrics to VictoriaMetrics via remote-write.

Implements the Prometheus remote-write protocol (HTTP POST with
snappy-compressed protobuf) to persist DerivedMetrics from the processing
pipeline into VictoriaMetrics.

The TimeSeriesStore class provides:
- write(metrics): persist a single frame's DerivedMetrics
- write_batch(metrics): batch persist multiple DerivedMetrics
- is_available: health check via GET /health

Requirements referenced: 4.2
"""

from __future__ import annotations

import logging
import struct
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Sequence

import httpx
import snappy

logger = logging.getLogger(__name__)


@dataclass
class DerivedMetrics:
    """Computed metrics for a processed sonar frame.

    Attributes:
        device_id: Identifier of the originating edge device.
        timestamp: UTC timestamp of the acquisition.
        mean_intensity: Average intensity across all beams in the frame.
        ping_count: Cumulative ping count for this device.
        frame_rate: Frames per second (rolling window) for this device.
    """

    device_id: str
    timestamp: datetime
    mean_intensity: float
    ping_count: int
    frame_rate: float


class TimeSeriesStoreError(Exception):
    """Raised when a write to the time-series store fails."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class TimeSeriesStore:
    """Writes processed metrics to VictoriaMetrics via Prometheus remote-write.

    Uses the Prometheus remote-write API: HTTP POST to /api/v1/write
    with snappy-compressed protobuf payload.

    Args:
        endpoint: Base URL of VictoriaMetrics (e.g. "http://victoriametrics:8428").
        timeout_s: HTTP request timeout in seconds.
    """

    def __init__(self, endpoint: str, timeout_s: float = 5.0) -> None:
        self._endpoint = endpoint.rstrip("/")
        self._write_url = f"{self._endpoint}/api/v1/write"
        self._health_url = f"{self._endpoint}/health"
        self._timeout_s = timeout_s
        self._client = httpx.AsyncClient(timeout=timeout_s)
        self._available: bool = False

    async def write(self, metrics: DerivedMetrics) -> None:
        """Write a single DerivedMetrics instance to the time-series store.

        Serializes the metrics into Prometheus remote-write protobuf format,
        compresses with snappy, and POSTs to VictoriaMetrics.

        Args:
            metrics: The derived metrics to persist.

        Raises:
            TimeSeriesStoreError: If the write fails (network error, non-2xx
                response, etc.).
        """
        await self.write_batch([metrics])

    async def write_batch(self, metrics: list[DerivedMetrics] | Sequence[DerivedMetrics]) -> None:
        """Batch write multiple DerivedMetrics to the time-series store.

        Serializes all metrics into a single Prometheus remote-write request,
        compresses with snappy, and POSTs to VictoriaMetrics.

        Args:
            metrics: List of derived metrics to persist.

        Raises:
            TimeSeriesStoreError: If the write fails (network error, non-2xx
                response, etc.).
        """
        if not metrics:
            return

        payload = self._encode_write_request(metrics)
        compressed = snappy.compress(payload)

        try:
            response = await self._client.post(
                self._write_url,
                content=compressed,
                headers={
                    "Content-Type": "application/x-protobuf",
                    "Content-Encoding": "snappy",
                    "X-Prometheus-Remote-Write-Version": "0.1.0",
                },
            )
            if response.status_code < 200 or response.status_code >= 300:
                raise TimeSeriesStoreError(
                    f"Remote write failed with status {response.status_code}: "
                    f"{response.text[:200]}",
                    status_code=response.status_code,
                )
            self._available = True
        except httpx.HTTPError as exc:
            self._available = False
            raise TimeSeriesStoreError(
                f"Remote write request failed: {exc}"
            ) from exc

    @property
    async def is_available(self) -> bool:
        """Check if the time-series store is reachable.

        Performs a GET /health request to VictoriaMetrics.

        Returns:
            True if the store responds with a 2xx status, False otherwise.
        """
        try:
            response = await self._client.get(self._health_url)
            self._available = 200 <= response.status_code < 300
        except httpx.HTTPError:
            self._available = False
        return self._available

    async def close(self) -> None:
        """Close the underlying HTTP client."""
        await self._client.aclose()

    # --- Prometheus Remote-Write Protobuf Encoding ---
    #
    # The remote-write protocol uses a simple protobuf schema:
    #   WriteRequest { repeated TimeSeries timeseries = 1; }
    #   TimeSeries   { repeated Label labels = 1; repeated Sample samples = 2; }
    #   Label        { string name = 1; string value = 2; }
    #   Sample       { double value = 1; int64 timestamp = 2; }
    #
    # We encode this manually to avoid pulling in the full prometheus
    # protobuf definitions as a dependency.

    def _encode_write_request(
        self, metrics: list[DerivedMetrics] | Sequence[DerivedMetrics]
    ) -> bytes:
        """Encode metrics as a Prometheus remote-write WriteRequest protobuf.

        Each DerivedMetrics produces multiple time series:
        - sonar_mean_intensity{device_id="..."}
        - sonar_ping_count{device_id="..."}
        - sonar_frame_rate{device_id="..."}
        """
        timeseries_parts: list[bytes] = []

        for m in metrics:
            ts_ms = int(m.timestamp.timestamp() * 1000)

            # Mean intensity time series
            timeseries_parts.append(
                self._encode_timeseries(
                    labels=[
                        ("__name__", "sonar_mean_intensity"),
                        ("device_id", m.device_id),
                    ],
                    value=m.mean_intensity,
                    timestamp_ms=ts_ms,
                )
            )

            # Ping count time series
            timeseries_parts.append(
                self._encode_timeseries(
                    labels=[
                        ("__name__", "sonar_ping_count"),
                        ("device_id", m.device_id),
                    ],
                    value=float(m.ping_count),
                    timestamp_ms=ts_ms,
                )
            )

            # Frame rate time series
            timeseries_parts.append(
                self._encode_timeseries(
                    labels=[
                        ("__name__", "sonar_frame_rate"),
                        ("device_id", m.device_id),
                    ],
                    value=m.frame_rate,
                    timestamp_ms=ts_ms,
                )
            )

        # WriteRequest: field 1 (repeated TimeSeries)
        result = b""
        for ts in timeseries_parts:
            result += self._encode_field(1, 2, ts)  # field 1, wire type 2 (LEN)
        return result

    @staticmethod
    def _encode_timeseries(
        labels: list[tuple[str, str]],
        value: float,
        timestamp_ms: int,
    ) -> bytes:
        """Encode a single TimeSeries protobuf message.

        TimeSeries {
            repeated Label labels = 1;
            repeated Sample samples = 2;
        }
        """
        result = b""

        # Encode labels (field 1, wire type 2)
        for name, val in labels:
            label_bytes = TimeSeriesStore._encode_label(name, val)
            result += TimeSeriesStore._encode_field(1, 2, label_bytes)

        # Encode sample (field 2, wire type 2)
        sample_bytes = TimeSeriesStore._encode_sample(value, timestamp_ms)
        result += TimeSeriesStore._encode_field(2, 2, sample_bytes)

        return result

    @staticmethod
    def _encode_label(name: str, value: str) -> bytes:
        """Encode a Label protobuf message.

        Label { string name = 1; string value = 2; }
        """
        result = b""
        name_bytes = name.encode("utf-8")
        value_bytes = value.encode("utf-8")
        # name: field 1, wire type 2
        result += TimeSeriesStore._encode_field(1, 2, name_bytes)
        # value: field 2, wire type 2
        result += TimeSeriesStore._encode_field(2, 2, value_bytes)
        return result

    @staticmethod
    def _encode_sample(value: float, timestamp_ms: int) -> bytes:
        """Encode a Sample protobuf message.

        Sample { double value = 1; int64 timestamp = 2; }
        """
        result = b""
        # value: field 1, wire type 1 (64-bit / double)
        result += TimeSeriesStore._encode_varint((1 << 3) | 1)
        result += struct.pack("<d", value)
        # timestamp: field 2, wire type 0 (varint)
        result += TimeSeriesStore._encode_varint((2 << 3) | 0)
        result += TimeSeriesStore._encode_varint(
            TimeSeriesStore._zigzag_encode(timestamp_ms)
            if timestamp_ms < 0
            else timestamp_ms
        )
        return result

    @staticmethod
    def _encode_field(field_number: int, wire_type: int, data: bytes) -> bytes:
        """Encode a protobuf field with tag and length-delimited data."""
        tag = TimeSeriesStore._encode_varint((field_number << 3) | wire_type)
        length = TimeSeriesStore._encode_varint(len(data))
        return tag + length + data

    @staticmethod
    def _encode_varint(value: int) -> bytes:
        """Encode an unsigned integer as a protobuf varint."""
        parts: list[int] = []
        while value > 0x7F:
            parts.append((value & 0x7F) | 0x80)
            value >>= 7
        parts.append(value & 0x7F)
        return bytes(parts)

    @staticmethod
    def _zigzag_encode(value: int) -> int:
        """Encode a signed integer using zigzag encoding."""
        return (value << 1) ^ (value >> 63)
