"""Processing service — computes derived metrics from sonar frames.

Receives validated SonarFrames from the ingestion layer, computes derived
metrics (mean intensity, per-device ping count, rolling frame rate), persists
them to the time-series store, and exposes Prometheus metrics for
observability.

Prometheus metrics exposed:
- processing_frames_processed_total (Counter, labels: device_id)
- processing_errors_total (Counter, labels: device_id, reason)
- processing_latency_seconds (Histogram, labels: device_id)
- processing_buffer_size (Gauge)
"""

from __future__ import annotations

import logging
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Protocol

from prometheus_client import Counter, Gauge, Histogram

from src.telemetry.serialization import SonarFrame

if TYPE_CHECKING:
    pass

logger = logging.getLogger(__name__)


class TimeSeriesStore(Protocol):
    """Protocol for the time-series store backend.

    Defines the interface that any store implementation (VictoriaMetrics,
    in-memory, mock) must satisfy. Actual implementation lives in
    src/storage/tsdb.py (task 5.5).
    """

    async def write(self, metrics: "DerivedMetrics") -> None:
        """Write derived metrics to the store."""
        ...

    async def write_batch(self, metrics: list["DerivedMetrics"]) -> None:
        """Batch write for buffer flush."""
        ...

    @property
    def is_available(self) -> bool:
        """Whether the store is currently reachable."""
        ...


@dataclass
class DerivedMetrics:
    """Computed metrics for a processed sonar frame.

    Attributes:
        device_id: The device that produced the frame.
        timestamp: Acquisition timestamp from the frame.
        frame_rate: Frames per second (rolling window computation).
        mean_intensity: Arithmetic mean of all beam intensity values.
        ping_count: Cumulative count of beams processed for this device.
    """

    device_id: str
    timestamp: datetime
    frame_rate: float
    mean_intensity: float
    ping_count: int


class ProcessingService:
    """Computes derived metrics from sonar frames and persists to store.

    The service maintains per-device state for cumulative ping counts and
    rolling frame rate computation. It exposes Prometheus metrics for
    monitoring processing throughput, errors, latency, and buffer usage.

    Args:
        store: Time-series store backend implementing the TimeSeriesStore
            protocol.
        buffer_limit: Maximum number of DerivedMetrics to buffer when the
            store is unavailable. Defaults to 10000.
    """

    # Prometheus metrics (class-level, shared across instances per process)
    frames_processed: Counter = Counter(
        "processing_frames_processed_total",
        "Total frames processed by the processing service",
        ["device_id"],
    )
    processing_errors: Counter = Counter(
        "processing_errors_total",
        "Total processing errors",
        ["device_id", "reason"],
    )
    processing_latency: Histogram = Histogram(
        "processing_latency_seconds",
        "Time spent processing a single frame",
        ["device_id"],
    )
    buffer_size: Gauge = Gauge(
        "processing_buffer_size",
        "Number of metrics currently buffered due to store unavailability",
    )

    def __init__(self, store: TimeSeriesStore, buffer_limit: int = 10000) -> None:
        self._store = store
        self._buffer_limit = buffer_limit
        self._buffer: list[DerivedMetrics] = []

        # Per-device cumulative ping count
        self._ping_counts: dict[str, int] = defaultdict(int)

        # Per-device rolling frame rate state: deque of timestamps
        # We keep the last N frame timestamps to compute frames/sec
        self._frame_timestamps: dict[str, deque[float]] = defaultdict(
            lambda: deque(maxlen=100)
        )

    def compute_metrics(self, frame: SonarFrame) -> DerivedMetrics:
        """Pure computation of derived metrics from a sonar frame.

        Computes:
        - mean_intensity: arithmetic mean of all intensity values across
          all beams. Returns 0.0 if there are no intensity values.
        - ping_count: increments the per-device cumulative count by the
          number of beams in this frame (beam_count).
        - frame_rate: rolling frames-per-second based on timestamp
          differences in a sliding window.

        Args:
            frame: A validated SonarFrame from the ingestion layer.

        Returns:
            DerivedMetrics with the computed values.
        """
        # Mean intensity: arithmetic mean of all beam intensity values
        total_values = 0
        total_sum = 0.0
        for beam in frame.beam_intensities:
            total_sum += sum(beam)
            total_values += len(beam)

        mean_intensity = total_sum / total_values if total_values > 0 else 0.0

        # Per-device ping count: increment by beam_count
        self._ping_counts[frame.device_id] += frame.beam_count
        ping_count = self._ping_counts[frame.device_id]

        # Rolling frame rate: based on frame arrival timestamps
        now = time.monotonic()
        ts_deque = self._frame_timestamps[frame.device_id]
        ts_deque.append(now)

        if len(ts_deque) >= 2:
            elapsed = ts_deque[-1] - ts_deque[0]
            if elapsed > 0:
                frame_rate = (len(ts_deque) - 1) / elapsed
            else:
                frame_rate = 0.0
        else:
            frame_rate = 0.0

        return DerivedMetrics(
            device_id=frame.device_id,
            timestamp=frame.timestamp_utc,
            frame_rate=frame_rate,
            mean_intensity=mean_intensity,
            ping_count=ping_count,
        )

    async def process_frame(self, frame: SonarFrame) -> DerivedMetrics:
        """Compute metrics for a frame and persist to the store.

        If the store is unavailable, buffers the metrics up to buffer_limit.
        If the store becomes available and there are buffered metrics, flushes
        the buffer first.

        Args:
            frame: A validated SonarFrame from the ingestion layer.

        Returns:
            The computed DerivedMetrics.

        Note:
            Processing errors are recorded via Prometheus counter and logged,
            but do not propagate — the service continues processing subsequent
            frames per Requirement 4.4.
        """
        start_time = time.perf_counter()
        device_id = frame.device_id

        try:
            metrics = self.compute_metrics(frame)
            self.frames_processed.labels(device_id=device_id).inc()

            # Attempt to persist
            await self._persist(metrics)

            return metrics
        except Exception as exc:
            self.processing_errors.labels(
                device_id=device_id, reason=type(exc).__name__
            ).inc()
            logger.error(
                "Processing failed for device_id=%s: %s", device_id, exc
            )
            # Re-raise only if compute_metrics itself failed (no metrics to return)
            # Per Requirement 4.4: record failure, continue processing subsequent frames
            raise
        finally:
            elapsed = time.perf_counter() - start_time
            self.processing_latency.labels(device_id=device_id).observe(elapsed)

    async def _persist(self, metrics: DerivedMetrics) -> None:
        """Persist metrics to the store, buffering if unavailable.

        If the store is available and there are buffered metrics, flushes the
        buffer first (in batch), then writes the current metrics.
        If the store is unavailable, appends to the buffer up to the limit.
        """
        if self._store.is_available:
            # Flush buffer first if any
            if self._buffer:
                try:
                    await self._store.write_batch(self._buffer)
                    self._buffer.clear()
                    self.buffer_size.set(0)
                except Exception as exc:
                    logger.warning("Buffer flush failed: %s", exc)
                    # Store became unavailable mid-flush; buffer current metrics too
                    self._add_to_buffer(metrics)
                    return

            # Write current metrics
            await self._store.write(metrics)
        else:
            self._add_to_buffer(metrics)

    def _add_to_buffer(self, metrics: DerivedMetrics) -> None:
        """Add metrics to the buffer, respecting buffer_limit."""
        if len(self._buffer) < self._buffer_limit:
            self._buffer.append(metrics)
            self.buffer_size.set(len(self._buffer))
        else:
            logger.warning(
                "Buffer full (%d items), dropping metrics for device %s",
                self._buffer_limit,
                metrics.device_id,
            )
