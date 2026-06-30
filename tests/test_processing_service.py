"""Unit tests for the ProcessingService.

Tests cover:
- compute_metrics: mean_intensity calculation, ping_count increments, frame_rate computation
- process_frame: persistence to store, error handling, Prometheus metric updates
- Buffer behavior when store is unavailable
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, PropertyMock

import pytest

from src.processing.service import DerivedMetrics, ProcessingService
from src.telemetry.serialization import SonarFrame, SonarType


class FakeStore:
    """A fake TimeSeriesStore for testing."""

    def __init__(self, available: bool = True) -> None:
        self._available = available
        self.written: list[DerivedMetrics] = []
        self.batch_written: list[list[DerivedMetrics]] = []

    async def write(self, metrics: DerivedMetrics) -> None:
        self.written.append(metrics)

    async def write_batch(self, metrics: list[DerivedMetrics]) -> None:
        self.batch_written.append(list(metrics))

    @property
    def is_available(self) -> bool:
        return self._available

    def set_available(self, available: bool) -> None:
        self._available = available


def _make_frame(
    device_id: str = "device-1",
    beam_intensities: list[list[float]] | None = None,
    beam_count: int | None = None,
    sonar_type: SonarType = SonarType.FLS,
) -> SonarFrame:
    """Helper to create a SonarFrame for testing."""
    if beam_intensities is None:
        beam_intensities = [[1.0, 2.0, 3.0], [4.0, 5.0, 6.0]]
    if beam_count is None:
        beam_count = len(beam_intensities)
    return SonarFrame(
        device_id=device_id,
        timestamp_utc=datetime(2024, 6, 15, 12, 0, 0, tzinfo=timezone.utc),
        range_m=50.0,
        gain=0.8,
        beam_count=beam_count,
        sonar_type=sonar_type,
        beam_intensities=beam_intensities,
    )


class TestComputeMetrics:
    """Tests for ProcessingService.compute_metrics."""

    def test_mean_intensity_basic(self) -> None:
        """Mean intensity is the arithmetic mean of all beam values."""
        store = FakeStore()
        svc = ProcessingService(store=store)

        # [[1, 2, 3], [4, 5, 6]] -> sum=21, count=6, mean=3.5
        frame = _make_frame(beam_intensities=[[1.0, 2.0, 3.0], [4.0, 5.0, 6.0]])
        metrics = svc.compute_metrics(frame)
        assert metrics.mean_intensity == pytest.approx(3.5)

    def test_mean_intensity_single_beam(self) -> None:
        """Single beam with multiple samples."""
        store = FakeStore()
        svc = ProcessingService(store=store)

        frame = _make_frame(beam_intensities=[[10.0, 20.0, 30.0]])
        metrics = svc.compute_metrics(frame)
        assert metrics.mean_intensity == pytest.approx(20.0)

    def test_mean_intensity_empty_beams(self) -> None:
        """Empty beam_intensities returns 0.0."""
        store = FakeStore()
        svc = ProcessingService(store=store)

        frame = _make_frame(beam_intensities=[], beam_count=0)
        metrics = svc.compute_metrics(frame)
        assert metrics.mean_intensity == 0.0

    def test_mean_intensity_empty_samples(self) -> None:
        """Beams with empty sample lists returns 0.0."""
        store = FakeStore()
        svc = ProcessingService(store=store)

        frame = _make_frame(beam_intensities=[[], []], beam_count=2)
        metrics = svc.compute_metrics(frame)
        assert metrics.mean_intensity == 0.0

    def test_ping_count_increments_by_beam_count(self) -> None:
        """ping_count increments by beam_count for each frame processed."""
        store = FakeStore()
        svc = ProcessingService(store=store)

        frame1 = _make_frame(beam_intensities=[[1.0], [2.0], [3.0]], beam_count=3)
        metrics1 = svc.compute_metrics(frame1)
        assert metrics1.ping_count == 3

        frame2 = _make_frame(beam_intensities=[[1.0], [2.0]], beam_count=2)
        metrics2 = svc.compute_metrics(frame2)
        assert metrics2.ping_count == 5  # 3 + 2

    def test_ping_count_per_device(self) -> None:
        """ping_count is tracked per device independently."""
        store = FakeStore()
        svc = ProcessingService(store=store)

        frame_a = _make_frame(device_id="dev-a", beam_count=4)
        frame_b = _make_frame(device_id="dev-b", beam_count=7)

        metrics_a = svc.compute_metrics(frame_a)
        metrics_b = svc.compute_metrics(frame_b)

        assert metrics_a.ping_count == 4
        assert metrics_b.ping_count == 7

    def test_frame_rate_first_frame_is_zero(self) -> None:
        """Frame rate is 0.0 for the first frame (no elapsed time)."""
        store = FakeStore()
        svc = ProcessingService(store=store)

        frame = _make_frame()
        metrics = svc.compute_metrics(frame)
        assert metrics.frame_rate == 0.0

    def test_frame_rate_increases_with_frames(self) -> None:
        """Frame rate reflects frames per second over time."""
        store = FakeStore()
        svc = ProcessingService(store=store)

        import time

        frame = _make_frame()
        svc.compute_metrics(frame)
        # Small sleep to ensure non-zero elapsed time
        time.sleep(0.05)
        metrics = svc.compute_metrics(frame)

        # Should be > 0 since there's elapsed time between frames
        assert metrics.frame_rate > 0.0

    def test_derived_metrics_fields(self) -> None:
        """DerivedMetrics has all expected fields."""
        store = FakeStore()
        svc = ProcessingService(store=store)

        frame = _make_frame(device_id="test-device")
        metrics = svc.compute_metrics(frame)

        assert metrics.device_id == "test-device"
        assert metrics.timestamp == frame.timestamp_utc
        assert isinstance(metrics.frame_rate, float)
        assert isinstance(metrics.mean_intensity, float)
        assert isinstance(metrics.ping_count, int)


class TestProcessFrame:
    """Tests for ProcessingService.process_frame (async)."""

    @pytest.mark.asyncio
    async def test_process_frame_persists_to_store(self) -> None:
        """process_frame writes metrics to the store."""
        store = FakeStore()
        svc = ProcessingService(store=store)

        frame = _make_frame()
        metrics = await svc.process_frame(frame)

        assert len(store.written) == 1
        assert store.written[0] is metrics

    @pytest.mark.asyncio
    async def test_process_frame_returns_derived_metrics(self) -> None:
        """process_frame returns the computed DerivedMetrics."""
        store = FakeStore()
        svc = ProcessingService(store=store)

        frame = _make_frame(
            beam_intensities=[[2.0, 4.0], [6.0, 8.0]], beam_count=2
        )
        metrics = await svc.process_frame(frame)

        assert metrics.mean_intensity == pytest.approx(5.0)
        assert metrics.ping_count == 2
        assert metrics.device_id == "device-1"

    @pytest.mark.asyncio
    async def test_process_frame_buffers_when_store_unavailable(self) -> None:
        """process_frame buffers metrics when the store is down."""
        store = FakeStore(available=False)
        svc = ProcessingService(store=store, buffer_limit=100)

        frame = _make_frame()
        await svc.process_frame(frame)

        # Nothing written to store
        assert len(store.written) == 0
        # Buffered internally
        assert len(svc._buffer) == 1

    @pytest.mark.asyncio
    async def test_process_frame_flushes_buffer_on_recovery(self) -> None:
        """When store recovers, buffer is flushed before new write."""
        store = FakeStore(available=False)
        svc = ProcessingService(store=store, buffer_limit=100)

        # Buffer two frames while store is down
        frame1 = _make_frame(device_id="dev-1")
        frame2 = _make_frame(device_id="dev-2")
        await svc.process_frame(frame1)
        await svc.process_frame(frame2)
        assert len(svc._buffer) == 2

        # Store comes back
        store.set_available(True)
        frame3 = _make_frame(device_id="dev-3")
        await svc.process_frame(frame3)

        # Buffer was flushed (batch write) and new metric was written
        assert len(store.batch_written) == 1
        assert len(store.batch_written[0]) == 2
        assert len(store.written) == 1
        assert svc._buffer == []

    @pytest.mark.asyncio
    async def test_buffer_respects_limit_drops_when_full(self) -> None:
        """Buffer drops metrics when buffer_limit is reached."""
        store = FakeStore(available=False)
        buffer_limit = 3
        svc = ProcessingService(store=store, buffer_limit=buffer_limit)

        # Fill the buffer to capacity
        for i in range(buffer_limit):
            frame = _make_frame(device_id=f"dev-{i}")
            await svc.process_frame(frame)

        assert len(svc._buffer) == buffer_limit

        # Additional frames should be dropped (not buffered)
        frame_extra = _make_frame(device_id="dev-overflow")
        await svc.process_frame(frame_extra)

        # Buffer size remains at the limit
        assert len(svc._buffer) == buffer_limit
        # The overflow frame's device_id is NOT in the buffer
        buffered_device_ids = [m.device_id for m in svc._buffer]
        assert "dev-overflow" not in buffered_device_ids

    @pytest.mark.asyncio
    async def test_buffer_size_gauge_tracks_buffer_length(self) -> None:
        """Prometheus buffer_size gauge reflects the actual buffer length."""
        store = FakeStore(available=False)
        svc = ProcessingService(store=store, buffer_limit=100)

        # Reset the shared gauge to 0 for isolated testing
        svc.buffer_size.set(0)
        initial = svc.buffer_size._value.get()
        assert initial == 0.0

        # Buffer one frame
        frame1 = _make_frame(device_id="dev-1")
        await svc.process_frame(frame1)
        assert svc.buffer_size._value.get() == 1.0

        # Buffer a second frame
        frame2 = _make_frame(device_id="dev-2")
        await svc.process_frame(frame2)
        assert svc.buffer_size._value.get() == 2.0

        # Flush the buffer by making the store available
        store.set_available(True)
        frame3 = _make_frame(device_id="dev-3")
        await svc.process_frame(frame3)

        # Buffer should be cleared
        assert svc.buffer_size._value.get() == 0.0

    @pytest.mark.asyncio
    async def test_buffer_gauge_not_updated_when_full(self) -> None:
        """Prometheus buffer_size gauge stays at limit when buffer is full."""
        store = FakeStore(available=False)
        buffer_limit = 2
        svc = ProcessingService(store=store, buffer_limit=buffer_limit)

        # Reset gauge for isolated testing
        svc.buffer_size.set(0)

        # Fill the buffer
        frame1 = _make_frame(device_id="dev-1")
        frame2 = _make_frame(device_id="dev-2")
        await svc.process_frame(frame1)
        await svc.process_frame(frame2)
        assert svc.buffer_size._value.get() == 2.0

        # Try to add another — gauge should remain at the limit
        frame3 = _make_frame(device_id="dev-3")
        await svc.process_frame(frame3)
        assert svc.buffer_size._value.get() == 2.0
