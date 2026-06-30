"""Property-based tests for processing service correctness.

Property 10: Derived Metrics Computation Correctness
For any valid SonarFrame with beam intensities, the Processing_Service SHALL
compute a mean_intensity equal to the arithmetic mean of all intensity values
across all beams, and SHALL increment the per-device ping_count by the frame's
beam count.

Property 11: Processing Buffer Retention During Store Unavailability
For any sequence of DerivedMetrics produced while the Time_Series_Store is
unavailable, if the sequence length is at most the configured buffer_limit,
then ALL metrics SHALL be flushed to the store when it becomes available. If
the sequence exceeds buffer_limit, the buffer SHALL not grow beyond
buffer_limit entries.

Validates: Requirements 4.1, 4.5
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone

from hypothesis import given, settings
from hypothesis import strategies as st

from src.processing.service import DerivedMetrics, ProcessingService, TimeSeriesStore
from src.telemetry.serialization import SonarFrame, SonarType


# --- FakeStore satisfying TimeSeriesStore protocol ---


class FakeStore:
    """Minimal fake store satisfying the TimeSeriesStore protocol.

    Always reports as available, stores nothing. Used to isolate the
    compute_metrics logic under test.
    """

    def __init__(self) -> None:
        self.written: list[DerivedMetrics] = []

    async def write(self, metrics: DerivedMetrics) -> None:
        self.written.append(metrics)

    async def write_batch(self, metrics: list[DerivedMetrics]) -> None:
        self.written.extend(metrics)

    @property
    def is_available(self) -> bool:
        return True


class ToggleableStore:
    """Fake store whose is_available can be toggled on/off.

    Used for testing buffer retention behavior when the store is unavailable.
    """

    def __init__(self, available: bool = True) -> None:
        self._available = available
        self.written: list[DerivedMetrics] = []
        self.batch_calls: list[list[DerivedMetrics]] = []

    async def write(self, metrics: DerivedMetrics) -> None:
        self.written.append(metrics)

    async def write_batch(self, metrics: list[DerivedMetrics]) -> None:
        self.batch_calls.append(list(metrics))
        self.written.extend(metrics)

    @property
    def is_available(self) -> bool:
        return self._available

    def set_available(self, available: bool) -> None:
        self._available = available


# --- Hypothesis strategies ---

valid_device_id = st.text(
    alphabet=st.characters(whitelist_categories=("Lu", "Ll", "Nd"), whitelist_characters="_-"),
    min_size=1,
    max_size=20,
)

valid_beam_count = st.integers(min_value=1, max_value=64)

# Strategy for beam intensities: list of beams, each beam is a list of float samples
# We constrain floats to finite values to avoid NaN/inf issues in arithmetic mean
valid_intensity = st.floats(min_value=0.0, max_value=1000.0, allow_nan=False, allow_infinity=False)

valid_beam_intensities = st.integers(min_value=1, max_value=32).flatmap(
    lambda num_beams: st.integers(min_value=1, max_value=64).flatmap(
        lambda samples_per_beam: st.lists(
            st.lists(valid_intensity, min_size=samples_per_beam, max_size=samples_per_beam),
            min_size=num_beams,
            max_size=num_beams,
        )
    )
)

valid_range_m = st.floats(min_value=0.1, max_value=1000.0, allow_nan=False, allow_infinity=False)
valid_gain = st.floats(min_value=0.0, max_value=1.0, allow_nan=False, allow_infinity=False)
valid_sonar_type = st.sampled_from([SonarType.MSIS, SonarType.FLS])


@st.composite
def sonar_frames(draw: st.DrawFn) -> SonarFrame:
    """Strategy that generates valid SonarFrames with beam intensities."""
    beam_intensities = draw(valid_beam_intensities)
    beam_count = len(beam_intensities)

    return SonarFrame(
        device_id=draw(valid_device_id),
        timestamp_utc=datetime.now(tz=timezone.utc),
        range_m=draw(valid_range_m),
        gain=draw(valid_gain),
        beam_count=beam_count,
        sonar_type=draw(valid_sonar_type),
        beam_intensities=beam_intensities,
    )


# ============================================================================
# Property 10: Derived Metrics Computation Correctness — Mean Intensity
# ============================================================================


@given(frame=sonar_frames())
@settings(max_examples=200)
def test_mean_intensity_equals_arithmetic_mean(frame: SonarFrame):
    """Feature: nanot-sonar-fleet, Property 10: Derived Metrics Computation Correctness

    For any valid SonarFrame with beam intensities, mean_intensity SHALL equal
    the arithmetic mean of all intensity values across all beams (sum of all
    values / total count of values).

    **Validates: Requirements 4.1**
    """
    store = FakeStore()
    service = ProcessingService(store=store)

    metrics = service.compute_metrics(frame)

    # Compute expected arithmetic mean
    all_values = [v for beam in frame.beam_intensities for v in beam]
    total_count = len(all_values)
    assert total_count > 0, "Frame must have at least one intensity value"

    expected_mean = sum(all_values) / total_count

    # Allow small floating point tolerance
    assert abs(metrics.mean_intensity - expected_mean) < 1e-9, (
        f"mean_intensity {metrics.mean_intensity} != expected {expected_mean} "
        f"(diff: {abs(metrics.mean_intensity - expected_mean)})"
    )


# ============================================================================
# Property 10: Derived Metrics Computation Correctness — Ping Count Increment
# ============================================================================


@given(frame=sonar_frames())
@settings(max_examples=200)
def test_ping_count_increments_by_beam_count(frame: SonarFrame):
    """Feature: nanot-sonar-fleet, Property 10: Derived Metrics Computation Correctness

    For any valid SonarFrame, after processing the frame, ping_count SHALL
    increment by beam_count for the device. Starting from 0, a single frame
    with beam_count B should result in ping_count == B.

    **Validates: Requirements 4.1**
    """
    store = FakeStore()
    service = ProcessingService(store=store)

    # First frame: ping_count should equal beam_count
    metrics = service.compute_metrics(frame)
    assert metrics.ping_count == frame.beam_count, (
        f"After first frame, ping_count should be {frame.beam_count}, "
        f"got {metrics.ping_count}"
    )


@given(
    frames=st.lists(sonar_frames(), min_size=2, max_size=10),
)
@settings(max_examples=200)
def test_ping_count_accumulates_across_multiple_frames(
    frames: list[SonarFrame],
):
    """Feature: nanot-sonar-fleet, Property 10: Derived Metrics Computation Correctness

    For any sequence of SonarFrames from the same device, ping_count SHALL
    accumulate: after processing N frames, ping_count == sum of all
    beam_counts across the N frames.

    **Validates: Requirements 4.1**
    """
    store = FakeStore()
    service = ProcessingService(store=store)

    # Normalize all frames to the same device_id so ping_count accumulates
    device_id = frames[0].device_id

    expected_ping_count = 0
    for frame in frames:
        # Create a frame with the same device_id
        normalized_frame = SonarFrame(
            device_id=device_id,
            timestamp_utc=frame.timestamp_utc,
            range_m=frame.range_m,
            gain=frame.gain,
            beam_count=frame.beam_count,
            sonar_type=frame.sonar_type,
            beam_intensities=frame.beam_intensities,
        )
        expected_ping_count += normalized_frame.beam_count
        metrics = service.compute_metrics(normalized_frame)

    assert metrics.ping_count == expected_ping_count, (
        f"After {len(frames)} frames, ping_count should be {expected_ping_count}, "
        f"got {metrics.ping_count}"
    )


# ============================================================================
# Property 11: Processing Buffer Retention During Store Unavailability
# ============================================================================


@given(
    num_frames=st.integers(min_value=1, max_value=50),
    buffer_limit=st.integers(min_value=1, max_value=50),
)
@settings(max_examples=200)
def test_buffer_retention_within_limit(num_frames: int, buffer_limit: int):
    """Feature: nanot-sonar-fleet, Property 11: Processing Buffer Retention During Store Unavailability

    When store is unavailable and N frames are processed where N <= buffer_limit,
    ALL N DerivedMetrics SHALL be retained in _buffer.

    **Validates: Requirements 4.5**
    """
    # Only test the case where num_frames <= buffer_limit
    if num_frames > buffer_limit:
        return

    store = ToggleableStore(available=False)
    service = ProcessingService(store=store, buffer_limit=buffer_limit)

    # Process N frames while store is unavailable
    loop = asyncio.new_event_loop()
    try:
        for i in range(num_frames):
            frame = SonarFrame(
                device_id=f"device-{i}",
                timestamp_utc=datetime.now(tz=timezone.utc),
                range_m=10.0,
                gain=0.5,
                beam_count=1,
                sonar_type=SonarType.FLS,
                beam_intensities=[[0.5]],
            )
            loop.run_until_complete(service.process_frame(frame))
    finally:
        loop.close()

    # All N metrics should be in the buffer
    assert len(service._buffer) == num_frames, (
        f"Expected {num_frames} items in buffer, got {len(service._buffer)}"
    )


@given(
    num_frames=st.integers(min_value=2, max_value=100),
    buffer_limit=st.integers(min_value=1, max_value=50),
)
@settings(max_examples=200)
def test_buffer_does_not_exceed_limit(num_frames: int, buffer_limit: int):
    """Feature: nanot-sonar-fleet, Property 11: Processing Buffer Retention During Store Unavailability

    When store is unavailable and N frames are processed where N > buffer_limit,
    the buffer SHALL NOT grow beyond buffer_limit entries.

    **Validates: Requirements 4.5**
    """
    # Only test the case where num_frames > buffer_limit
    if num_frames <= buffer_limit:
        return

    store = ToggleableStore(available=False)
    service = ProcessingService(store=store, buffer_limit=buffer_limit)

    # Process N frames while store is unavailable
    loop = asyncio.new_event_loop()
    try:
        for i in range(num_frames):
            frame = SonarFrame(
                device_id=f"device-{i}",
                timestamp_utc=datetime.now(tz=timezone.utc),
                range_m=10.0,
                gain=0.5,
                beam_count=1,
                sonar_type=SonarType.FLS,
                beam_intensities=[[0.5]],
            )
            loop.run_until_complete(service.process_frame(frame))
    finally:
        loop.close()

    # Buffer must not exceed buffer_limit
    assert len(service._buffer) == buffer_limit, (
        f"Expected buffer capped at {buffer_limit}, got {len(service._buffer)}"
    )


@given(
    num_frames=st.integers(min_value=1, max_value=30),
    buffer_limit=st.integers(min_value=1, max_value=50),
)
@settings(max_examples=200)
def test_buffer_flush_on_store_recovery(num_frames: int, buffer_limit: int):
    """Feature: nanot-sonar-fleet, Property 11: Processing Buffer Retention During Store Unavailability

    When the store becomes available after buffering, ALL buffered metrics SHALL
    be flushed via write_batch and the buffer SHALL become empty.

    **Validates: Requirements 4.5**
    """
    # Cap frames at buffer_limit to ensure all are retained
    frames_to_buffer = min(num_frames, buffer_limit)

    store = ToggleableStore(available=False)
    service = ProcessingService(store=store, buffer_limit=buffer_limit)

    # Process frames while store is unavailable
    loop = asyncio.new_event_loop()
    try:
        for i in range(frames_to_buffer):
            frame = SonarFrame(
                device_id=f"device-{i}",
                timestamp_utc=datetime.now(tz=timezone.utc),
                range_m=10.0,
                gain=0.5,
                beam_count=1,
                sonar_type=SonarType.FLS,
                beam_intensities=[[0.5]],
            )
            loop.run_until_complete(service.process_frame(frame))

        # Verify buffer has the expected items
        assert len(service._buffer) == frames_to_buffer

        # Now make store available and process one more frame to trigger flush
        store.set_available(True)
        trigger_frame = SonarFrame(
            device_id="flush-trigger",
            timestamp_utc=datetime.now(tz=timezone.utc),
            range_m=10.0,
            gain=0.5,
            beam_count=1,
            sonar_type=SonarType.FLS,
            beam_intensities=[[0.5]],
        )
        loop.run_until_complete(service.process_frame(trigger_frame))
    finally:
        loop.close()

    # Buffer should now be empty (flushed)
    assert len(service._buffer) == 0, (
        f"Expected buffer to be empty after flush, got {len(service._buffer)} items"
    )

    # The store should have received the buffered metrics via write_batch
    assert len(store.batch_calls) == 1, (
        f"Expected exactly 1 write_batch call, got {len(store.batch_calls)}"
    )
    assert len(store.batch_calls[0]) == frames_to_buffer, (
        f"Expected {frames_to_buffer} metrics in batch, got {len(store.batch_calls[0])}"
    )

    # Plus the trigger frame was written individually
    # Total written = buffered + trigger
    assert len(store.written) == frames_to_buffer + 1
