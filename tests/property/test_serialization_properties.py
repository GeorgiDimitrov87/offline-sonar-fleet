"""Property-based tests for telemetry serialization.

Tests correctness properties from the NanoT Sonar Fleet design document
using Hypothesis for input generation.
"""

from __future__ import annotations

import math
from datetime import datetime, timezone

import pytest
from hypothesis import given, settings, assume
from hypothesis import strategies as st

from src.telemetry.serialization import (
    DeserializationError,
    SonarFrame,
    SonarType,
    TelemetrySerializer,
)


# --- Hypothesis strategies for generating valid SonarFrames ---

# Valid device IDs: non-empty strings of alphanumeric + underscore/hyphen
_device_ids = st.text(
    alphabet=st.sampled_from(
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
    ),
    min_size=1,
    max_size=32,
)

# UTC datetimes — constrained to a range that protobuf Timestamp handles well
_utc_datetimes = st.datetimes(
    min_value=datetime(2000, 1, 1),
    max_value=datetime(2100, 1, 1),
    timezones=st.just(timezone.utc),
)

# Positive range in meters (protobuf float32, keep in a reasonable range)
_positive_ranges = st.floats(
    min_value=0.1, max_value=1000.0, allow_nan=False, allow_infinity=False
)

# Gain between 0 and 1 inclusive
_gains = st.floats(min_value=0.0, max_value=1.0, allow_nan=False, allow_infinity=False)

# Sonar types
_sonar_types = st.sampled_from([SonarType.MSIS, SonarType.FLS])

# Beam intensity values — constrained to float32-representable range.
# Protobuf uses float32, so values outside ~[1.18e-38, 3.4e+38] will be
# lost to underflow/overflow. We keep values in a practical sonar range.
_intensity_values = st.floats(
    min_value=0.0, max_value=100.0, allow_nan=False, allow_infinity=False,
    allow_subnormal=False,
)


@st.composite
def sonar_frames(draw: st.DrawFn) -> SonarFrame:
    """Generate valid SonarFrames with consistent beam_count and beam_intensities."""
    device_id = draw(_device_ids)
    timestamp_utc = draw(_utc_datetimes)
    range_m = draw(_positive_ranges)
    gain = draw(_gains)
    sonar_type = draw(_sonar_types)

    # beam_count determines the number of beams; keep small for performance
    beam_count = draw(st.integers(min_value=1, max_value=16))

    # Each beam has a list of intensity samples (1 to 8 samples per beam)
    samples_per_beam = draw(st.integers(min_value=1, max_value=8))
    beam_intensities = draw(
        st.lists(
            st.lists(
                _intensity_values,
                min_size=samples_per_beam,
                max_size=samples_per_beam,
            ),
            min_size=beam_count,
            max_size=beam_count,
        )
    )

    return SonarFrame(
        device_id=device_id,
        timestamp_utc=timestamp_utc,
        range_m=range_m,
        gain=gain,
        beam_count=beam_count,
        sonar_type=sonar_type,
        beam_intensities=beam_intensities,
    )


def _floats_are_close(a: float, b: float) -> bool:
    """Compare floats with tolerance for float32 precision loss.

    Uses both relative and absolute tolerance to handle:
    - Normal values: rel_tol=1e-6 catches float32 rounding
    - Values near zero: abs_tol=1e-38 catches float32 underflow
      (float32 smallest normal is ~1.18e-38)
    """
    return math.isclose(a, b, rel_tol=1e-6, abs_tol=1.2e-38)


def _frames_are_equivalent(original: SonarFrame, result: SonarFrame) -> bool:
    """Check equivalence accounting for float32 precision loss in protobuf.

    Protobuf uses float32 for range_m, gain, and beam intensities, so we
    use math.isclose with rel_tol=1e-6 for float fields and abs_tol for
    values near zero that may underflow in float32.
    """
    if original.device_id != result.device_id:
        return False
    if original.timestamp_utc != result.timestamp_utc:
        return False
    if not _floats_are_close(original.range_m, result.range_m):
        return False
    if not _floats_are_close(original.gain, result.gain):
        return False
    if original.beam_count != result.beam_count:
        return False
    if original.sonar_type != result.sonar_type:
        return False
    if len(original.beam_intensities) != len(result.beam_intensities):
        return False
    for orig_beam, res_beam in zip(original.beam_intensities, result.beam_intensities):
        if len(orig_beam) != len(res_beam):
            return False
        for orig_val, res_val in zip(orig_beam, res_beam):
            if not _floats_are_close(orig_val, res_val):
                return False
    return True


class TestSerializationRoundTrip:
    """Property 5: Telemetry Serialization Round-Trip.

    *For any* valid SonarFrame, serializing the frame to protobuf bytes and
    then deserializing those bytes SHALL produce a SonarFrame equivalent to
    the original (same device_id, timestamp, range, gain, beam_count,
    sonar_type, and beam intensities).

    **Validates: Requirements 2.3, 14.5**
    """

    @given(frame=sonar_frames())
    @settings(max_examples=200)
    def test_serialization_round_trip(self, frame: SonarFrame) -> None:
        """Feature: nanot-sonar-fleet, Property 5: Telemetry Serialization Round-Trip.

        **Validates: Requirements 2.3, 14.5**

        For any valid SonarFrame, deserialize(serialize(frame)) produces a frame
        equivalent to the original, accounting for float32 precision loss.
        """
        serialized = TelemetrySerializer.serialize(frame)
        deserialized = TelemetrySerializer.deserialize(serialized)

        assert _frames_are_equivalent(frame, deserialized), (
            f"Round-trip failed.\n"
            f"Original:     {frame}\n"
            f"Deserialized: {deserialized}"
        )


class TestInvalidMessageRejection:
    """Property 6: Invalid Message Rejection.

    *For any* byte sequence that is not a valid protobuf-encoded SonarFrame,
    the Ingestion_Service deserialization SHALL raise a DeserializationError
    containing the originating topic and device identifier.

    **Validates: Requirements 2.4**
    """

    @given(
        data=st.binary(min_size=1),
        topic=st.text(
            alphabet=st.characters(whitelist_categories=("L", "N", "P")),
            min_size=1,
            max_size=100,
        ),
        device_id=st.one_of(
            st.none(),
            st.text(
                alphabet=st.characters(whitelist_categories=("L", "N")),
                min_size=1,
                max_size=50,
            ),
        ),
    )
    @settings(max_examples=200)
    def test_arbitrary_bytes_raise_deserialization_error_with_context(
        self, data: bytes, topic: str, device_id: str | None
    ):
        """Feature: nanot-sonar-fleet, Property 6: Invalid Message Rejection.

        Arbitrary byte sequences that are not valid SonarFrames must raise
        DeserializationError with the topic and device_id that were passed in.

        **Validates: Requirements 2.4**
        """
        # Some random bytes may accidentally parse as valid protobuf.
        # We filter those out by checking that deserialization either:
        # 1. Raises DeserializationError (expected for invalid data), or
        # 2. If it doesn't raise, the bytes were a valid frame (skip this case)
        try:
            result = TelemetrySerializer.deserialize(
                data, topic=topic, device_id=device_id
            )
            # If deserialization succeeds, this byte sequence happened to be
            # valid protobuf with all required fields — skip this example.
            assume(False)
        except DeserializationError as err:
            # The error MUST include the topic and device_id we passed in
            assert err.topic == topic, (
                f"Expected topic={topic!r}, got {err.topic!r}"
            )
            assert err.device_id == device_id, (
                f"Expected device_id={device_id!r}, got {err.device_id!r}"
            )
            # The error must have a non-empty reason
            assert err.reason, "DeserializationError must have a non-empty reason"

    @given(
        topic=st.text(
            alphabet=st.characters(whitelist_categories=("L", "N", "P")),
            min_size=1,
            max_size=100,
        ),
        device_id=st.one_of(
            st.none(),
            st.text(
                alphabet=st.characters(whitelist_categories=("L", "N")),
                min_size=1,
                max_size=50,
            ),
        ),
    )
    @settings(max_examples=200)
    def test_empty_bytes_raise_deserialization_error_with_context(
        self, topic: str, device_id: str | None
    ):
        """Empty bytes always raise DeserializationError with context.

        Empty bytes decode to a default protobuf message with empty device_id,
        which triggers the required-field validation.

        **Validates: Requirements 2.4**
        """
        with pytest.raises(DeserializationError) as exc_info:
            TelemetrySerializer.deserialize(b"", topic=topic, device_id=device_id)

        err = exc_info.value
        assert err.topic == topic
        assert err.device_id == device_id
        assert err.reason
