"""Property-based tests for ping generator correctness.

Property 1: MSIS Frame Assembly Invariant
For any valid MSIS device configuration with N angular steps, running the
simulation for exactly N pings SHALL produce exactly one complete SonarFrame
containing N beams.

Property 2: FLS Beam Count Invariant
For any valid FLS device configuration with B beams, each generated SonarFrame
SHALL contain exactly B beams.

Property 3: Frame Metadata Completeness
For any SonarFrame produced by the Sonar_Simulator, the frame SHALL have a
non-empty device_id, a valid UTC timestamp, a positive range in meters, a gain
value between 0 and 1 inclusive, and a beam count matching the number of beams
in the frame.

Validates: Requirements 1.1, 1.2, 1.3
"""

from datetime import datetime, timezone

from hypothesis import given, settings
from hypothesis import strategies as st

from src.simulator.config import SimulatorConfig, SonarType
from src.simulator.ping_generator import FLSPingGenerator, MSISPingGenerator


# --- Strategies for valid configuration parameters ---

valid_angular_steps = st.integers(min_value=1, max_value=360)
valid_beam_count = st.integers(min_value=1, max_value=256)
valid_ping_rate = st.floats(min_value=1.0, max_value=50.0, allow_nan=False, allow_infinity=False)
valid_gain = st.floats(min_value=0.0, max_value=1.0, allow_nan=False, allow_infinity=False)
valid_range_m = st.floats(min_value=0.1, max_value=1000.0, allow_nan=False, allow_infinity=False)
valid_device_id = st.text(
    alphabet=st.characters(whitelist_categories=("Lu", "Ll", "Nd"), whitelist_characters="_-"),
    min_size=1,
    max_size=20,
)
valid_samples_per_beam = st.integers(min_value=1, max_value=512)


@given(
    beam_count=valid_beam_count,
    device_id=valid_device_id,
    ping_rate_hz=valid_ping_rate,
    range_m=valid_range_m,
    gain=valid_gain,
    samples_per_beam=valid_samples_per_beam,
)
@settings(max_examples=200)
def test_fls_frame_contains_exactly_configured_beam_count(
    beam_count: int,
    device_id: str,
    ping_rate_hz: float,
    range_m: float,
    gain: float,
    samples_per_beam: int,
):
    """Feature: nanot-sonar-fleet, Property 2: FLS Beam Count Invariant

    For any valid FLS configuration with B beams (1–256), each generated
    SonarFrame SHALL have beam_count == B and len(beam_intensities) == B.

    **Validates: Requirements 1.2**
    """
    config = SimulatorConfig(
        device_id=device_id,
        sonar_type=SonarType.FLS,
        ping_rate_hz=ping_rate_hz,
        range_m=range_m,
        gain=gain,
        beam_count=beam_count,
    )

    generator = FLSPingGenerator(config, samples_per_beam=samples_per_beam, rng_seed=42)
    frame = generator.ping()

    # The frame's beam_count metadata must match the configured beam count
    assert frame.beam_count == beam_count, (
        f"Expected frame.beam_count == {beam_count}, got {frame.beam_count}"
    )

    # The actual number of beam intensity arrays must equal the configured beam count
    assert len(frame.beam_intensities) == beam_count, (
        f"Expected len(beam_intensities) == {beam_count}, got {len(frame.beam_intensities)}"
    )


# --- Strategies for valid MSIS configuration parameters ---

valid_angular_steps = st.integers(min_value=1, max_value=360)


# ============================================================================
# Property 3: Frame Metadata Completeness
# ============================================================================


@given(
    beam_count=valid_beam_count,
    device_id=valid_device_id,
    ping_rate_hz=valid_ping_rate,
    range_m=valid_range_m,
    gain=valid_gain,
    samples_per_beam=valid_samples_per_beam,
)
@settings(max_examples=200)
def test_fls_frame_metadata_completeness(
    beam_count: int,
    device_id: str,
    ping_rate_hz: float,
    range_m: float,
    gain: float,
    samples_per_beam: int,
):
    """Feature: nanot-sonar-fleet, Property 3: Frame Metadata Completeness

    For any FLS-generated SonarFrame, ALL metadata properties must hold:
    - device_id is non-empty
    - timestamp_utc is a valid UTC datetime
    - range_m is positive
    - gain is in [0.0, 1.0]
    - beam_count matches len(beam_intensities)

    **Validates: Requirements 1.3**
    """
    config = SimulatorConfig(
        device_id=device_id,
        sonar_type=SonarType.FLS,
        ping_rate_hz=ping_rate_hz,
        range_m=range_m,
        gain=gain,
        beam_count=beam_count,
    )

    generator = FLSPingGenerator(config, samples_per_beam=samples_per_beam, rng_seed=42)
    frame = generator.ping()

    # device_id is non-empty
    assert frame.device_id, "device_id must be non-empty"

    # timestamp_utc is a valid UTC datetime
    assert isinstance(frame.timestamp_utc, datetime), (
        f"timestamp_utc must be a datetime, got {type(frame.timestamp_utc)}"
    )
    assert frame.timestamp_utc.tzinfo is not None, "timestamp_utc must be timezone-aware"
    assert frame.timestamp_utc.tzinfo == timezone.utc, (
        f"timestamp_utc must be UTC, got tzinfo={frame.timestamp_utc.tzinfo}"
    )

    # range_m is positive
    assert frame.range_m > 0, f"range_m must be positive, got {frame.range_m}"

    # gain is in [0.0, 1.0]
    assert 0.0 <= frame.gain <= 1.0, f"gain must be in [0.0, 1.0], got {frame.gain}"

    # beam_count matches len(beam_intensities)
    assert frame.beam_count == len(frame.beam_intensities), (
        f"beam_count ({frame.beam_count}) must match len(beam_intensities) "
        f"({len(frame.beam_intensities)})"
    )


@given(
    angular_steps=valid_angular_steps,
    device_id=valid_device_id,
    ping_rate_hz=valid_ping_rate,
    range_m=valid_range_m,
    gain=valid_gain,
    samples_per_beam=valid_samples_per_beam,
)
@settings(max_examples=200)
def test_msis_frame_metadata_completeness(
    angular_steps: int,
    device_id: str,
    ping_rate_hz: float,
    range_m: float,
    gain: float,
    samples_per_beam: int,
):
    """Feature: nanot-sonar-fleet, Property 3: Frame Metadata Completeness

    For any MSIS-generated SonarFrame (after a full rotation), ALL metadata
    properties must hold:
    - device_id is non-empty
    - timestamp_utc is a valid UTC datetime
    - range_m is positive
    - gain is in [0.0, 1.0]
    - beam_count matches len(beam_intensities)

    **Validates: Requirements 1.3**
    """
    config = SimulatorConfig(
        device_id=device_id,
        sonar_type=SonarType.MSIS,
        ping_rate_hz=ping_rate_hz,
        range_m=range_m,
        gain=gain,
        angular_steps=angular_steps,
    )

    generator = MSISPingGenerator(config, samples_per_beam=samples_per_beam, rng_seed=42)
    frame = generator.generate_full_rotation()

    # device_id is non-empty
    assert frame.device_id, "device_id must be non-empty"

    # timestamp_utc is a valid UTC datetime
    assert isinstance(frame.timestamp_utc, datetime), (
        f"timestamp_utc must be a datetime, got {type(frame.timestamp_utc)}"
    )
    assert frame.timestamp_utc.tzinfo is not None, "timestamp_utc must be timezone-aware"
    assert frame.timestamp_utc.tzinfo == timezone.utc, (
        f"timestamp_utc must be UTC, got tzinfo={frame.timestamp_utc.tzinfo}"
    )

    # range_m is positive
    assert frame.range_m > 0, f"range_m must be positive, got {frame.range_m}"

    # gain is in [0.0, 1.0]
    assert 0.0 <= frame.gain <= 1.0, f"gain must be in [0.0, 1.0], got {frame.gain}"

    # beam_count matches len(beam_intensities)
    assert frame.beam_count == len(frame.beam_intensities), (
        f"beam_count ({frame.beam_count}) must match len(beam_intensities) "
        f"({len(frame.beam_intensities)})"
    )


@given(
    angular_steps=valid_angular_steps,
    device_id=valid_device_id,
    ping_rate_hz=valid_ping_rate,
    gain=valid_gain,
    range_m=valid_range_m,
    samples_per_beam=valid_samples_per_beam,
)
@settings(max_examples=200)
def test_msis_frame_assembly_invariant(
    angular_steps: int,
    device_id: str,
    ping_rate_hz: float,
    gain: float,
    range_m: float,
    samples_per_beam: int,
):
    """Feature: nanot-sonar-fleet, Property 1: MSIS Frame Assembly Invariant

    For any valid MSIS config with N angular_steps (1–360), generating exactly
    N pings produces exactly one complete frame with:
    - beam_count == N
    - len(beam_intensities) == N

    **Validates: Requirements 1.1**
    """
    config = SimulatorConfig(
        device_id=device_id,
        sonar_type=SonarType.MSIS,
        ping_rate_hz=ping_rate_hz,
        range_m=range_m,
        gain=gain,
        angular_steps=angular_steps,
        beam_count=1,  # Not used for MSIS but required field
    )

    generator = MSISPingGenerator(config, samples_per_beam=samples_per_beam, rng_seed=42)

    # Generate exactly N pings (one per angular step)
    for _ in range(angular_steps):
        generator.add_ping()

    # After N pings, rotation should be complete
    assert generator.is_rotation_complete, (
        f"Expected rotation to be complete after {angular_steps} pings, "
        f"but is_rotation_complete is False"
    )

    # Assemble the frame — exactly one frame produced
    frame = generator.assemble_frame()

    # Verify the frame has exactly N beams
    assert frame.beam_count == angular_steps, (
        f"Expected beam_count == {angular_steps}, got {frame.beam_count}"
    )
    assert len(frame.beam_intensities) == angular_steps, (
        f"Expected len(beam_intensities) == {angular_steps}, "
        f"got {len(frame.beam_intensities)}"
    )
