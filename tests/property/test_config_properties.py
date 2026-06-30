"""Property-based tests for simulator configuration validation.

Property 4: Invalid Configuration Rejection
For any SimulatorConfig where at least one parameter is outside its defined
valid range, the Sonar_Simulator SHALL reject the configuration with an error
that names the invalid parameter.

Validates: Requirements 1.5
"""

import pytest
from hypothesis import given, settings, assume
from hypothesis import strategies as st

from src.simulator.config import (
    ConfigurationError,
    SimulatorConfig,
    SonarType,
    validate_config,
    validate_device_count,
)


# --- Strategies for valid parameter ranges ---

valid_ping_rate = st.floats(min_value=1.0, max_value=50.0, allow_nan=False, allow_infinity=False)
valid_gain = st.floats(min_value=0.0, max_value=1.0, allow_nan=False, allow_infinity=False)
valid_angular_steps = st.integers(min_value=1, max_value=360)
valid_beam_count = st.integers(min_value=1, max_value=256)
valid_device_id = st.text(
    alphabet=st.characters(whitelist_categories=("Lu", "Ll", "Nd"), whitelist_characters="_-"),
    min_size=1,
    max_size=20,
)
valid_range_m = st.floats(min_value=0.1, max_value=1000.0, allow_nan=False, allow_infinity=False)
sonar_type_strategy = st.sampled_from([SonarType.MSIS, SonarType.FLS])

# --- Strategies for invalid parameter ranges ---

invalid_ping_rate = st.one_of(
    st.floats(max_value=0.99, allow_nan=False, allow_infinity=False),
    st.floats(min_value=50.01, allow_nan=False, allow_infinity=False).filter(lambda x: not x == float("inf")),
)
invalid_gain = st.one_of(
    st.floats(max_value=-0.01, allow_nan=False, allow_infinity=False),
    st.floats(min_value=1.01, allow_nan=False, allow_infinity=False).filter(lambda x: not x == float("inf")),
)
invalid_angular_steps = st.integers(max_value=0)
invalid_beam_count = st.integers(max_value=0)
invalid_device_count = st.one_of(
    st.integers(max_value=0),
    st.integers(min_value=101),
)


@given(
    ping_rate_hz=invalid_ping_rate,
    device_id=valid_device_id,
    sonar_type=sonar_type_strategy,
    range_m=valid_range_m,
    gain=valid_gain,
    angular_steps=valid_angular_steps,
    beam_count=valid_beam_count,
)
@settings(max_examples=200)
def test_invalid_ping_rate_raises_configuration_error(
    ping_rate_hz: float,
    device_id: str,
    sonar_type: SonarType,
    range_m: float,
    gain: float,
    angular_steps: int,
    beam_count: int,
):
    """Feature: nanot-sonar-fleet, Property 4: Invalid Configuration Rejection

    Configs with ping_rate_hz outside 1–50 must be rejected with parameter='ping_rate_hz'.

    **Validates: Requirements 1.5**
    """
    config = SimulatorConfig(
        device_id=device_id,
        sonar_type=sonar_type,
        ping_rate_hz=ping_rate_hz,
        range_m=range_m,
        gain=gain,
        angular_steps=angular_steps,
        beam_count=beam_count,
    )
    with pytest.raises(ConfigurationError) as exc_info:
        validate_config(config)
    assert exc_info.value.parameter == "ping_rate_hz"


@given(
    gain=invalid_gain,
    device_id=valid_device_id,
    sonar_type=sonar_type_strategy,
    ping_rate_hz=valid_ping_rate,
    range_m=valid_range_m,
    angular_steps=valid_angular_steps,
    beam_count=valid_beam_count,
)
@settings(max_examples=200)
def test_invalid_gain_raises_configuration_error(
    gain: float,
    device_id: str,
    sonar_type: SonarType,
    ping_rate_hz: float,
    range_m: float,
    angular_steps: int,
    beam_count: int,
):
    """Feature: nanot-sonar-fleet, Property 4: Invalid Configuration Rejection

    Configs with gain outside 0.0–1.0 must be rejected with parameter='gain'.

    **Validates: Requirements 1.5**
    """
    config = SimulatorConfig(
        device_id=device_id,
        sonar_type=sonar_type,
        ping_rate_hz=ping_rate_hz,
        range_m=range_m,
        gain=gain,
        angular_steps=angular_steps,
        beam_count=beam_count,
    )
    with pytest.raises(ConfigurationError) as exc_info:
        validate_config(config)
    assert exc_info.value.parameter == "gain"


@given(
    angular_steps=invalid_angular_steps,
    device_id=valid_device_id,
    ping_rate_hz=valid_ping_rate,
    range_m=valid_range_m,
    gain=valid_gain,
    beam_count=valid_beam_count,
)
@settings(max_examples=200)
def test_invalid_angular_steps_raises_configuration_error_for_msis(
    angular_steps: int,
    device_id: str,
    ping_rate_hz: float,
    range_m: float,
    gain: float,
    beam_count: int,
):
    """Feature: nanot-sonar-fleet, Property 4: Invalid Configuration Rejection

    MSIS configs with angular_steps < 1 must be rejected with parameter='angular_steps'.

    **Validates: Requirements 1.5**
    """
    config = SimulatorConfig(
        device_id=device_id,
        sonar_type=SonarType.MSIS,
        ping_rate_hz=ping_rate_hz,
        range_m=range_m,
        gain=gain,
        angular_steps=angular_steps,
        beam_count=beam_count,
    )
    with pytest.raises(ConfigurationError) as exc_info:
        validate_config(config)
    assert exc_info.value.parameter == "angular_steps"


@given(
    beam_count=invalid_beam_count,
    device_id=valid_device_id,
    ping_rate_hz=valid_ping_rate,
    range_m=valid_range_m,
    gain=valid_gain,
    angular_steps=valid_angular_steps,
)
@settings(max_examples=200)
def test_invalid_beam_count_raises_configuration_error_for_fls(
    beam_count: int,
    device_id: str,
    ping_rate_hz: float,
    range_m: float,
    gain: float,
    angular_steps: int,
):
    """Feature: nanot-sonar-fleet, Property 4: Invalid Configuration Rejection

    FLS configs with beam_count < 1 must be rejected with parameter='beam_count'.

    **Validates: Requirements 1.5**
    """
    config = SimulatorConfig(
        device_id=device_id,
        sonar_type=SonarType.FLS,
        ping_rate_hz=ping_rate_hz,
        range_m=range_m,
        gain=gain,
        angular_steps=angular_steps,
        beam_count=beam_count,
    )
    with pytest.raises(ConfigurationError) as exc_info:
        validate_config(config)
    assert exc_info.value.parameter == "beam_count"


@given(count=invalid_device_count)
@settings(max_examples=200)
def test_invalid_device_count_raises_configuration_error(count: int):
    """Feature: nanot-sonar-fleet, Property 4: Invalid Configuration Rejection

    Device count outside 1–100 must be rejected with parameter='device_count'.

    **Validates: Requirements 1.5**
    """
    with pytest.raises(ConfigurationError) as exc_info:
        validate_device_count(count)
    assert exc_info.value.parameter == "device_count"
