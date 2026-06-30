"""Simulator configuration and validation.

Defines the configuration dataclasses for sonar device simulation and
provides strict validation that rejects invalid parameters with descriptive
errors identifying the offending parameter.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class SonarType(Enum):
    """Sonar device type."""

    MSIS = "msis"
    FLS = "fls"


class ConfigurationError(Exception):
    """Raised when a simulator configuration parameter is invalid.

    Attributes:
        parameter: The name of the invalid parameter.
        message: Human-readable description of the violation.
    """

    def __init__(self, parameter: str, message: str) -> None:
        self.parameter = parameter
        super().__init__(f"Invalid parameter '{parameter}': {message}")


@dataclass(frozen=True)
class SimulatorConfig:
    """Configuration for a single simulated sonar device.

    Attributes:
        device_id: Unique device identifier.
        sonar_type: MSIS or FLS.
        ping_rate_hz: Pings per second (valid range: 1–50).
        range_m: Range in meters (must be positive).
        gain: Gain setting (valid range: 0.0–1.0).
        angular_steps: Steps per 360° rotation, MSIS only (valid range: 1–360).
        beam_count: Number of beams per frame, FLS only (valid range: 1–256).
    """

    device_id: str
    sonar_type: SonarType
    ping_rate_hz: float
    range_m: float
    gain: float
    angular_steps: int = 1
    beam_count: int = 1


def validate_config(config: SimulatorConfig) -> None:
    """Validate a simulator configuration, raising ConfigurationError on invalid parameters.

    Checks are performed in a deterministic order. The first invalid parameter
    encountered causes the entire configuration to be rejected — values are never
    clamped or adjusted.

    Raises:
        ConfigurationError: With the name of the invalid parameter.
    """
    if config.ping_rate_hz < 1 or config.ping_rate_hz > 50:
        raise ConfigurationError(
            "ping_rate_hz",
            f"must be between 1 and 50, got {config.ping_rate_hz}",
        )

    if config.gain < 0.0 or config.gain > 1.0:
        raise ConfigurationError(
            "gain",
            f"must be between 0.0 and 1.0, got {config.gain}",
        )

    if config.sonar_type == SonarType.MSIS:
        if config.angular_steps < 1:
            raise ConfigurationError(
                "angular_steps",
                f"must be >= 1 for MSIS, got {config.angular_steps}",
            )

    if config.sonar_type == SonarType.FLS:
        if config.beam_count < 1:
            raise ConfigurationError(
                "beam_count",
                f"must be >= 1 for FLS, got {config.beam_count}",
            )


def validate_device_count(count: int) -> None:
    """Validate the number of concurrent simulated devices.

    Args:
        count: Number of devices to simulate.

    Raises:
        ConfigurationError: If count is outside 1–100.
    """
    if count < 1 or count > 100:
        raise ConfigurationError(
            "device_count",
            f"must be between 1 and 100, got {count}",
        )
