"""Unit tests for simulator configuration and validation."""

import pytest

from src.simulator.config import (
    ConfigurationError,
    SimulatorConfig,
    SonarType,
    validate_config,
    validate_device_count,
)


class TestSonarType:
    """Tests for SonarType enum."""

    def test_msis_value(self):
        assert SonarType.MSIS.value == "msis"

    def test_fls_value(self):
        assert SonarType.FLS.value == "fls"


class TestSimulatorConfig:
    """Tests for SimulatorConfig dataclass."""

    def test_create_msis_config(self):
        config = SimulatorConfig(
            device_id="msis-001",
            sonar_type=SonarType.MSIS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=0.5,
            angular_steps=360,
        )
        assert config.device_id == "msis-001"
        assert config.sonar_type == SonarType.MSIS
        assert config.ping_rate_hz == 10.0
        assert config.angular_steps == 360

    def test_create_fls_config(self):
        config = SimulatorConfig(
            device_id="fls-001",
            sonar_type=SonarType.FLS,
            ping_rate_hz=25.0,
            range_m=100.0,
            gain=0.8,
            beam_count=64,
        )
        assert config.device_id == "fls-001"
        assert config.sonar_type == SonarType.FLS
        assert config.beam_count == 64

    def test_config_is_frozen(self):
        config = SimulatorConfig(
            device_id="dev-001",
            sonar_type=SonarType.FLS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=0.5,
            beam_count=32,
        )
        with pytest.raises(Exception):
            config.ping_rate_hz = 20.0  # type: ignore[misc]


class TestValidateConfig:
    """Tests for validate_config()."""

    def test_valid_msis_config(self):
        config = SimulatorConfig(
            device_id="msis-001",
            sonar_type=SonarType.MSIS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=0.5,
            angular_steps=360,
        )
        validate_config(config)  # Should not raise

    def test_valid_fls_config(self):
        config = SimulatorConfig(
            device_id="fls-001",
            sonar_type=SonarType.FLS,
            ping_rate_hz=50.0,
            range_m=100.0,
            gain=1.0,
            beam_count=256,
        )
        validate_config(config)  # Should not raise

    def test_valid_boundary_ping_rate_min(self):
        config = SimulatorConfig(
            device_id="dev-001",
            sonar_type=SonarType.FLS,
            ping_rate_hz=1.0,
            range_m=10.0,
            gain=0.0,
            beam_count=1,
        )
        validate_config(config)  # Should not raise

    def test_valid_boundary_ping_rate_max(self):
        config = SimulatorConfig(
            device_id="dev-001",
            sonar_type=SonarType.FLS,
            ping_rate_hz=50.0,
            range_m=10.0,
            gain=1.0,
            beam_count=1,
        )
        validate_config(config)  # Should not raise

    def test_invalid_ping_rate_zero(self):
        config = SimulatorConfig(
            device_id="dev-001",
            sonar_type=SonarType.FLS,
            ping_rate_hz=0.0,
            range_m=50.0,
            gain=0.5,
            beam_count=32,
        )
        with pytest.raises(ConfigurationError) as exc_info:
            validate_config(config)
        assert exc_info.value.parameter == "ping_rate_hz"

    def test_invalid_ping_rate_too_high(self):
        config = SimulatorConfig(
            device_id="dev-001",
            sonar_type=SonarType.FLS,
            ping_rate_hz=51.0,
            range_m=50.0,
            gain=0.5,
            beam_count=32,
        )
        with pytest.raises(ConfigurationError) as exc_info:
            validate_config(config)
        assert exc_info.value.parameter == "ping_rate_hz"

    def test_invalid_ping_rate_negative(self):
        config = SimulatorConfig(
            device_id="dev-001",
            sonar_type=SonarType.FLS,
            ping_rate_hz=-5.0,
            range_m=50.0,
            gain=0.5,
            beam_count=32,
        )
        with pytest.raises(ConfigurationError) as exc_info:
            validate_config(config)
        assert exc_info.value.parameter == "ping_rate_hz"

    def test_invalid_gain_negative(self):
        config = SimulatorConfig(
            device_id="dev-001",
            sonar_type=SonarType.FLS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=-0.1,
            beam_count=32,
        )
        with pytest.raises(ConfigurationError) as exc_info:
            validate_config(config)
        assert exc_info.value.parameter == "gain"

    def test_invalid_gain_above_one(self):
        config = SimulatorConfig(
            device_id="dev-001",
            sonar_type=SonarType.FLS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=2.0,
            beam_count=32,
        )
        with pytest.raises(ConfigurationError) as exc_info:
            validate_config(config)
        assert exc_info.value.parameter == "gain"

    def test_invalid_angular_steps_zero(self):
        config = SimulatorConfig(
            device_id="msis-001",
            sonar_type=SonarType.MSIS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=0.5,
            angular_steps=0,
        )
        with pytest.raises(ConfigurationError) as exc_info:
            validate_config(config)
        assert exc_info.value.parameter == "angular_steps"

    def test_invalid_angular_steps_negative(self):
        config = SimulatorConfig(
            device_id="msis-001",
            sonar_type=SonarType.MSIS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=0.5,
            angular_steps=-1,
        )
        with pytest.raises(ConfigurationError) as exc_info:
            validate_config(config)
        assert exc_info.value.parameter == "angular_steps"

    def test_invalid_beam_count_zero(self):
        config = SimulatorConfig(
            device_id="fls-001",
            sonar_type=SonarType.FLS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=0.5,
            beam_count=0,
        )
        with pytest.raises(ConfigurationError) as exc_info:
            validate_config(config)
        assert exc_info.value.parameter == "beam_count"

    def test_invalid_beam_count_negative(self):
        config = SimulatorConfig(
            device_id="fls-001",
            sonar_type=SonarType.FLS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=0.5,
            beam_count=-10,
        )
        with pytest.raises(ConfigurationError) as exc_info:
            validate_config(config)
        assert exc_info.value.parameter == "beam_count"

    def test_angular_steps_not_checked_for_fls(self):
        """FLS configs don't validate angular_steps."""
        config = SimulatorConfig(
            device_id="fls-001",
            sonar_type=SonarType.FLS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=0.5,
            angular_steps=0,  # Invalid value but irrelevant for FLS
            beam_count=32,
        )
        validate_config(config)  # Should not raise

    def test_beam_count_not_checked_for_msis(self):
        """MSIS configs don't validate beam_count."""
        config = SimulatorConfig(
            device_id="msis-001",
            sonar_type=SonarType.MSIS,
            ping_rate_hz=10.0,
            range_m=50.0,
            gain=0.5,
            angular_steps=180,
            beam_count=0,  # Invalid value but irrelevant for MSIS
        )
        validate_config(config)  # Should not raise

    def test_error_message_contains_parameter_name(self):
        config = SimulatorConfig(
            device_id="dev-001",
            sonar_type=SonarType.FLS,
            ping_rate_hz=0.5,
            range_m=50.0,
            gain=0.5,
            beam_count=32,
        )
        with pytest.raises(ConfigurationError) as exc_info:
            validate_config(config)
        assert "ping_rate_hz" in str(exc_info.value)


class TestValidateDeviceCount:
    """Tests for validate_device_count()."""

    def test_valid_count_one(self):
        validate_device_count(1)  # Should not raise

    def test_valid_count_hundred(self):
        validate_device_count(100)  # Should not raise

    def test_valid_count_mid(self):
        validate_device_count(50)  # Should not raise

    def test_invalid_count_zero(self):
        with pytest.raises(ConfigurationError) as exc_info:
            validate_device_count(0)
        assert exc_info.value.parameter == "device_count"

    def test_invalid_count_negative(self):
        with pytest.raises(ConfigurationError) as exc_info:
            validate_device_count(-1)
        assert exc_info.value.parameter == "device_count"

    def test_invalid_count_above_hundred(self):
        with pytest.raises(ConfigurationError) as exc_info:
            validate_device_count(101)
        assert exc_info.value.parameter == "device_count"

    def test_invalid_count_large(self):
        with pytest.raises(ConfigurationError) as exc_info:
            validate_device_count(1000)
        assert exc_info.value.parameter == "device_count"
