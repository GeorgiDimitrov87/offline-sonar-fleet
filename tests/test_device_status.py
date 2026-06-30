"""Unit tests for device status classification.

Tests cover:
- ONLINE classification when elapsed time <= timeout
- OFFLINE classification when elapsed time > timeout
- Boundary case: elapsed time exactly equals timeout → ONLINE
- Timeout as float (seconds) and timedelta
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from src.dashboard.device_status import DeviceStatus, classify_device_status


class TestClassifyDeviceStatus:
    """Tests for classify_device_status function."""

    def test_device_online_within_timeout(self) -> None:
        """Device seen recently should be ONLINE."""
        now = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
        last_seen = datetime(2024, 1, 15, 11, 59, 30, tzinfo=timezone.utc)
        timeout = timedelta(seconds=60)

        result = classify_device_status(last_seen, now, timeout)

        assert result == DeviceStatus.ONLINE

    def test_device_offline_beyond_timeout(self) -> None:
        """Device not seen for longer than timeout should be OFFLINE."""
        now = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
        last_seen = datetime(2024, 1, 15, 11, 58, 0, tzinfo=timezone.utc)
        timeout = timedelta(seconds=60)

        result = classify_device_status(last_seen, now, timeout)

        assert result == DeviceStatus.OFFLINE

    def test_device_online_at_exact_timeout_boundary(self) -> None:
        """Device seen exactly at the timeout boundary should be ONLINE."""
        now = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
        last_seen = datetime(2024, 1, 15, 11, 59, 0, tzinfo=timezone.utc)
        timeout = timedelta(seconds=60)

        result = classify_device_status(last_seen, now, timeout)

        assert result == DeviceStatus.ONLINE

    def test_device_online_just_seen(self) -> None:
        """Device seen at 'now' (zero elapsed) should be ONLINE."""
        now = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
        last_seen = now
        timeout = timedelta(seconds=30)

        result = classify_device_status(last_seen, now, timeout)

        assert result == DeviceStatus.ONLINE

    def test_timeout_as_float_seconds_online(self) -> None:
        """Timeout given as float seconds should work correctly (ONLINE)."""
        now = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
        last_seen = datetime(2024, 1, 15, 11, 59, 50, tzinfo=timezone.utc)
        timeout = 30.0  # 30 seconds

        result = classify_device_status(last_seen, now, timeout)

        assert result == DeviceStatus.ONLINE

    def test_timeout_as_float_seconds_offline(self) -> None:
        """Timeout given as float seconds should work correctly (OFFLINE)."""
        now = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
        last_seen = datetime(2024, 1, 15, 11, 59, 0, tzinfo=timezone.utc)
        timeout = 30.0  # 30 seconds

        result = classify_device_status(last_seen, now, timeout)

        assert result == DeviceStatus.OFFLINE

    def test_timeout_as_integer_seconds(self) -> None:
        """Timeout given as integer seconds should work correctly."""
        now = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
        last_seen = datetime(2024, 1, 15, 11, 59, 50, tzinfo=timezone.utc)
        timeout = 30  # 30 seconds as int

        result = classify_device_status(last_seen, now, timeout)

        assert result == DeviceStatus.ONLINE

    def test_large_timeout_device_online(self) -> None:
        """Device should be ONLINE even with hours since last seen if timeout is large."""
        now = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
        last_seen = datetime(2024, 1, 15, 10, 0, 0, tzinfo=timezone.utc)
        timeout = timedelta(hours=3)

        result = classify_device_status(last_seen, now, timeout)

        assert result == DeviceStatus.ONLINE


class TestDeviceStatusEnum:
    """Tests for DeviceStatus enum values."""

    def test_online_value(self) -> None:
        assert DeviceStatus.ONLINE.value == "online"

    def test_offline_value(self) -> None:
        assert DeviceStatus.OFFLINE.value == "offline"
