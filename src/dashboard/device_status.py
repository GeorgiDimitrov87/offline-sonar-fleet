"""Device online/offline classification for NanoT Sonar Fleet dashboard.

Classifies edge devices as online or offline based on their last telemetry
timestamp relative to a configured timeout.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from enum import Enum


class DeviceStatus(Enum):
    """Status of an edge device based on telemetry recency."""

    ONLINE = "online"
    OFFLINE = "offline"


def classify_device_status(
    last_seen: datetime,
    now: datetime,
    timeout: timedelta | float,
) -> DeviceStatus:
    """Classify a device as online or offline based on last telemetry time.

    For any device, if (now - last_seen) > timeout, status is OFFLINE.
    Otherwise (elapsed <= timeout), status is ONLINE.

    Args:
        last_seen: The timestamp of the last received telemetry from the device.
        now: The current timestamp to compare against.
        timeout: The maximum duration of silence before a device is considered
            offline. Can be a timedelta or a float/int representing seconds.

    Returns:
        DeviceStatus.ONLINE if elapsed time <= timeout, DeviceStatus.OFFLINE otherwise.
    """
    if isinstance(timeout, (int, float)):
        timeout = timedelta(seconds=timeout)

    elapsed = now - last_seen

    if elapsed <= timeout:
        return DeviceStatus.ONLINE
    return DeviceStatus.OFFLINE
