"""Property-based tests for device online/offline classification.

Tests correctness Property 12 from the NanoT Sonar Fleet design document
using Hypothesis for input generation.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from hypothesis import given, settings
from hypothesis import strategies as st

from src.dashboard.device_status import DeviceStatus, classify_device_status


# --- Strategies ---

# Generate timezone-aware datetimes (UTC) in a reasonable range
_utc_datetimes = st.datetimes(
    min_value=datetime(2000, 1, 1),
    max_value=datetime(2100, 1, 1),
    timezones=st.just(timezone.utc),
)

# Generate positive timeout durations (1 second to 1 day)
_timeouts = st.timedeltas(
    min_value=timedelta(seconds=1),
    max_value=timedelta(days=1),
)

# Generate non-negative elapsed durations for constructing last_seen from now
_elapsed_durations = st.timedeltas(
    min_value=timedelta(seconds=0),
    max_value=timedelta(days=2),
)


class TestDeviceOnlineOfflineClassification:
    """Property 12: Device Online/Offline Classification.

    *For any* device with a last_seen timestamp and a configured timeout
    duration, if the elapsed time since last_seen exceeds the timeout then
    the device status SHALL be OFFLINE; otherwise it SHALL be ONLINE.

    **Validates: Requirements 5.4**
    """

    @given(
        now=_utc_datetimes,
        timeout=_timeouts,
        elapsed=_elapsed_durations,
    )
    @settings(max_examples=200)
    def test_device_online_when_elapsed_within_timeout(
        self, now: datetime, timeout: timedelta, elapsed: timedelta
    ) -> None:
        """If elapsed <= timeout, device is classified as ONLINE.

        **Validates: Requirements 5.4**
        """
        # Constrain elapsed to be at most timeout (ONLINE case)
        if elapsed > timeout:
            elapsed = timeout

        last_seen = now - elapsed

        status = classify_device_status(last_seen=last_seen, now=now, timeout=timeout)

        assert status == DeviceStatus.ONLINE, (
            f"Expected ONLINE when elapsed ({elapsed}) <= timeout ({timeout}), "
            f"but got {status}. last_seen={last_seen}, now={now}"
        )

    @given(
        now=_utc_datetimes,
        timeout=_timeouts,
        extra=st.timedeltas(
            min_value=timedelta(microseconds=1),
            max_value=timedelta(days=1),
        ),
    )
    @settings(max_examples=200)
    def test_device_offline_when_elapsed_exceeds_timeout(
        self, now: datetime, timeout: timedelta, extra: timedelta
    ) -> None:
        """If elapsed > timeout, device is classified as OFFLINE.

        **Validates: Requirements 5.4**
        """
        # elapsed = timeout + extra, which is always > timeout
        elapsed = timeout + extra
        last_seen = now - elapsed

        status = classify_device_status(last_seen=last_seen, now=now, timeout=timeout)

        assert status == DeviceStatus.OFFLINE, (
            f"Expected OFFLINE when elapsed ({elapsed}) > timeout ({timeout}), "
            f"but got {status}. last_seen={last_seen}, now={now}"
        )

    @given(
        now=_utc_datetimes,
        timeout=_timeouts,
    )
    @settings(max_examples=200)
    def test_device_online_at_exact_timeout_boundary(
        self, now: datetime, timeout: timedelta
    ) -> None:
        """If elapsed == timeout exactly, device is classified as ONLINE.

        The specification states: if (now - last_seen) > timeout → OFFLINE,
        otherwise → ONLINE. So elapsed == timeout is the ONLINE boundary.

        **Validates: Requirements 5.4**
        """
        last_seen = now - timeout

        status = classify_device_status(last_seen=last_seen, now=now, timeout=timeout)

        assert status == DeviceStatus.ONLINE, (
            f"Expected ONLINE when elapsed == timeout ({timeout}), "
            f"but got {status}. last_seen={last_seen}, now={now}"
        )

    @given(
        now=_utc_datetimes,
        timeout=_timeouts,
        elapsed=_elapsed_durations,
    )
    @settings(max_examples=200)
    def test_classification_is_exhaustive(
        self, now: datetime, timeout: timedelta, elapsed: timedelta
    ) -> None:
        """For any valid inputs, the result is always either ONLINE or OFFLINE.

        **Validates: Requirements 5.4**
        """
        last_seen = now - elapsed

        status = classify_device_status(last_seen=last_seen, now=now, timeout=timeout)

        assert status in (DeviceStatus.ONLINE, DeviceStatus.OFFLINE), (
            f"Got unexpected status {status} for "
            f"elapsed={elapsed}, timeout={timeout}"
        )
