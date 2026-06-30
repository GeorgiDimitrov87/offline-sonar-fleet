"""Chaos test: Time-Series Database (VictoriaMetrics) outage and recovery.

Validates:
- Processing service buffers metrics while TSDB is unavailable (Req 4.5)
- Buffered metrics are flushed to the store on recovery (Req 4.5)
- Processing continues during TSDB outage (no data loss for in-flight frames)

Test procedure:
1. Verify VictoriaMetrics pod is running and processing service is healthy
2. Kill the VictoriaMetrics pod (simulated TSDB outage)
3. Verify processing service continues operating (buffer grows)
4. Wait for Kubernetes to restart VictoriaMetrics
5. Verify buffered metrics are flushed after TSDB recovery

Requirements: 4.5, 8.5, 14.3
"""

from __future__ import annotations

import time

import pytest

from tests.chaos.conftest import (
    KubectlHelper,
    requires_cluster,
    requires_namespace,
)


# Label selectors for nanot-sonar components
TSDB_LABEL = "app=victoriametrics"
PROCESSING_LABEL = "app=sonar-processing"
SIMULATOR_LABEL = "app=sonar-simulator"

# Maximum time to wait for TSDB recovery
MAX_RECOVERY_SECONDS = 60


@requires_cluster
@requires_namespace
class TestTSDBOutage:
    """Chaos test: VictoriaMetrics outage — verify buffering and flush.

    Validates: Requirements 4.5, 8.5, 14.3
    """

    def test_tsdb_pod_is_running(self, kubectl: KubectlHelper) -> None:
        """Precondition: verify VictoriaMetrics pod is running and ready."""
        pods = kubectl.get_pods(TSDB_LABEL)
        assert len(pods) > 0, (
            f"No pods found with label '{TSDB_LABEL}' in namespace "
            f"'{kubectl.namespace}'. Is VictoriaMetrics deployed?"
        )
        running_pods = [p for p in pods if p.ready and p.status == "Running"]
        assert len(running_pods) > 0, (
            f"VictoriaMetrics pod exists but is not ready. Pod statuses: "
            f"{[(p.name, p.status, p.ready) for p in pods]}"
        )

    def test_processing_service_is_running(
        self, kubectl: KubectlHelper
    ) -> None:
        """Precondition: verify the processing service is running."""
        pods = kubectl.get_pods(PROCESSING_LABEL)
        assert len(pods) > 0, (
            f"No pods found with label '{PROCESSING_LABEL}' in namespace "
            f"'{kubectl.namespace}'. Is the processing service deployed?"
        )
        running_pods = [p for p in pods if p.ready and p.status == "Running"]
        assert len(running_pods) > 0, (
            f"Processing service pod exists but is not ready."
        )

    def test_tsdb_outage_buffering_and_recovery(
        self, kubectl: KubectlHelper
    ) -> None:
        """Kill VictoriaMetrics, verify buffering, verify flush on recovery.

        This is the main TSDB chaos test that validates:
        1. Processing service buffers metrics during TSDB unavailability
        2. Kubernetes restarts VictoriaMetrics automatically
        3. Buffered metrics are flushed to the store after recovery

        Validates: Requirements 4.5, 8.5
        """
        # Step 1: Get current TSDB pod
        tsdb_pods = kubectl.get_pods(TSDB_LABEL)
        assert len(tsdb_pods) > 0, "No VictoriaMetrics pods found."
        original_pod = tsdb_pods[0]
        assert original_pod.ready, "VictoriaMetrics pod is not ready."
        original_pod_name = original_pod.name

        # Step 2: Record pre-outage buffer size from processing service
        pre_buffer = _get_processing_buffer_size(kubectl)

        # Step 3: Kill VictoriaMetrics pod (simulate TSDB failure)
        kill_time = time.time()
        deleted = kubectl.delete_pod(original_pod_name, grace_period=0)
        assert deleted, (
            f"Failed to delete VictoriaMetrics pod '{original_pod_name}'. "
            "Check RBAC permissions."
        )

        # Step 4: Wait for old pod to terminate
        terminated = kubectl.wait_for_pod_terminated(
            original_pod_name, timeout_seconds=30
        )
        assert terminated, (
            f"VictoriaMetrics pod '{original_pod_name}' was not terminated "
            "within 30s."
        )

        # Step 5: Verify processing service is still running (not crashed)
        # It should continue processing frames and buffering metrics
        processing_pods = kubectl.get_pods(PROCESSING_LABEL)
        processing_running = [
            p for p in processing_pods if p.ready and p.status == "Running"
        ]
        assert len(processing_running) > 0, (
            "Processing service crashed during TSDB outage. "
            "It should continue operating and buffer metrics (Req 4.5)."
        )

        # Step 6: Wait for some frames to accumulate in the buffer
        time.sleep(10)

        # Step 7: Check that the processing buffer has grown
        during_outage_buffer = _get_processing_buffer_size(kubectl)
        if pre_buffer is not None and during_outage_buffer is not None:
            assert during_outage_buffer > pre_buffer, (
                f"Processing buffer did not grow during TSDB outage. "
                f"Pre: {pre_buffer}, During: {during_outage_buffer}. "
                f"Service may not be buffering (Requirement 4.5)."
            )

        # Step 8: Wait for VictoriaMetrics to recover
        tsdb_ready = kubectl.wait_for_pod_ready(
            TSDB_LABEL, timeout_seconds=MAX_RECOVERY_SECONDS
        )
        recovery_time = time.time()

        assert tsdb_ready, (
            f"VictoriaMetrics did not recover within {MAX_RECOVERY_SECONDS}s."
        )

        # Step 9: Wait for buffer to flush (give processing service time
        # to detect store availability and flush)
        time.sleep(15)

        # Step 10: Verify buffer has been flushed (size decreased)
        post_recovery_buffer = _get_processing_buffer_size(kubectl)
        if during_outage_buffer is not None and post_recovery_buffer is not None:
            assert post_recovery_buffer < during_outage_buffer, (
                f"Processing buffer was not flushed after TSDB recovery. "
                f"During outage: {during_outage_buffer}, "
                f"After recovery: {post_recovery_buffer}. "
                f"Flush may have failed (Requirement 4.5)."
            )

        # Log recovery timing
        recovery_duration = recovery_time - kill_time
        print(
            f"\n--- TSDB Outage Recovery ---\n"
            f"  Original pod:        {original_pod_name}\n"
            f"  Recovery time:       {recovery_duration:.1f}s\n"
            f"  Pre-outage buffer:   {pre_buffer}\n"
            f"  During outage:       {during_outage_buffer}\n"
            f"  Post-recovery:       {post_recovery_buffer}\n"
            f"--- End ---\n"
        )

    def test_processing_continues_during_outage(
        self, kubectl: KubectlHelper
    ) -> None:
        """Verify processing service continues processing frames during
        TSDB outage (it does not crash or stop).

        The frames_processed counter should keep incrementing even when
        the store is unavailable.

        Validates: Requirement 4.5 (continue processing, buffer results)
        """
        # Get TSDB pod
        tsdb_pods = kubectl.get_pods(TSDB_LABEL)
        assert len(tsdb_pods) > 0, "No VictoriaMetrics pods found."
        original_pod_name = tsdb_pods[0].name

        # Get initial frames_processed count
        frames_before = _get_frames_processed(kubectl)

        # Kill TSDB
        kubectl.delete_pod(original_pod_name, grace_period=0)
        kubectl.wait_for_pod_terminated(original_pod_name, timeout_seconds=30)

        # Wait for some processing to occur
        time.sleep(10)

        # Check frames_processed has increased
        frames_after = _get_frames_processed(kubectl)

        if frames_before is not None and frames_after is not None:
            assert frames_after > frames_before, (
                f"Processing stopped during TSDB outage. "
                f"Frames before: {frames_before}, after: {frames_after}. "
                f"Processing service should continue (Requirement 4.5)."
            )

        # Clean up: wait for TSDB to recover
        kubectl.wait_for_pod_ready(TSDB_LABEL, timeout_seconds=MAX_RECOVERY_SECONDS)


def _get_processing_buffer_size(kubectl: KubectlHelper) -> int | None:
    """Get the processing_buffer_size metric from the processing service.

    Returns:
        Current buffer size or None if unavailable.
    """
    metrics_text = kubectl.get_metrics_endpoint(
        PROCESSING_LABEL, port=9090, path="/metrics"
    )
    if metrics_text is None:
        return None
    for line in metrics_text.splitlines():
        line = line.strip()
        if line.startswith("processing_buffer_size") and not line.startswith("#"):
            parts = line.split()
            if len(parts) >= 2:
                try:
                    return int(float(parts[-1]))
                except (ValueError, IndexError):
                    pass
    return None


def _get_frames_processed(kubectl: KubectlHelper) -> int | None:
    """Get total frames processed from the processing service metrics.

    Sums the processing_frames_processed_total counter across all device_id
    labels.

    Returns:
        Total frames processed or None if unavailable.
    """
    metrics_text = kubectl.get_metrics_endpoint(
        PROCESSING_LABEL, port=9090, path="/metrics"
    )
    if metrics_text is None:
        return None
    total = 0
    found = False
    for line in metrics_text.splitlines():
        line = line.strip()
        if line.startswith("processing_frames_processed_total") and not line.startswith(
            "#"
        ):
            parts = line.split()
            if len(parts) >= 2:
                try:
                    total += int(float(parts[-1]))
                    found = True
                except (ValueError, IndexError):
                    pass
    return total if found else None
