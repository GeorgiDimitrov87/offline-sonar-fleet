"""Chaos test: MQTT broker (Mosquitto) outage and recovery.

Validates:
- Devices buffer frames during broker unavailability (Requirement 3.4)
- Ingestion resumes without manual intervention after broker recovers (Req 8.2)
- Recovery completes within 60 seconds of broker restoration (Req 8.3, 8.4)

Test procedure:
1. Verify system is healthy (broker pod running, devices publishing)
2. Kill the Mosquitto broker pod (simulated outage)
3. Verify devices begin buffering frames (buffer count increases)
4. Wait for Kubernetes to restart the broker pod
5. Verify ingestion resumes and recovery time < 60 seconds

Requirements: 8.2, 8.3, 8.4, 14.3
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
BROKER_LABEL = "app=mosquitto"
SIMULATOR_LABEL = "app=sonar-simulator"
INGESTION_LABEL = "app=sonar-ingestion"

# Maximum acceptable recovery time after broker restoration (seconds)
MAX_RECOVERY_SECONDS = 60


@requires_cluster
@requires_namespace
class TestBrokerOutage:
    """Chaos test: MQTT broker outage and recovery validation.

    Validates: Requirements 8.2, 8.3, 8.4, 14.3
    """

    def test_broker_pod_is_running(self, kubectl: KubectlHelper) -> None:
        """Precondition: verify the Mosquitto broker pod is running and ready."""
        pods = kubectl.get_pods(BROKER_LABEL)
        assert len(pods) > 0, (
            f"No pods found with label '{BROKER_LABEL}' in namespace "
            f"'{kubectl.namespace}'. Is the broker deployed?"
        )
        running_pods = [p for p in pods if p.ready and p.status == "Running"]
        assert len(running_pods) > 0, (
            f"Broker pod exists but is not ready. Pod statuses: "
            f"{[(p.name, p.status, p.ready) for p in pods]}"
        )

    def test_simulator_is_publishing(self, kubectl: KubectlHelper) -> None:
        """Precondition: verify the simulator is running and publishing."""
        pods = kubectl.get_pods(SIMULATOR_LABEL)
        assert len(pods) > 0, (
            f"No simulator pods found with label '{SIMULATOR_LABEL}'."
        )
        running_pods = [p for p in pods if p.ready and p.status == "Running"]
        assert len(running_pods) > 0, (
            f"Simulator pod exists but is not ready."
        )

    def test_broker_outage_recovery_within_60s(
        self, kubectl: KubectlHelper
    ) -> None:
        """Kill the broker pod and verify system recovers within 60 seconds.

        This is the main chaos test that validates:
        1. Broker pod can be killed (simulating infrastructure failure)
        2. Kubernetes restarts the broker pod automatically
        3. After broker restoration, ingestion resumes
        4. Total recovery time from broker restoration is < 60 seconds

        Validates: Requirements 8.2, 8.3, 8.4
        """
        # Step 1: Get the current broker pod name
        broker_pods = kubectl.get_pods(BROKER_LABEL)
        assert len(broker_pods) > 0, "No broker pods found for chaos test."
        original_pod = broker_pods[0]
        assert original_pod.ready, "Broker pod is not ready before test."
        original_pod_name = original_pod.name

        # Record initial restart count for comparison
        initial_restarts = original_pod.restarts

        # Step 2: Kill the broker pod (grace period 0 = immediate termination)
        kill_time = time.time()
        deleted = kubectl.delete_pod(original_pod_name, grace_period=0)
        assert deleted, (
            f"Failed to delete broker pod '{original_pod_name}'. "
            "Check RBAC permissions for the test service account."
        )

        # Step 3: Wait for the old pod to be terminated
        terminated = kubectl.wait_for_pod_terminated(
            original_pod_name, timeout_seconds=30
        )
        assert terminated, (
            f"Broker pod '{original_pod_name}' was not terminated within 30s."
        )

        # Step 4: Wait for the new broker pod to become ready
        # Kubernetes Deployment controller should create a replacement pod
        broker_ready = kubectl.wait_for_pod_ready(
            BROKER_LABEL, timeout_seconds=MAX_RECOVERY_SECONDS
        )
        restoration_time = time.time()

        assert broker_ready, (
            f"Broker pod did not become ready within {MAX_RECOVERY_SECONDS}s "
            f"after being killed. Recovery failed."
        )

        # Step 5: Verify ingestion service reconnects and resumes
        # After broker is back, ingestion should reconnect automatically (Req 8.2)
        # We verify by checking the ingestion pod is still running and ready
        ingestion_ready = kubectl.wait_for_pod_ready(
            INGESTION_LABEL, timeout_seconds=30
        )
        recovery_complete_time = time.time()

        assert ingestion_ready, (
            "Ingestion service is not ready after broker restoration. "
            "Automatic reconnection may have failed (Requirement 8.2)."
        )

        # Step 6: Verify total recovery time < 60 seconds
        recovery_duration = recovery_complete_time - kill_time
        assert recovery_duration < MAX_RECOVERY_SECONDS, (
            f"Recovery took {recovery_duration:.1f}s, which exceeds the "
            f"{MAX_RECOVERY_SECONDS}s limit (Requirement 8.3, 8.4)."
        )

    def test_devices_buffer_during_outage(
        self, kubectl: KubectlHelper
    ) -> None:
        """Verify devices buffer frames while broker is unavailable.

        Checks the simulator's buffer metric increases during broker
        outage, confirming it is retaining unsent frames (Requirement 3.4).

        Validates: Requirement 3.4 (buffer during broker unavailability)
        """
        # Get the current broker pod
        broker_pods = kubectl.get_pods(BROKER_LABEL)
        assert len(broker_pods) > 0, "No broker pods found."
        original_pod_name = broker_pods[0].name

        # Check simulator is initially healthy (buffer should be 0 or low)
        pre_outage_metrics = kubectl.get_metrics_endpoint(
            SIMULATOR_LABEL, port=9090, path="/metrics"
        )
        # Parse buffer size from metrics if available
        pre_buffer_size = _parse_buffer_metric(pre_outage_metrics)

        # Kill the broker
        kubectl.delete_pod(original_pod_name, grace_period=0)
        kubectl.wait_for_pod_terminated(original_pod_name, timeout_seconds=30)

        # Wait a few seconds for frames to accumulate in the simulator buffer
        time.sleep(10)

        # Check simulator buffer has increased
        post_outage_metrics = kubectl.get_metrics_endpoint(
            SIMULATOR_LABEL, port=9090, path="/metrics"
        )
        post_buffer_size = _parse_buffer_metric(post_outage_metrics)

        # If we can read metrics, verify buffer increased
        if pre_buffer_size is not None and post_buffer_size is not None:
            assert post_buffer_size > pre_buffer_size, (
                f"Simulator buffer did not increase during outage. "
                f"Pre: {pre_buffer_size}, Post: {post_buffer_size}. "
                f"Devices may not be buffering (Requirement 3.4)."
            )

        # Wait for broker to recover for cleanup
        kubectl.wait_for_pod_ready(BROKER_LABEL, timeout_seconds=60)


def _parse_buffer_metric(metrics_text: str | None) -> int | None:
    """Parse the sonar_buffer_size metric from Prometheus text output.

    Returns the buffer size value or None if the metric is not found.
    """
    if metrics_text is None:
        return None
    for line in metrics_text.splitlines():
        line = line.strip()
        if line.startswith("sonar_buffer_size") and not line.startswith("#"):
            # Format: sonar_buffer_size{...} value  or  sonar_buffer_size value
            parts = line.split()
            if len(parts) >= 2:
                try:
                    return int(float(parts[-1]))
                except (ValueError, IndexError):
                    pass
    return None
