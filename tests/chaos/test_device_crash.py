"""Chaos test: Edge device (simulator pod) crash and automatic restart.

Validates:
- Kubernetes restarts the workload automatically after unexpected
  termination (Requirement 8.1)
- Telemetry resumes after the simulator pod is restarted

Test procedure:
1. Verify simulator pod is running and producing telemetry
2. Kill the simulator pod (simulated device crash)
3. Verify Kubernetes restarts the pod automatically
4. Verify telemetry production resumes after restart

Requirements: 8.1, 14.3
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
SIMULATOR_LABEL = "app=sonar-simulator"
INGESTION_LABEL = "app=sonar-ingestion"

# Maximum time to wait for pod restart
MAX_RESTART_SECONDS = 60


@requires_cluster
@requires_namespace
class TestDeviceCrash:
    """Chaos test: simulator pod crash and Kubernetes automatic restart.

    Validates: Requirements 8.1, 14.3
    """

    def test_simulator_pod_is_running(self, kubectl: KubectlHelper) -> None:
        """Precondition: verify the simulator pod is running and ready."""
        pods = kubectl.get_pods(SIMULATOR_LABEL)
        assert len(pods) > 0, (
            f"No pods found with label '{SIMULATOR_LABEL}' in namespace "
            f"'{kubectl.namespace}'. Is the simulator deployed?"
        )
        running_pods = [p for p in pods if p.ready and p.status == "Running"]
        assert len(running_pods) > 0, (
            f"Simulator pod exists but is not ready. Pod statuses: "
            f"{[(p.name, p.status, p.ready) for p in pods]}"
        )

    def test_device_crash_auto_restart(self, kubectl: KubectlHelper) -> None:
        """Kill the simulator pod and verify Kubernetes restarts it.

        This validates that when an Edge_Device workload terminates
        unexpectedly, the Edge_Cluster restarts it automatically
        (Requirement 8.1).

        Validates: Requirement 8.1
        """
        # Step 1: Get current simulator pod info
        sim_pods = kubectl.get_pods(SIMULATOR_LABEL)
        assert len(sim_pods) > 0, "No simulator pods found for chaos test."
        original_pod = sim_pods[0]
        assert original_pod.ready, "Simulator pod is not ready before test."
        original_pod_name = original_pod.name
        original_restarts = original_pod.restarts

        # Step 2: Kill the simulator pod (immediate termination)
        kill_time = time.time()
        deleted = kubectl.delete_pod(original_pod_name, grace_period=0)
        assert deleted, (
            f"Failed to delete simulator pod '{original_pod_name}'. "
            "Check RBAC permissions."
        )

        # Step 3: Wait for the old pod to terminate
        terminated = kubectl.wait_for_pod_terminated(
            original_pod_name, timeout_seconds=30
        )
        assert terminated, (
            f"Simulator pod '{original_pod_name}' was not terminated "
            "within 30s."
        )

        # Step 4: Wait for a new simulator pod to become ready
        # The Deployment controller should schedule a replacement
        pod_ready = kubectl.wait_for_pod_ready(
            SIMULATOR_LABEL, timeout_seconds=MAX_RESTART_SECONDS
        )
        restart_time = time.time()

        assert pod_ready, (
            f"Simulator pod did not restart within {MAX_RESTART_SECONDS}s. "
            f"Kubernetes may not be auto-restarting the workload "
            f"(Requirement 8.1)."
        )

        # Step 5: Verify the new pod is a different instance or has
        # incremented restart count
        new_pods = kubectl.get_pods(SIMULATOR_LABEL)
        assert len(new_pods) > 0, "No simulator pods after restart."
        new_pod = new_pods[0]

        # Either the pod name changed (new pod from Deployment) or
        # restarts incremented (same pod restarted by kubelet)
        pod_replaced = new_pod.name != original_pod_name
        restart_incremented = new_pod.restarts > original_restarts
        assert pod_replaced or restart_incremented, (
            f"Pod was not restarted. Original: {original_pod_name} "
            f"(restarts={original_restarts}), "
            f"Current: {new_pod.name} (restarts={new_pod.restarts})."
        )

        # Log restart timing
        restart_duration = restart_time - kill_time
        print(
            f"\n--- Device Crash Recovery ---\n"
            f"  Original pod: {original_pod_name}\n"
            f"  New pod:      {new_pod.name}\n"
            f"  Restart time: {restart_duration:.1f}s\n"
            f"--- End ---\n"
        )

    def test_telemetry_resumes_after_restart(
        self, kubectl: KubectlHelper
    ) -> None:
        """Verify telemetry production resumes after simulator restart.

        After the simulator pod is restarted, it should begin generating
        and publishing sonar frames again. We verify by checking that the
        simulator's pings_total metric increases over a short observation
        window.

        Validates: Requirement 8.1 (telemetry resumes after restart)
        """
        # Step 1: Get the simulator pod and verify it's running
        sim_pods = kubectl.get_pods(SIMULATOR_LABEL)
        assert len(sim_pods) > 0, "No simulator pods found."
        original_pod = sim_pods[0]
        assert original_pod.ready, "Simulator pod is not ready."
        original_pod_name = original_pod.name

        # Step 2: Kill the pod
        kubectl.delete_pod(original_pod_name, grace_period=0)
        kubectl.wait_for_pod_terminated(original_pod_name, timeout_seconds=30)

        # Step 3: Wait for restart
        pod_ready = kubectl.wait_for_pod_ready(
            SIMULATOR_LABEL, timeout_seconds=MAX_RESTART_SECONDS
        )
        assert pod_ready, "Simulator pod did not restart."

        # Step 4: Give the simulator a few seconds to start generating frames
        time.sleep(5)

        # Step 5: Take a first metrics sample
        metrics_before = kubectl.get_metrics_endpoint(
            SIMULATOR_LABEL, port=9090, path="/metrics"
        )
        pings_before = _parse_pings_total(metrics_before)

        # Wait a bit for more frames to be generated
        time.sleep(5)

        # Step 6: Take a second metrics sample
        metrics_after = kubectl.get_metrics_endpoint(
            SIMULATOR_LABEL, port=9090, path="/metrics"
        )
        pings_after = _parse_pings_total(metrics_after)

        # Step 7: Verify telemetry resumed (pings increased)
        if pings_before is not None and pings_after is not None:
            assert pings_after > pings_before, (
                f"Telemetry did not resume after restart. "
                f"Pings before: {pings_before}, after: {pings_after}. "
                f"The simulator may not be generating frames."
            )
        elif pings_after is not None:
            # At least we can verify pings are being generated
            assert pings_after > 0, (
                "Simulator is not generating pings after restart."
            )
        else:
            pytest.skip(
                "Could not read metrics from simulator pod "
                "(wget may not be available in the container)."
            )


def _parse_pings_total(metrics_text: str | None) -> int | None:
    """Parse sonar_pings_generated_total from Prometheus text output.

    Sums across all device_id labels to get a total ping count.

    Returns:
        Total pings count or None if metric not found.
    """
    if metrics_text is None:
        return None
    total = 0
    found = False
    for line in metrics_text.splitlines():
        line = line.strip()
        if line.startswith("sonar_pings_generated_total") and not line.startswith("#"):
            parts = line.split()
            if len(parts) >= 2:
                try:
                    total += int(float(parts[-1]))
                    found = True
                except (ValueError, IndexError):
                    pass
    return total if found else None
