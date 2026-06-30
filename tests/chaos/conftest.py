"""Shared fixtures for chaos tests.

Provides cluster availability detection and kubectl helpers. All chaos tests
are skipped when no Kubernetes cluster is available.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import time
from dataclasses import dataclass

import pytest


# ---------------------------------------------------------------------------
# Cluster availability detection
# ---------------------------------------------------------------------------

NAMESPACE = "nanot-sonar"
KUBECTL_TIMEOUT = 30


def _kubectl_available() -> bool:
    """Check if kubectl is installed and accessible."""
    return shutil.which("kubectl") is not None


def _cluster_reachable() -> bool:
    """Check if kubectl can reach the cluster API server."""
    if not _kubectl_available():
        return False
    try:
        result = subprocess.run(
            ["kubectl", "cluster-info"],
            capture_output=True,
            timeout=KUBECTL_TIMEOUT,
        )
        return result.returncode == 0
    except (subprocess.TimeoutExpired, OSError):
        return False


def _namespace_exists() -> bool:
    """Check if the nanot-sonar namespace exists on the cluster."""
    if not _cluster_reachable():
        return False
    try:
        result = subprocess.run(
            ["kubectl", "get", "namespace", NAMESPACE],
            capture_output=True,
            timeout=KUBECTL_TIMEOUT,
        )
        return result.returncode == 0
    except (subprocess.TimeoutExpired, OSError):
        return False


# Skip marker applied to all chaos tests
requires_cluster = pytest.mark.skipif(
    not _cluster_reachable(),
    reason="Kubernetes cluster is not reachable (kubectl cluster-info failed)",
)

requires_namespace = pytest.mark.skipif(
    not _namespace_exists(),
    reason=f"Namespace '{NAMESPACE}' does not exist on the cluster",
)


# ---------------------------------------------------------------------------
# Kubectl helper utilities
# ---------------------------------------------------------------------------


@dataclass
class PodInfo:
    """Minimal pod information for chaos test assertions."""

    name: str
    status: str
    ready: bool
    restarts: int


class KubectlHelper:
    """Helper class providing kubectl operations for chaos tests."""

    def __init__(self, namespace: str = NAMESPACE) -> None:
        self.namespace = namespace

    def run(
        self, args: list[str], timeout: int = KUBECTL_TIMEOUT
    ) -> subprocess.CompletedProcess[str]:
        """Run a kubectl command and return the result.

        Args:
            args: kubectl subcommand arguments (without 'kubectl' prefix).
            timeout: Maximum time to wait for the command.

        Returns:
            CompletedProcess with stdout/stderr captured as text.
        """
        cmd = ["kubectl", "-n", self.namespace] + args
        return subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    def get_pods(self, label_selector: str) -> list[PodInfo]:
        """Get pods matching a label selector.

        Args:
            label_selector: Kubernetes label selector (e.g., 'app=mosquitto').

        Returns:
            List of PodInfo objects for matching pods.
        """
        result = self.run(
            [
                "get", "pods",
                "-l", label_selector,
                "-o", "json",
            ]
        )
        if result.returncode != 0:
            return []

        data = json.loads(result.stdout)
        pods = []
        for item in data.get("items", []):
            metadata = item.get("metadata", {})
            status = item.get("status", {})
            container_statuses = status.get("containerStatuses", [])

            restarts = 0
            ready = False
            if container_statuses:
                restarts = container_statuses[0].get("restartCount", 0)
                ready = container_statuses[0].get("ready", False)

            pods.append(
                PodInfo(
                    name=metadata.get("name", ""),
                    status=status.get("phase", "Unknown"),
                    ready=ready,
                    restarts=restarts,
                )
            )
        return pods

    def delete_pod(self, pod_name: str, grace_period: int = 0) -> bool:
        """Delete a pod with the specified grace period.

        Args:
            pod_name: Name of the pod to delete.
            grace_period: Grace period in seconds (0 for immediate kill).

        Returns:
            True if the delete command succeeded.
        """
        result = self.run(
            [
                "delete", "pod", pod_name,
                f"--grace-period={grace_period}",
            ]
        )
        return result.returncode == 0

    def wait_for_pod_ready(
        self,
        label_selector: str,
        timeout_seconds: int = 60,
    ) -> bool:
        """Wait until at least one pod matching the selector is ready.

        Args:
            label_selector: Kubernetes label selector.
            timeout_seconds: Maximum time to wait.

        Returns:
            True if a ready pod was found within the timeout.
        """
        deadline = time.time() + timeout_seconds
        while time.time() < deadline:
            pods = self.get_pods(label_selector)
            ready_pods = [p for p in pods if p.ready and p.status == "Running"]
            if ready_pods:
                return True
            time.sleep(2)
        return False

    def wait_for_pod_terminated(
        self,
        pod_name: str,
        timeout_seconds: int = 30,
    ) -> bool:
        """Wait until a specific pod no longer exists.

        Args:
            pod_name: Name of the pod to wait for termination.
            timeout_seconds: Maximum time to wait.

        Returns:
            True if the pod was terminated within the timeout.
        """
        deadline = time.time() + timeout_seconds
        while time.time() < deadline:
            result = self.run(["get", "pod", pod_name])
            if result.returncode != 0:
                return True
            time.sleep(1)
        return False

    def get_pod_logs(
        self,
        label_selector: str,
        since_seconds: int = 60,
        tail_lines: int = 100,
    ) -> str:
        """Get logs from the first pod matching the selector.

        Args:
            label_selector: Kubernetes label selector.
            since_seconds: Only return logs from the last N seconds.
            tail_lines: Number of lines from the end of the logs.

        Returns:
            Log output as a string.
        """
        pods = self.get_pods(label_selector)
        if not pods:
            return ""
        result = self.run(
            [
                "logs", pods[0].name,
                f"--since={since_seconds}s",
                f"--tail={tail_lines}",
            ]
        )
        return result.stdout if result.returncode == 0 else ""

    def get_metrics_endpoint(
        self,
        label_selector: str,
        port: int = 9090,
        path: str = "/metrics",
    ) -> str | None:
        """Port-forward to a pod and fetch its metrics endpoint.

        This is a simplified helper that uses kubectl exec with curl
        or wget if available in the pod. For real chaos tests, you'd
        use port-forward or service endpoints.

        Returns:
            Metrics text or None if unavailable.
        """
        pods = self.get_pods(label_selector)
        if not pods or not pods[0].ready:
            return None

        # Use kubectl port-forward in a subprocess isn't ideal for
        # synchronous calls; instead we check via service endpoint
        result = self.run(
            [
                "exec", pods[0].name, "--",
                "wget", "-qO-", f"http://localhost:{port}{path}",
            ]
        )
        if result.returncode == 0:
            return result.stdout
        return None


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def kubectl() -> KubectlHelper:
    """Provide a KubectlHelper instance for chaos tests."""
    return KubectlHelper(namespace=NAMESPACE)
