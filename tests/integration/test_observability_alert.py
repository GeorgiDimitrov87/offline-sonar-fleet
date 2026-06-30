"""Integration test: observability alert firing.

Tests that the Prometheus alert rule for frame rate degradation is correctly
configured and fires when a device stops producing telemetry.

The test has two layers:
1. Alert rule YAML validation — verifies the alert rule exists with the correct
   expression, threshold, and duration in the Prometheus ConfigMap.
2. Cluster-level alert firing — if a Kubernetes cluster with Prometheus and
   Alertmanager is available, suppresses telemetry and verifies the alert fires.

The alert rule (FrameRateBelowThreshold) fires when `processing_frame_rate < 1.0`
for 2 minutes, as defined in Requirement 9.3:
  "WHEN the per-device frame rate falls to or below a configured threshold for
   longer than a configured duration, THE Observability_Stack SHALL raise an
   alert identifying the affected Edge_Device."

Requirements: 9.3

Skip conditions:
- Cluster-level tests are skipped if kubectl is not available or the cluster
  does not have Prometheus/Alertmanager deployed in the nanot-sonar namespace.
"""

from __future__ import annotations

import shutil
import subprocess
import time
from pathlib import Path
from typing import Any

import pytest
import yaml

# --------------------------------------------------------------------------
# Constants
# --------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]
OBSERVABILITY_BUNDLE_PATH = (
    PROJECT_ROOT / "fleets" / "general" / "nanot-sonar-observability"
)
PROMETHEUS_CONFIGMAP_PATH = OBSERVABILITY_BUNDLE_PATH / "prometheus-configmap.yaml"
ALERTMANAGER_DEPLOYMENT_PATH = (
    OBSERVABILITY_BUNDLE_PATH / "alertmanager-deployment.yaml"
)

# Expected alert rule values from the design
EXPECTED_ALERT_NAME = "FrameRateBelowThreshold"
EXPECTED_ALERT_EXPR = "processing_frame_rate < 1.0"
EXPECTED_ALERT_FOR = "2m"
EXPECTED_SEVERITY = "warning"


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------


def _load_yaml(path: Path) -> dict[str, Any]:
    """Load a YAML file and return its content as a dict."""
    with open(path) as f:
        return yaml.safe_load(f)


def _load_all_yaml(path: Path) -> list[dict[str, Any]]:
    """Load a multi-document YAML file and return all documents."""
    with open(path) as f:
        return list(yaml.safe_load_all(f))


def _extract_prometheus_config(configmap: dict[str, Any]) -> dict[str, Any]:
    """Extract and parse the prometheus.yml from the ConfigMap data."""
    data = configmap.get("data", {})
    prometheus_yml = data.get("prometheus.yml", "")
    return yaml.safe_load(prometheus_yml)


def _extract_alert_rules(configmap: dict[str, Any]) -> dict[str, Any]:
    """Extract and parse the alert-rules.yaml from the ConfigMap data."""
    data = configmap.get("data", {})
    alert_rules_yml = data.get("alert-rules.yaml", "")
    return yaml.safe_load(alert_rules_yml)


def _find_alert_rule(
    alert_rules: dict[str, Any], alert_name: str
) -> dict[str, Any] | None:
    """Find a specific alert rule by name in the alert rules config."""
    groups = alert_rules.get("groups", [])
    for group in groups:
        for rule in group.get("rules", []):
            if rule.get("alert") == alert_name:
                return rule
    return None


def _cluster_available() -> bool:
    """Check if a Kubernetes cluster is accessible."""
    kubectl_path = shutil.which("kubectl")
    if kubectl_path is None:
        return False
    try:
        result = subprocess.run(
            ["kubectl", "cluster-info"],
            capture_output=True,
            timeout=10,
        )
        return result.returncode == 0
    except (subprocess.TimeoutExpired, OSError):
        return False


def _prometheus_available_in_cluster() -> bool:
    """Check if Prometheus is deployed in the nanot-sonar namespace."""
    if not _cluster_available():
        return False
    try:
        result = subprocess.run(
            [
                "kubectl", "get", "svc", "prometheus",
                "-n", "nanot-sonar",
                "-o", "jsonpath={.spec.clusterIP}",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        return result.returncode == 0 and len(result.stdout.strip()) > 0
    except (subprocess.TimeoutExpired, OSError):
        return False


def _alertmanager_available_in_cluster() -> bool:
    """Check if Alertmanager is deployed in the nanot-sonar namespace."""
    if not _cluster_available():
        return False
    try:
        result = subprocess.run(
            [
                "kubectl", "get", "svc", "alertmanager",
                "-n", "nanot-sonar",
                "-o", "jsonpath={.spec.clusterIP}",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        return result.returncode == 0 and len(result.stdout.strip()) > 0
    except (subprocess.TimeoutExpired, OSError):
        return False


# --------------------------------------------------------------------------
# Tests: Alert Rule YAML Configuration Validation
# --------------------------------------------------------------------------


class TestAlertRuleConfiguration:
    """Test that the Prometheus alert rule YAML is correctly configured.

    Validates the FrameRateBelowThreshold alert rule exists with:
    - Correct PromQL expression: processing_frame_rate < 1.0
    - Correct duration: 2m
    - Correct severity label: warning
    - Annotations identifying the affected device

    Validates: Requirement 9.3
    """

    def test_prometheus_configmap_exists(self):
        """The Prometheus ConfigMap YAML file exists in the observability bundle."""
        assert PROMETHEUS_CONFIGMAP_PATH.exists(), (
            f"Prometheus ConfigMap not found at {PROMETHEUS_CONFIGMAP_PATH}"
        )

    def test_configmap_contains_alert_rules(self):
        """The Prometheus ConfigMap contains an alert-rules.yaml data key."""
        configmap = _load_yaml(PROMETHEUS_CONFIGMAP_PATH)
        data = configmap.get("data", {})
        assert "alert-rules.yaml" in data, (
            "Prometheus ConfigMap must contain 'alert-rules.yaml' in its data section"
        )

    def test_alert_rules_has_sonar_alerts_group(self):
        """The alert rules define a 'sonar-alerts' group."""
        configmap = _load_yaml(PROMETHEUS_CONFIGMAP_PATH)
        alert_rules = _extract_alert_rules(configmap)
        groups = alert_rules.get("groups", [])
        group_names = [g.get("name") for g in groups]
        assert "sonar-alerts" in group_names, (
            f"Expected 'sonar-alerts' group in alert rules, found: {group_names}"
        )

    def test_frame_rate_alert_rule_exists(self):
        """The FrameRateBelowThreshold alert rule exists.

        Validates: Requirement 9.3 — THE Observability_Stack SHALL raise an
        alert when per-device frame rate drops below threshold.
        """
        configmap = _load_yaml(PROMETHEUS_CONFIGMAP_PATH)
        alert_rules = _extract_alert_rules(configmap)
        rule = _find_alert_rule(alert_rules, EXPECTED_ALERT_NAME)
        assert rule is not None, (
            f"Alert rule '{EXPECTED_ALERT_NAME}' not found in alert-rules.yaml"
        )

    def test_alert_rule_expression_correct(self):
        """The alert expression checks processing_frame_rate < 1.0.

        Validates: Requirement 9.3 — frame rate falls to or below a configured
        threshold.
        """
        configmap = _load_yaml(PROMETHEUS_CONFIGMAP_PATH)
        alert_rules = _extract_alert_rules(configmap)
        rule = _find_alert_rule(alert_rules, EXPECTED_ALERT_NAME)
        assert rule is not None

        expr = rule.get("expr", "").strip()
        assert expr == EXPECTED_ALERT_EXPR, (
            f"Expected alert expression '{EXPECTED_ALERT_EXPR}', got '{expr}'"
        )

    def test_alert_rule_duration_correct(self):
        """The alert fires after 2 minutes of sustained low frame rate.

        Validates: Requirement 9.3 — for longer than a configured duration.
        """
        configmap = _load_yaml(PROMETHEUS_CONFIGMAP_PATH)
        alert_rules = _extract_alert_rules(configmap)
        rule = _find_alert_rule(alert_rules, EXPECTED_ALERT_NAME)
        assert rule is not None

        for_duration = rule.get("for", "")
        assert for_duration == EXPECTED_ALERT_FOR, (
            f"Expected alert 'for' duration '{EXPECTED_ALERT_FOR}', "
            f"got '{for_duration}'"
        )

    def test_alert_rule_severity_label(self):
        """The alert has severity: warning label."""
        configmap = _load_yaml(PROMETHEUS_CONFIGMAP_PATH)
        alert_rules = _extract_alert_rules(configmap)
        rule = _find_alert_rule(alert_rules, EXPECTED_ALERT_NAME)
        assert rule is not None

        labels = rule.get("labels", {})
        assert labels.get("severity") == EXPECTED_SEVERITY, (
            f"Expected severity label '{EXPECTED_SEVERITY}', "
            f"got '{labels.get('severity')}'"
        )

    def test_alert_rule_identifies_affected_device(self):
        """The alert annotations reference device_id to identify the affected device.

        Validates: Requirement 9.3 — the alert SHALL identify the affected
        Edge_Device.
        """
        configmap = _load_yaml(PROMETHEUS_CONFIGMAP_PATH)
        alert_rules = _extract_alert_rules(configmap)
        rule = _find_alert_rule(alert_rules, EXPECTED_ALERT_NAME)
        assert rule is not None

        annotations = rule.get("annotations", {})
        # At least one annotation should reference device_id via template label
        annotation_text = " ".join(annotations.values())
        assert "device_id" in annotation_text, (
            f"Alert annotations must reference device_id to identify the "
            f"affected device. Annotations: {annotations}"
        )

    def test_prometheus_config_references_alertmanager(self):
        """The Prometheus configuration points to Alertmanager for alert delivery."""
        configmap = _load_yaml(PROMETHEUS_CONFIGMAP_PATH)
        prom_config = _extract_prometheus_config(configmap)
        alerting = prom_config.get("alerting", {})
        alertmanagers = alerting.get("alertmanagers", [])
        assert len(alertmanagers) > 0, (
            "Prometheus must be configured with at least one alertmanager"
        )

        # Verify alertmanager target includes the correct service name
        targets = []
        for am in alertmanagers:
            for static in am.get("static_configs", []):
                targets.extend(static.get("targets", []))

        alertmanager_targets = " ".join(targets)
        assert "alertmanager" in alertmanager_targets, (
            f"Prometheus alertmanager target must reference the alertmanager "
            f"service. Found targets: {targets}"
        )

    def test_prometheus_config_loads_rule_files(self):
        """The Prometheus configuration includes rule_files that load alert rules."""
        configmap = _load_yaml(PROMETHEUS_CONFIGMAP_PATH)
        prom_config = _extract_prometheus_config(configmap)
        rule_files = prom_config.get("rule_files", [])
        assert len(rule_files) > 0, (
            "Prometheus must be configured with rule_files to load alert rules"
        )

        # Verify the rule_files path matches where rules are mounted
        rule_paths = " ".join(rule_files)
        assert "rules" in rule_paths, (
            f"rule_files should reference the rules mount path. "
            f"Found: {rule_files}"
        )

    def test_alertmanager_deployment_exists(self):
        """The Alertmanager deployment YAML exists in the observability bundle."""
        assert ALERTMANAGER_DEPLOYMENT_PATH.exists(), (
            f"Alertmanager deployment not found at {ALERTMANAGER_DEPLOYMENT_PATH}"
        )

    def test_alertmanager_routes_by_device_id(self):
        """Alertmanager groups alerts by device_id for per-device alert routing."""
        docs = _load_all_yaml(ALERTMANAGER_DEPLOYMENT_PATH)

        # Find the ConfigMap document containing alertmanager.yml
        alertmanager_config = None
        for doc in docs:
            if doc and doc.get("kind") == "ConfigMap" and "alertmanager.yml" in doc.get("data", {}):
                alertmanager_yml = doc["data"]["alertmanager.yml"]
                alertmanager_config = yaml.safe_load(alertmanager_yml)
                break

        assert alertmanager_config is not None, (
            "Could not find alertmanager.yml in Alertmanager ConfigMap"
        )

        route = alertmanager_config.get("route", {})
        group_by = route.get("group_by", [])
        assert "device_id" in group_by, (
            f"Alertmanager route must group alerts by device_id. "
            f"Found group_by: {group_by}"
        )


# --------------------------------------------------------------------------
# Tests: Cluster-Level Alert Firing (requires running cluster)
# --------------------------------------------------------------------------


@pytest.mark.skipif(
    not _prometheus_available_in_cluster(),
    reason="Prometheus is not available in the nanot-sonar namespace",
)
class TestAlertFiringCluster:
    """Test that the FrameRateBelowThreshold alert fires when device telemetry
    is suppressed beyond the configured timeout.

    These tests require:
    - A running Kubernetes cluster accessible via kubectl
    - Prometheus deployed in the nanot-sonar namespace
    - Alertmanager deployed in the nanot-sonar namespace
    - The sonar simulator running and producing metrics

    The test suppresses telemetry by scaling the simulator to 0, waits for
    the alert to fire (2m + buffer), then verifies the alert is active in
    Alertmanager.

    Validates: Requirement 9.3
    """

    @pytest.fixture(autouse=True)
    def _setup_port_forward(self):
        """Set up port-forward to Prometheus and Alertmanager for API access."""
        # These tests use kubectl exec to query Prometheus/Alertmanager
        # directly rather than port-forwarding, to avoid background processes.
        yield

    def test_alert_fires_when_frame_rate_drops(self):
        """Suppressing device telemetry causes the FrameRateBelowThreshold
        alert to fire in Alertmanager.

        Validates: Requirement 9.3 — WHEN the per-device frame rate falls
        to or below a configured threshold for longer than a configured
        duration, THE Observability_Stack SHALL raise an alert.

        This test:
        1. Verifies the simulator is running and producing metrics
        2. Scales the simulator to 0 replicas (suppresses telemetry)
        3. Waits for 2m + buffer for the alert to fire
        4. Queries Alertmanager for the firing alert
        5. Restores the simulator
        """
        import json

        # Step 1: Verify simulator is running
        result = subprocess.run(
            [
                "kubectl", "get", "deployment", "sonar-simulator",
                "-n", "nanot-sonar",
                "-o", "jsonpath={.status.readyReplicas}",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode != 0 or not result.stdout.strip():
            pytest.skip("Sonar simulator deployment not found or not ready")

        original_replicas = result.stdout.strip()

        try:
            # Step 2: Scale simulator to 0 (suppress telemetry)
            result = subprocess.run(
                [
                    "kubectl", "scale", "deployment", "sonar-simulator",
                    "--replicas=0", "-n", "nanot-sonar",
                ],
                capture_output=True,
                text=True,
                timeout=30,
            )
            assert result.returncode == 0, (
                f"Failed to scale simulator to 0: {result.stderr}"
            )

            # Step 3: Wait for alert to fire (2m duration + 30s buffer for
            # evaluation interval and propagation)
            wait_seconds = 150  # 2m30s
            time.sleep(wait_seconds)

            # Step 4: Query Alertmanager for firing alerts
            result = subprocess.run(
                [
                    "kubectl", "exec",
                    "-n", "nanot-sonar",
                    "deployment/alertmanager",
                    "--",
                    "wget", "-qO-",
                    "http://localhost:9093/api/v2/alerts?active=true",
                ],
                capture_output=True,
                text=True,
                timeout=30,
            )

            if result.returncode != 0:
                # Try alternative: use curl if wget not available
                result = subprocess.run(
                    [
                        "kubectl", "exec",
                        "-n", "nanot-sonar",
                        "deployment/alertmanager",
                        "--",
                        "curl", "-s",
                        "http://localhost:9093/api/v2/alerts?active=true",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=30,
                )

            assert result.returncode == 0, (
                f"Failed to query Alertmanager: {result.stderr}"
            )

            alerts = json.loads(result.stdout)
            alert_names = [
                a.get("labels", {}).get("alertname", "")
                for a in alerts
            ]
            assert EXPECTED_ALERT_NAME in alert_names, (
                f"Expected '{EXPECTED_ALERT_NAME}' alert to be firing. "
                f"Active alerts: {alert_names}"
            )

            # Verify the alert identifies a device
            frame_rate_alerts = [
                a for a in alerts
                if a.get("labels", {}).get("alertname") == EXPECTED_ALERT_NAME
            ]
            for alert in frame_rate_alerts:
                labels = alert.get("labels", {})
                assert "device_id" in labels, (
                    f"Alert must identify the affected device via device_id label. "
                    f"Alert labels: {labels}"
                )

        finally:
            # Step 5: Restore simulator replicas
            subprocess.run(
                [
                    "kubectl", "scale", "deployment", "sonar-simulator",
                    f"--replicas={original_replicas or '1'}",
                    "-n", "nanot-sonar",
                ],
                capture_output=True,
                timeout=30,
            )

    def test_prometheus_rule_is_loaded(self):
        """Prometheus has the FrameRateBelowThreshold rule loaded and active.

        Validates that the alert rule was picked up by Prometheus from the
        mounted ConfigMap.
        """
        import json

        # Query Prometheus rules API
        result = subprocess.run(
            [
                "kubectl", "exec",
                "-n", "nanot-sonar",
                "deployment/prometheus",
                "--",
                "wget", "-qO-",
                "http://localhost:9090/api/v1/rules",
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )

        if result.returncode != 0:
            result = subprocess.run(
                [
                    "kubectl", "exec",
                    "-n", "nanot-sonar",
                    "deployment/prometheus",
                    "--",
                    "curl", "-s",
                    "http://localhost:9090/api/v1/rules",
                ],
                capture_output=True,
                text=True,
                timeout=30,
            )

        assert result.returncode == 0, (
            f"Failed to query Prometheus rules API: {result.stderr}"
        )

        response = json.loads(result.stdout)
        assert response.get("status") == "success", (
            f"Prometheus rules API returned non-success: {response}"
        )

        # Find the alert rule in loaded rules
        rule_groups = response.get("data", {}).get("groups", [])
        found = False
        for group in rule_groups:
            for rule in group.get("rules", []):
                if rule.get("name") == EXPECTED_ALERT_NAME:
                    found = True
                    assert rule.get("type") == "alerting", (
                        f"Expected alerting rule, got: {rule.get('type')}"
                    )
                    assert rule.get("query") == EXPECTED_ALERT_EXPR, (
                        f"Expected query '{EXPECTED_ALERT_EXPR}', "
                        f"got '{rule.get('query')}'"
                    )
                    break
            if found:
                break

        assert found, (
            f"Alert rule '{EXPECTED_ALERT_NAME}' not found in Prometheus. "
            f"Loaded rule groups: {[g.get('name') for g in rule_groups]}"
        )
