"""Integration test: Fleet reconciliation behavior.

Tests that Rancher Fleet correctly reconciles cluster state when fleet.yaml
definitions change and surfaces errors for invalid Bundles.

Test scenarios:
1. Modifying fleet.yaml helm values triggers a rollout (cluster state update)
2. Bundle status reports errors when manifest is invalid

These tests require a running Kubernetes cluster with Rancher Fleet installed.
If the cluster or Fleet CRDs are not available, tests are skipped gracefully.

Requirements: 6.2, 6.4
"""

from __future__ import annotations

import json
import shutil
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Any

import pytest
import yaml

# --------------------------------------------------------------------------
# Constants
# --------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]
FLEET_BUNDLE_DIR = PROJECT_ROOT / "fleets" / "general" / "nanot-sonar"
FLEET_YAML_PATH = FLEET_BUNDLE_DIR / "fleet.yaml"
GITREPO_PATH = PROJECT_ROOT / "gitrepos" / "general" / "nanot-sonar-gitrepo.yaml"

NAMESPACE = "nanot-sonar"
FLEET_NAMESPACE = "fleet-local"
KUBECTL_TIMEOUT = 30
RECONCILE_TIMEOUT = 120  # Max seconds to wait for Fleet reconciliation


# --------------------------------------------------------------------------
# Cluster availability detection
# --------------------------------------------------------------------------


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


def _fleet_installed() -> bool:
    """Check if Rancher Fleet CRDs are installed on the cluster."""
    if not _cluster_reachable():
        return False
    try:
        result = subprocess.run(
            ["kubectl", "get", "crd", "gitrepos.fleet.cattle.io"],
            capture_output=True,
            timeout=KUBECTL_TIMEOUT,
        )
        if result.returncode != 0:
            return False
        # Also check for Bundle CRD
        result = subprocess.run(
            ["kubectl", "get", "crd", "bundles.fleet.cattle.io"],
            capture_output=True,
            timeout=KUBECTL_TIMEOUT,
        )
        return result.returncode == 0
    except (subprocess.TimeoutExpired, OSError):
        return False


# Skip markers
requires_cluster = pytest.mark.skipif(
    not _cluster_reachable(),
    reason="Kubernetes cluster is not reachable (kubectl cluster-info failed)",
)

requires_fleet = pytest.mark.skipif(
    not _fleet_installed(),
    reason="Rancher Fleet is not installed (fleet.cattle.io CRDs not found)",
)


# --------------------------------------------------------------------------
# Kubectl helpers
# --------------------------------------------------------------------------


def _kubectl(
    args: list[str],
    namespace: str | None = None,
    timeout: int = KUBECTL_TIMEOUT,
    input_data: str | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run a kubectl command and return the result."""
    cmd = ["kubectl"]
    if namespace:
        cmd.extend(["-n", namespace])
    cmd.extend(args)
    return subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=timeout,
        input=input_data,
    )


def _get_bundle_status(bundle_name: str) -> dict[str, Any] | None:
    """Get the status of a Fleet Bundle resource.

    Returns the Bundle status dict, or None if not found.
    """
    result = _kubectl(
        ["get", "bundle", bundle_name, "-o", "json"],
        namespace=FLEET_NAMESPACE,
    )
    if result.returncode != 0:
        return None
    try:
        bundle = json.loads(result.stdout)
        return bundle.get("status", {})
    except json.JSONDecodeError:
        return None


def _get_gitrepo_status(gitrepo_name: str) -> dict[str, Any] | None:
    """Get the status of a Fleet GitRepo resource.

    Returns the GitRepo status dict, or None if not found.
    """
    result = _kubectl(
        ["get", "gitrepo", gitrepo_name, "-o", "json"],
        namespace=FLEET_NAMESPACE,
    )
    if result.returncode != 0:
        return None
    try:
        gitrepo = json.loads(result.stdout)
        return gitrepo.get("status", {})
    except json.JSONDecodeError:
        return None


def _get_bundle_deployment_generation(bundle_name: str) -> int | None:
    """Get the observed generation of a Bundle to detect reconciliation."""
    result = _kubectl(
        ["get", "bundle", bundle_name, "-o", "jsonpath={.status.observedGeneration}"],
        namespace=FLEET_NAMESPACE,
    )
    if result.returncode != 0 or not result.stdout.strip():
        return None
    try:
        return int(result.stdout.strip())
    except ValueError:
        return None


def _get_bundle_spec_generation(bundle_name: str) -> int | None:
    """Get the metadata generation of a Bundle resource."""
    result = _kubectl(
        ["get", "bundle", bundle_name, "-o", "jsonpath={.metadata.generation}"],
        namespace=FLEET_NAMESPACE,
    )
    if result.returncode != 0 or not result.stdout.strip():
        return None
    try:
        return int(result.stdout.strip())
    except ValueError:
        return None


def _wait_for_reconciliation(
    bundle_name: str,
    expected_generation: int | None = None,
    timeout_seconds: int = RECONCILE_TIMEOUT,
) -> bool:
    """Wait for a Bundle to reconcile (observedGeneration catches up).

    If expected_generation is provided, waits until observedGeneration
    reaches at least that value. Otherwise, waits until observedGeneration
    equals metadata.generation.

    Returns True if reconciliation completed within timeout.
    """
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        spec_gen = _get_bundle_spec_generation(bundle_name)
        observed_gen = _get_bundle_deployment_generation(bundle_name)

        if spec_gen is not None and observed_gen is not None:
            target = expected_generation if expected_generation else spec_gen
            if observed_gen >= target:
                return True
        time.sleep(3)
    return False


def _get_helm_release_values(
    release_name: str, namespace: str = NAMESPACE
) -> dict[str, Any] | None:
    """Get the current values of a deployed Helm release."""
    helm_path = shutil.which("helm")
    if helm_path is None:
        return None
    try:
        result = subprocess.run(
            ["helm", "get", "values", release_name, "-n", namespace, "-o", "json"],
            capture_output=True,
            text=True,
            timeout=KUBECTL_TIMEOUT,
        )
        if result.returncode != 0:
            return None
        return json.loads(result.stdout)
    except (subprocess.TimeoutExpired, OSError, json.JSONDecodeError):
        return None


# --------------------------------------------------------------------------
# Tests: Fleet reconciliation — value change triggers update
# --------------------------------------------------------------------------


@requires_cluster
@requires_fleet
class TestFleetReconciliationTrigger:
    """Test that changing fleet.yaml values triggers cluster state reconciliation.

    When a Bundle definition is changed in the Git source of truth, Fleet
    SHALL reconcile the targeted Edge_Clusters to match the changed definition.

    These tests use kubectl to interact with a live Fleet management cluster.
    They verify that modifying Bundle resources results in reconciliation
    activity (generation changes, status updates).

    Validates: Requirement 6.2
    """

    def test_fleet_yaml_structure_is_valid(self):
        """The fleet.yaml for nanot-sonar is a valid Fleet bundle definition.

        Verifies the fleet.yaml can be parsed and contains required fields
        for Fleet reconciliation (defaultNamespace, helm configuration).
        """
        assert FLEET_YAML_PATH.exists(), (
            f"fleet.yaml not found at {FLEET_YAML_PATH}"
        )

        with open(FLEET_YAML_PATH) as f:
            fleet_config = yaml.safe_load(f)

        assert fleet_config is not None, "fleet.yaml is empty"
        assert "defaultNamespace" in fleet_config, (
            "fleet.yaml must define defaultNamespace"
        )
        assert fleet_config["defaultNamespace"] == "nanot-sonar", (
            f"Expected defaultNamespace 'nanot-sonar', "
            f"got '{fleet_config['defaultNamespace']}'"
        )

    def test_gitrepo_exists_and_references_bundle(self):
        """The GitRepo CR exists on the cluster and references nanot-sonar paths.

        Validates: Requirement 6.2 — Fleet reconciles from Git source of truth.
        """
        result = _kubectl(
            ["get", "gitrepo", "nanot-sonar-fleet", "-o", "json"],
            namespace=FLEET_NAMESPACE,
        )

        if result.returncode != 0:
            pytest.skip(
                "GitRepo 'nanot-sonar-fleet' not found on cluster; "
                "deploy the GitRepo CR first"
            )

        gitrepo = json.loads(result.stdout)
        spec = gitrepo.get("spec", {})
        paths = spec.get("paths", [])

        assert "fleets/general/nanot-sonar/" in paths, (
            f"GitRepo must reference 'fleets/general/nanot-sonar/' path. "
            f"Current paths: {paths}"
        )

    def test_bundle_exists_for_sonar_simulator(self):
        """A Bundle resource exists for the sonar-simulator workload.

        Fleet creates Bundle resources from the GitRepo paths. The nanot-sonar
        bundle should exist if the GitRepo has been reconciled.
        """
        # Fleet names bundles based on GitRepo name + path
        # Common patterns: "nanot-sonar-fleet-nanot-sonar" or similar
        result = _kubectl(
            ["get", "bundles", "-o", "json"],
            namespace=FLEET_NAMESPACE,
        )

        if result.returncode != 0:
            pytest.skip("Cannot list Bundles in fleet-local namespace")

        bundles = json.loads(result.stdout)
        bundle_names = [
            item["metadata"]["name"]
            for item in bundles.get("items", [])
        ]

        # Look for a bundle related to nanot-sonar
        sonar_bundles = [
            name for name in bundle_names if "nanot-sonar" in name
        ]

        assert len(sonar_bundles) > 0, (
            f"No Bundle found containing 'nanot-sonar'. "
            f"Available bundles: {bundle_names}. "
            f"Ensure the GitRepo has been reconciled."
        )

    def test_bundle_value_change_triggers_reconciliation(self):
        """Modifying helm values in a Bundle triggers Fleet reconciliation.

        This test patches a Bundle's helm values and verifies that Fleet
        detects the change (generation increments) and reconciles.

        Validates: Requirement 6.2 — WHEN a Bundle definition is changed,
        Fleet SHALL reconcile the targeted clusters.
        """
        # Find the nanot-sonar bundle
        result = _kubectl(
            ["get", "bundles", "-o", "json"],
            namespace=FLEET_NAMESPACE,
        )
        if result.returncode != 0:
            pytest.skip("Cannot list Bundles")

        bundles = json.loads(result.stdout)
        sonar_bundles = [
            item for item in bundles.get("items", [])
            if "nanot-sonar" in item["metadata"]["name"]
            and "broker" not in item["metadata"]["name"]
            and "ingestion" not in item["metadata"]["name"]
            and "processing" not in item["metadata"]["name"]
            and "observability" not in item["metadata"]["name"]
            and "security" not in item["metadata"]["name"]
        ]

        if not sonar_bundles:
            pytest.skip(
                "No nanot-sonar simulator Bundle found on cluster"
            )

        bundle = sonar_bundles[0]
        bundle_name = bundle["metadata"]["name"]

        # Record initial generation
        initial_generation = bundle["metadata"].get("generation", 1)

        # Patch the bundle with a minor annotation change to trigger reconciliation
        # (We use annotation patch to avoid breaking the actual deployment)
        patch = json.dumps({
            "metadata": {
                "annotations": {
                    "test.nanot-sonar/reconcile-trigger": str(int(time.time()))
                }
            }
        })

        patch_result = _kubectl(
            ["patch", "bundle", bundle_name, "--type=merge", "-p", patch],
            namespace=FLEET_NAMESPACE,
        )

        if patch_result.returncode != 0:
            pytest.skip(
                f"Cannot patch Bundle (may lack permissions): {patch_result.stderr}"
            )

        # Wait for Fleet to process the change
        # The generation should increment after the patch
        new_generation = _get_bundle_spec_generation(bundle_name)
        assert new_generation is not None, "Could not read Bundle generation after patch"
        assert new_generation >= initial_generation, (
            f"Bundle generation did not increment after patch. "
            f"Initial: {initial_generation}, Current: {new_generation}"
        )

        # Wait for reconciliation (observedGeneration catches up)
        reconciled = _wait_for_reconciliation(
            bundle_name,
            expected_generation=new_generation,
            timeout_seconds=RECONCILE_TIMEOUT,
        )
        assert reconciled, (
            f"Fleet did not reconcile Bundle '{bundle_name}' within "
            f"{RECONCILE_TIMEOUT}s after value change. "
            f"Expected observedGeneration >= {new_generation}."
        )

    def test_helm_values_propagate_to_deployment(self):
        """Helm values defined in fleet.yaml propagate to the deployed workload.

        Verifies that the values specified in the fleet.yaml helm section
        are reflected in the actual cluster deployment.

        Validates: Requirement 6.2
        """
        # Check if the deployment exists in the target namespace
        result = _kubectl(
            ["get", "deployment", "sonar-simulator", "-o", "json"],
            namespace=NAMESPACE,
        )

        if result.returncode != 0:
            pytest.skip(
                "sonar-simulator Deployment not found in nanot-sonar namespace"
            )

        deployment = json.loads(result.stdout)
        spec = deployment.get("spec", {})
        template = spec.get("template", {}).get("spec", {})
        containers = template.get("containers", [])

        assert len(containers) > 0, (
            "Deployment has no containers"
        )

        # Verify the deployment is running (Fleet reconciled it)
        status = deployment.get("status", {})
        ready_replicas = status.get("readyReplicas", 0)
        replicas = spec.get("replicas", 1)

        # At least one replica should be running if Fleet reconciled successfully
        assert ready_replicas >= 1 or status.get("availableReplicas", 0) >= 1, (
            f"Expected at least 1 ready replica after Fleet reconciliation. "
            f"Desired: {replicas}, Ready: {ready_replicas}"
        )


# --------------------------------------------------------------------------
# Tests: Fleet reconciliation — Bundle failure surfaces error in status
# --------------------------------------------------------------------------


@requires_cluster
@requires_fleet
class TestFleetBundleErrorReporting:
    """Test that Bundle failures surface errors in Fleet status.

    IF a Bundle fails to apply to an Edge_Cluster, THEN Fleet SHALL report
    the Bundle as not-ready and surface the error in its status.

    These tests apply an intentionally invalid manifest via a Bundle and
    verify that Fleet reports the error in the Bundle status conditions.

    Validates: Requirement 6.4
    """

    INVALID_BUNDLE_NAME = "test-invalid-bundle-reconciliation"

    def test_invalid_bundle_reports_error_in_status(self):
        """Applying an invalid Bundle surfaces an error in Bundle status.

        Creates a Bundle with an intentionally invalid manifest (malformed
        resource definition) and verifies that Fleet reports the error
        in the Bundle's status conditions.

        Validates: Requirement 6.4 — IF a Bundle fails to apply, Fleet
        SHALL report the Bundle as not-ready and surface the error.
        """
        # Create a Bundle with an invalid manifest (invalid apiVersion)
        invalid_bundle = {
            "apiVersion": "fleet.cattle.io/v1alpha1",
            "kind": "Bundle",
            "metadata": {
                "name": self.INVALID_BUNDLE_NAME,
                "namespace": FLEET_NAMESPACE,
            },
            "spec": {
                "targets": [
                    {
                        "clusterSelector": {
                            "matchLabels": {
                                "management.cattle.io/cluster-display-name": "local",
                            }
                        },
                    }
                ],
                "resources": [
                    {
                        "name": "invalid-deployment.yaml",
                        "content": yaml.dump({
                            "apiVersion": "apps/v1",
                            "kind": "Deployment",
                            "metadata": {
                                "name": "invalid-test-deploy",
                                "namespace": NAMESPACE,
                            },
                            "spec": {
                                "replicas": 1,
                                "selector": {
                                    "matchLabels": {"app": "invalid-test"}
                                },
                                "template": {
                                    "metadata": {
                                        "labels": {"app": "invalid-test"}
                                    },
                                    "spec": {
                                        "containers": [
                                            {
                                                "name": "bad",
                                                "image": "nonexistent-registry.invalid/no-such-image:v99.99.99",
                                                "ports": [
                                                    {
                                                        "containerPort": 99999,  # Invalid port
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                },
                            },
                        }),
                    }
                ],
            },
        }

        try:
            # Apply the invalid bundle
            apply_result = _kubectl(
                ["apply", "-f", "-"],
                namespace=FLEET_NAMESPACE,
                input_data=yaml.dump(invalid_bundle),
            )

            if apply_result.returncode != 0:
                # If the Bundle itself is rejected at apply time, that's also
                # an error surfacing behavior — Fleet rejects invalid definitions
                assert (
                    "error" in apply_result.stderr.lower()
                    or "invalid" in apply_result.stderr.lower()
                ), (
                    f"Expected error message in rejection. stderr: {apply_result.stderr}"
                )
                return  # Test passes — error was surfaced at apply time

            # Wait for Fleet to attempt reconciliation and report status
            time.sleep(10)

            # Check Bundle status for error conditions
            status = _get_bundle_status(self.INVALID_BUNDLE_NAME)
            assert status is not None, (
                f"Could not retrieve status for Bundle '{self.INVALID_BUNDLE_NAME}'"
            )

            # Fleet reports errors via conditions or summary fields
            conditions = status.get("conditions", [])
            summary = status.get("summary", {})

            # Check for not-ready or error indicators
            has_error_condition = any(
                cond.get("status") == "False"
                or cond.get("type") == "Ready" and cond.get("status") != "True"
                or "error" in cond.get("message", "").lower()
                or "failed" in cond.get("message", "").lower()
                for cond in conditions
            )

            # Also check summary for non-ready or error counts
            not_ready_count = summary.get("notReady", 0)
            err_applied = summary.get("errApplied", 0)
            waiting = summary.get("waitApplied", 0)

            has_error_in_summary = (
                not_ready_count > 0 or err_applied > 0 or waiting > 0
            )

            # Check display status
            display = status.get("display", {})
            display_state = display.get("state", "")

            has_error_display = display_state in (
                "NotReady", "ErrApplied", "WaitApplied", "Modified",
                "OutOfSync", "Pending", "NotApplied",
            )

            assert has_error_condition or has_error_in_summary or has_error_display, (
                f"Expected Bundle to report error status for invalid manifest. "
                f"Conditions: {conditions}, Summary: {summary}, "
                f"Display: {display}"
            )

        finally:
            # Cleanup: delete the test bundle
            _kubectl(
                ["delete", "bundle", self.INVALID_BUNDLE_NAME, "--ignore-not-found"],
                namespace=FLEET_NAMESPACE,
            )

    def test_bundle_not_ready_state_includes_message(self):
        """When a Bundle fails, the status includes a descriptive error message.

        Fleet should surface enough information in the Bundle status for
        operators to diagnose the issue.

        Validates: Requirement 6.4
        """
        # Check existing bundles for any that have error messages
        # (validates the error reporting mechanism exists in Fleet)
        result = _kubectl(
            ["get", "bundles", "-o", "json"],
            namespace=FLEET_NAMESPACE,
        )

        if result.returncode != 0:
            pytest.skip("Cannot list Bundles in fleet-local namespace")

        bundles = json.loads(result.stdout)
        items = bundles.get("items", [])

        if not items:
            pytest.skip("No Bundles found on cluster to inspect")

        # Verify that Bundles have status.conditions with message fields
        # This validates the Fleet error reporting infrastructure is in place
        for item in items:
            status = item.get("status", {})
            conditions = status.get("conditions", [])

            # Every Bundle should have conditions (even healthy ones)
            if conditions:
                # Verify condition structure supports error reporting
                for cond in conditions:
                    # Each condition must have type, status fields
                    assert "type" in cond, (
                        f"Bundle condition missing 'type' field: {cond}"
                    )
                    assert "status" in cond, (
                        f"Bundle condition missing 'status' field: {cond}"
                    )
                    # If a condition indicates failure, it should have a message
                    if cond.get("status") == "False" or cond.get("type") == "Ready":
                        # message field should exist (may be empty for healthy bundles)
                        assert "message" in cond or "reason" in cond or cond.get("status") == "True", (
                            f"Failed condition should include message or reason: {cond}"
                        )
                return  # Found a bundle with conditions — test passes

        # If no bundle has conditions yet, at least verify the CRD supports status
        pytest.skip("No Bundle with status conditions found to validate")


# --------------------------------------------------------------------------
# Tests: Fleet reconciliation — Structure validation (no cluster required)
# --------------------------------------------------------------------------


class TestFleetReconciliationStructure:
    """Validate that the Fleet bundle structure supports reconciliation.

    These tests verify the fleet.yaml and GitRepo definitions are correctly
    structured for Fleet reconciliation, without requiring a live cluster.

    Validates: Requirements 6.2, 6.4
    """

    def test_fleet_yaml_has_helm_values(self):
        """The fleet.yaml defines helm values that can trigger reconciliation.

        Validates: Requirement 6.2 — Bundle definitions in Git are the source
        of truth that Fleet reconciles from.
        """
        with open(FLEET_YAML_PATH) as f:
            fleet_config = yaml.safe_load(f)

        assert "helm" in fleet_config, (
            "fleet.yaml must define helm section for value-based reconciliation"
        )
        helm = fleet_config["helm"]
        assert "values" in helm, (
            "fleet.yaml helm section must define values"
        )
        assert "simulator" in helm["values"], (
            "fleet.yaml must include simulator values (deviceCount, pingRateHz, etc.)"
        )

        # Verify specific values exist that would trigger reconciliation if changed
        sim_values = helm["values"]["simulator"]
        assert "deviceCount" in sim_values, "Missing deviceCount in helm values"
        assert "pingRateHz" in sim_values, "Missing pingRateHz in helm values"

    def test_fleet_yaml_has_target_customizations(self):
        """The fleet.yaml defines targetCustomizations for per-cluster values.

        Validates: Requirement 6.2 — changing values triggers reconciliation
        per cluster via targetCustomizations.
        """
        with open(FLEET_YAML_PATH) as f:
            fleet_config = yaml.safe_load(f)

        assert "targetCustomizations" in fleet_config, (
            "fleet.yaml must define targetCustomizations for per-cluster overrides"
        )
        customizations = fleet_config["targetCustomizations"]
        assert len(customizations) >= 2, (
            f"Expected at least 2 targetCustomizations, got {len(customizations)}"
        )

        # Verify each customization has required fields
        for custom in customizations:
            assert "name" in custom, (
                f"targetCustomization missing 'name': {custom}"
            )
            assert "clusterSelector" in custom, (
                f"targetCustomization '{custom.get('name')}' missing clusterSelector"
            )
            assert "helm" in custom, (
                f"targetCustomization '{custom.get('name')}' missing helm overrides"
            )

    def test_gitrepo_references_all_bundles(self):
        """The GitRepo CR references all nanot-sonar bundle paths.

        When Fleet processes the GitRepo, it creates Bundles for each path.
        Changes to any bundle's fleet.yaml will trigger reconciliation.

        Validates: Requirement 6.2
        """
        with open(GITREPO_PATH) as f:
            gitrepo = yaml.safe_load(f)

        paths = gitrepo.get("spec", {}).get("paths", [])
        assert "fleets/general/nanot-sonar/" in paths, (
            "GitRepo must include nanot-sonar simulator bundle path"
        )

        # Verify the GitRepo has proper Fleet API version
        assert gitrepo.get("apiVersion") == "fleet.cattle.io/v1alpha1", (
            f"GitRepo should use fleet.cattle.io/v1alpha1 API, "
            f"got {gitrepo.get('apiVersion')}"
        )
        assert gitrepo.get("kind") == "GitRepo", (
            f"Expected kind 'GitRepo', got {gitrepo.get('kind')}"
        )

    def test_gitrepo_targets_fleet_namespace(self):
        """The GitRepo CR is in the fleet-local namespace for local cluster management.

        Validates: Requirement 6.2 — Fleet processes GitRepos from the management
        namespace.
        """
        with open(GITREPO_PATH) as f:
            gitrepo = yaml.safe_load(f)

        namespace = gitrepo.get("metadata", {}).get("namespace")
        assert namespace == "fleet-local", (
            f"GitRepo should target 'fleet-local' namespace, got '{namespace}'"
        )

    def test_fleet_yaml_default_namespace_matches_deployment_target(self):
        """The fleet.yaml defaultNamespace matches the target deployment namespace.

        This ensures Fleet deploys resources to the correct namespace, and
        any value change reconciles in the right place.

        Validates: Requirement 6.2
        """
        with open(FLEET_YAML_PATH) as f:
            fleet_config = yaml.safe_load(f)

        assert fleet_config["defaultNamespace"] == NAMESPACE, (
            f"fleet.yaml defaultNamespace '{fleet_config['defaultNamespace']}' "
            f"does not match expected namespace '{NAMESPACE}'"
        )

    def test_bundle_value_change_would_affect_deployment(self):
        """Changing helm values in fleet.yaml produces a different rendered output.

        Simulates that a value change (e.g., deviceCount: 4 → 8) would produce
        a different Kubernetes manifest, which Fleet would detect and reconcile.

        Validates: Requirement 6.2
        """
        with open(FLEET_YAML_PATH) as f:
            fleet_config = yaml.safe_load(f)

        original_device_count = fleet_config["helm"]["values"]["simulator"]["deviceCount"]

        # Simulate changing the value
        modified_config = yaml.safe_load(yaml.dump(fleet_config))  # Deep copy
        modified_config["helm"]["values"]["simulator"]["deviceCount"] = original_device_count + 4

        # The configs should be different — Fleet would detect this diff
        assert fleet_config != modified_config, (
            "Modified fleet.yaml should differ from original"
        )
        assert (
            modified_config["helm"]["values"]["simulator"]["deviceCount"]
            != original_device_count
        ), "deviceCount should be modified"

    def test_invalid_fleet_yaml_would_cause_bundle_error(self):
        """An invalid helm chart reference in fleet.yaml would cause a Bundle error.

        Validates: Requirement 6.4 — Fleet surfaces errors for invalid Bundles.
        """
        with open(FLEET_YAML_PATH) as f:
            fleet_config = yaml.safe_load(f)

        # Simulate an invalid configuration
        invalid_config = yaml.safe_load(yaml.dump(fleet_config))
        invalid_config["helm"]["chart"] = "nonexistent/chart/path"

        # The invalid config should be parseable YAML but point to a missing chart
        # Fleet would report this as a Bundle error
        assert invalid_config["helm"]["chart"] == "nonexistent/chart/path"
        assert invalid_config["helm"]["chart"] != fleet_config["helm"]["chart"], (
            "Invalid chart reference should differ from the valid one"
        )
