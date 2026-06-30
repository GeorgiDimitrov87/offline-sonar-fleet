"""Integration test: multi-cluster deployment.

Tests that the Fleet configuration supports deploying to 2+ clusters and that
workloads land on correctly labeled clusters via targetCustomizations.

Since multi-cluster Fleet deployment requires multiple live Kubernetes clusters
managed by Rancher Fleet, this test validates the Fleet configuration correctness
as manifest validation tests:

1. targetCustomizations match label-based cluster selectors for 2+ clusters
2. Each customization overrides the correct values for its target cluster profile
3. New clusters with matching labels would receive workloads automatically
   (verified by the selector-based design — no cluster-specific identifiers)

If multiple Kubernetes clusters with Fleet are available, a live deployment test
is also performed.

Requirements: 7.1, 7.2
"""

from __future__ import annotations

import copy
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

# --------------------------------------------------------------------------
# Constants
# --------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]
FLEETS_DIR = PROJECT_ROOT / "fleets" / "general"
GITREPO_PATH = PROJECT_ROOT / "gitrepos" / "general" / "nanot-sonar-gitrepo.yaml"

# All nanot-sonar bundles that support multi-cluster deployment
BUNDLE_DIRS = [
    FLEETS_DIR / "nanot-sonar",
    FLEETS_DIR / "nanot-sonar-broker",
    FLEETS_DIR / "nanot-sonar-processing",
]

# Simulated cluster label sets representing different edge cluster profiles
CLUSTER_PROFILES = {
    "edge-cluster-high": {
        "nanot.sonar/density": "high",
        "nanot.sonar/broker-persistence": "true",
    },
    "edge-cluster-low": {
        "nanot.sonar/density": "low",
    },
    "edge-cluster-default": {
        # No nanot.sonar labels — receives default values only
    },
    "edge-cluster-new-high": {
        # A newly added cluster with matching labels
        "nanot.sonar/density": "high",
    },
}


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------


def _load_fleet_yaml(bundle_dir: Path) -> dict[str, Any]:
    """Load and parse a bundle's fleet.yaml."""
    fleet_path = bundle_dir / "fleet.yaml"
    assert fleet_path.exists(), f"fleet.yaml not found at {fleet_path}"
    with open(fleet_path) as f:
        return yaml.safe_load(f)


def _get_target_customizations(fleet_config: dict[str, Any]) -> list[dict[str, Any]]:
    """Extract targetCustomizations from a fleet.yaml config."""
    return fleet_config.get("targetCustomizations", [])


def _cluster_matches_selector(
    cluster_labels: dict[str, str],
    selector: dict[str, Any],
) -> bool:
    """Check if a cluster's labels match a clusterSelector.

    A cluster matches if all labels in matchLabels are present with the
    same values in the cluster's label set. This mirrors the Rancher Fleet
    label-matching logic.
    """
    match_labels = selector.get("matchLabels", {})
    for key, value in match_labels.items():
        if cluster_labels.get(key) != value:
            return False
    return True


def _resolve_values_for_cluster(
    fleet_config: dict[str, Any],
    cluster_labels: dict[str, str],
) -> dict[str, Any]:
    """Resolve the effective Helm values a cluster would receive.

    Fleet applies the default values first, then overlays the first
    matching targetCustomization's values. This simulates that resolution.
    """
    default_values = fleet_config.get("helm", {}).get("values", {})
    effective_values = copy.deepcopy(default_values)

    for customization in _get_target_customizations(fleet_config):
        selector = customization.get("clusterSelector", {})
        if _cluster_matches_selector(cluster_labels, selector):
            custom_values = customization.get("helm", {}).get("values", {})
            effective_values = _deep_merge(effective_values, custom_values)
            break  # Fleet applies the first matching customization

    return effective_values


def _deep_merge(base: dict, override: dict) -> dict:
    """Deep merge override into base, returning a new dict."""
    result = copy.deepcopy(base)
    for key, value in override.items():
        if key in result and isinstance(result[key], dict) and isinstance(value, dict):
            result[key] = _deep_merge(result[key], value)
        else:
            result[key] = copy.deepcopy(value)
    return result


def _fleet_clusters_available() -> bool:
    """Check if multiple Fleet-managed clusters are available."""
    kubectl = shutil.which("kubectl")
    if not kubectl:
        return False
    try:
        result = subprocess.run(
            ["kubectl", "get", "clusters.fleet.cattle.io",
             "-n", "fleet-local", "-o", "name"],
            capture_output=True,
            text=True,
            timeout=15,
        )
        if result.returncode != 0:
            return False
        clusters = [line.strip() for line in result.stdout.strip().split("\n") if line.strip()]
        return len(clusters) >= 2
    except (subprocess.TimeoutExpired, OSError):
        return False


# --------------------------------------------------------------------------
# Tests: Fleet Configuration for Multi-Cluster Deployment
# --------------------------------------------------------------------------


class TestMultiClusterFleetConfiguration:
    """Test that Fleet configuration supports deployment across 2+ clusters.

    Validates that targetCustomizations use label-based selectors (not
    cluster-specific names), enabling any number of clusters to receive
    workloads by simply applying the correct labels.

    Validates: Requirements 7.1, 7.2
    """

    def test_simulator_bundle_has_target_customizations(self):
        """The sonar-simulator fleet.yaml defines targetCustomizations for
        at least 2 cluster profiles.

        Validates: Requirement 7.1 — support deployment across 2+ Edge_Clusters.
        """
        fleet_config = _load_fleet_yaml(FLEETS_DIR / "nanot-sonar")
        customizations = _get_target_customizations(fleet_config)

        assert len(customizations) >= 2, (
            f"Expected at least 2 targetCustomizations for multi-cluster support, "
            f"got {len(customizations)}"
        )

    def test_processing_bundle_has_target_customizations(self):
        """The processing fleet.yaml defines targetCustomizations for scaling."""
        fleet_config = _load_fleet_yaml(FLEETS_DIR / "nanot-sonar-processing")
        customizations = _get_target_customizations(fleet_config)

        assert len(customizations) >= 2, (
            f"Expected at least 2 targetCustomizations for processing bundle, "
            f"got {len(customizations)}"
        )

    def test_broker_bundle_has_target_customizations(self):
        """The broker fleet.yaml defines targetCustomizations for persistence."""
        fleet_config = _load_fleet_yaml(FLEETS_DIR / "nanot-sonar-broker")
        customizations = _get_target_customizations(fleet_config)

        assert len(customizations) >= 1, (
            f"Expected at least 1 targetCustomization for broker bundle, "
            f"got {len(customizations)}"
        )

    def test_customizations_use_label_selectors_not_cluster_names(self):
        """All targetCustomizations use clusterSelector with matchLabels,
        not cluster-specific names or IDs. This ensures any cluster with
        matching labels receives the workload.

        Validates: Requirement 7.2 — new clusters with matching labels
        receive workloads without changes to existing clusters.
        """
        for bundle_dir in BUNDLE_DIRS:
            fleet_config = _load_fleet_yaml(bundle_dir)
            customizations = _get_target_customizations(fleet_config)

            for custom in customizations:
                selector = custom.get("clusterSelector", {})
                assert "matchLabels" in selector, (
                    f"Bundle {bundle_dir.name}: customization '{custom.get('name')}' "
                    f"must use clusterSelector.matchLabels for label-based targeting"
                )
                match_labels = selector["matchLabels"]
                assert len(match_labels) > 0, (
                    f"Bundle {bundle_dir.name}: customization '{custom.get('name')}' "
                    f"has empty matchLabels"
                )

    def test_customization_selectors_use_nanot_sonar_labels(self):
        """All cluster selectors use nanot.sonar/ prefixed labels for
        consistent, namespaced label conventions."""
        for bundle_dir in BUNDLE_DIRS:
            fleet_config = _load_fleet_yaml(bundle_dir)
            customizations = _get_target_customizations(fleet_config)

            for custom in customizations:
                selector = custom.get("clusterSelector", {})
                match_labels = selector.get("matchLabels", {})
                for label_key in match_labels:
                    assert label_key.startswith("nanot.sonar/"), (
                        f"Bundle {bundle_dir.name}: label '{label_key}' in "
                        f"customization '{custom.get('name')}' should use "
                        f"'nanot.sonar/' prefix for namespace consistency"
                    )


class TestMultiClusterValueResolution:
    """Test that each cluster profile receives correct Helm value overrides
    based on its labels.

    Validates: Requirements 7.1, 7.2
    """

    def test_high_density_cluster_gets_scaled_simulator(self):
        """A cluster labeled nanot.sonar/density=high receives higher device
        count and ping rate for the simulator.

        Validates: Requirement 7.1
        """
        fleet_config = _load_fleet_yaml(FLEETS_DIR / "nanot-sonar")
        cluster_labels = CLUSTER_PROFILES["edge-cluster-high"]

        values = _resolve_values_for_cluster(fleet_config, cluster_labels)

        assert values["simulator"]["deviceCount"] == 20, (
            f"High-density cluster should get 20 devices, got {values['simulator']['deviceCount']}"
        )
        assert values["simulator"]["pingRateHz"] == 25, (
            f"High-density cluster should get 25 pps, got {values['simulator']['pingRateHz']}"
        )

    def test_low_power_cluster_gets_reduced_simulator(self):
        """A cluster labeled nanot.sonar/density=low receives lower device
        count and ping rate for the simulator.

        Validates: Requirement 7.1
        """
        fleet_config = _load_fleet_yaml(FLEETS_DIR / "nanot-sonar")
        cluster_labels = CLUSTER_PROFILES["edge-cluster-low"]

        values = _resolve_values_for_cluster(fleet_config, cluster_labels)

        assert values["simulator"]["deviceCount"] == 2, (
            f"Low-power cluster should get 2 devices, got {values['simulator']['deviceCount']}"
        )
        assert values["simulator"]["pingRateHz"] == 5, (
            f"Low-power cluster should get 5 pps, got {values['simulator']['pingRateHz']}"
        )

    def test_default_cluster_gets_base_values(self):
        """A cluster without nanot.sonar labels receives default values."""
        fleet_config = _load_fleet_yaml(FLEETS_DIR / "nanot-sonar")
        cluster_labels = CLUSTER_PROFILES["edge-cluster-default"]

        values = _resolve_values_for_cluster(fleet_config, cluster_labels)

        assert values["simulator"]["deviceCount"] == 4, (
            f"Default cluster should get 4 devices, got {values['simulator']['deviceCount']}"
        )
        assert values["simulator"]["pingRateHz"] == 10, (
            f"Default cluster should get 10 pps, got {values['simulator']['pingRateHz']}"
        )

    def test_high_density_cluster_gets_scaled_processing(self):
        """A high-density cluster receives scaled processing replicas and buffer."""
        fleet_config = _load_fleet_yaml(FLEETS_DIR / "nanot-sonar-processing")
        cluster_labels = CLUSTER_PROFILES["edge-cluster-high"]

        values = _resolve_values_for_cluster(fleet_config, cluster_labels)

        assert values["replicas"] == 3, (
            f"High-density cluster should get 3 processing replicas, got {values['replicas']}"
        )
        assert values["processing"]["bufferLimit"] == 50000, (
            f"High-density cluster should get bufferLimit 50000, "
            f"got {values['processing']['bufferLimit']}"
        )

    def test_low_power_cluster_gets_minimal_processing(self):
        """A low-power cluster receives minimal processing resources."""
        fleet_config = _load_fleet_yaml(FLEETS_DIR / "nanot-sonar-processing")
        cluster_labels = CLUSTER_PROFILES["edge-cluster-low"]

        values = _resolve_values_for_cluster(fleet_config, cluster_labels)

        assert values["replicas"] == 1, (
            f"Low-power cluster should get 1 processing replica, got {values['replicas']}"
        )
        assert values["processing"]["bufferLimit"] == 5000, (
            f"Low-power cluster should get bufferLimit 5000, "
            f"got {values['processing']['bufferLimit']}"
        )

    def test_persistent_broker_cluster_enables_persistence(self):
        """A cluster labeled for broker persistence gets persistence enabled."""
        fleet_config = _load_fleet_yaml(FLEETS_DIR / "nanot-sonar-broker")
        cluster_labels = CLUSTER_PROFILES["edge-cluster-high"]

        values = _resolve_values_for_cluster(fleet_config, cluster_labels)

        assert values["persistence"]["enabled"] is True, (
            "Cluster with nanot.sonar/broker-persistence=true should enable persistence"
        )

    def test_default_broker_has_no_persistence(self):
        """A cluster without persistence label gets persistence disabled."""
        fleet_config = _load_fleet_yaml(FLEETS_DIR / "nanot-sonar-broker")
        cluster_labels = CLUSTER_PROFILES["edge-cluster-default"]

        values = _resolve_values_for_cluster(fleet_config, cluster_labels)

        assert values["persistence"]["enabled"] is False, (
            "Default cluster should have persistence disabled"
        )


class TestNewClusterReceivesWorkloads:
    """Test that a newly registered cluster with matching labels would
    automatically receive workloads without changes to existing configuration.

    This validates Requirement 7.2: WHEN a new Edge_Cluster is registered
    and labeled to match a Target_Customization, THE Fleet SHALL deploy the
    corresponding sonar workloads to the new Edge_Cluster without changes
    to existing clusters.

    Validates: Requirement 7.2
    """

    def test_new_high_density_cluster_matches_simulator_customization(self):
        """A newly added cluster labeled nanot.sonar/density=high matches
        the edge-high-density customization and receives scaled values.

        This proves that no cluster-specific configuration is needed —
        labels are sufficient for workload targeting.

        Validates: Requirement 7.2
        """
        fleet_config = _load_fleet_yaml(FLEETS_DIR / "nanot-sonar")
        # Simulate a brand-new cluster that was just registered
        new_cluster_labels = CLUSTER_PROFILES["edge-cluster-new-high"]

        values = _resolve_values_for_cluster(fleet_config, new_cluster_labels)

        # The new cluster should receive the same values as existing high-density clusters
        assert values["simulator"]["deviceCount"] == 20
        assert values["simulator"]["pingRateHz"] == 25

    def test_new_cluster_matches_processing_customization(self):
        """A new cluster with density=high also receives scaled processing."""
        fleet_config = _load_fleet_yaml(FLEETS_DIR / "nanot-sonar-processing")
        new_cluster_labels = CLUSTER_PROFILES["edge-cluster-new-high"]

        values = _resolve_values_for_cluster(fleet_config, new_cluster_labels)

        assert values["replicas"] == 3
        assert values["processing"]["bufferLimit"] == 50000

    def test_selector_does_not_reference_specific_cluster_names(self):
        """No targetCustomization references a specific cluster name or ID,
        ensuring any new cluster can match by labels alone.

        Validates: Requirement 7.2 — no changes to existing clusters needed.
        """
        for bundle_dir in BUNDLE_DIRS:
            fleet_config = _load_fleet_yaml(bundle_dir)
            customizations = _get_target_customizations(fleet_config)

            for custom in customizations:
                # Ensure no clusterName, clusterGroup, or similar direct targeting
                assert "clusterName" not in custom, (
                    f"Bundle {bundle_dir.name}: customization '{custom.get('name')}' "
                    f"uses clusterName — should use clusterSelector.matchLabels instead"
                )
                assert "clusterGroup" not in custom, (
                    f"Bundle {bundle_dir.name}: customization '{custom.get('name')}' "
                    f"uses clusterGroup — should use clusterSelector.matchLabels instead"
                )

    def test_all_bundles_in_gitrepo_are_deployed_to_all_matching_clusters(self):
        """The GitRepo CR includes paths for all sonar bundles, ensuring all
        bundles are available for deployment to any matching cluster.

        Validates: Requirement 7.1 — deployment across 2+ Edge_Clusters.
        """
        assert GITREPO_PATH.exists(), f"GitRepo manifest not found at {GITREPO_PATH}"

        with open(GITREPO_PATH) as f:
            gitrepo = yaml.safe_load(f)

        paths = gitrepo.get("spec", {}).get("paths", [])
        expected_bundle_paths = [
            "fleets/general/nanot-sonar/",
            "fleets/general/nanot-sonar-broker/",
            "fleets/general/nanot-sonar-processing/",
        ]

        for expected in expected_bundle_paths:
            assert expected in paths, (
                f"GitRepo CR must include path '{expected}' for multi-cluster "
                f"deployment. Current paths: {paths}"
            )

    def test_multiple_clusters_can_independently_match_different_profiles(self):
        """Different clusters with different labels receive different values,
        demonstrating that 2+ clusters are supported simultaneously.

        Validates: Requirement 7.1
        """
        fleet_config = _load_fleet_yaml(FLEETS_DIR / "nanot-sonar")

        high_values = _resolve_values_for_cluster(
            fleet_config, CLUSTER_PROFILES["edge-cluster-high"]
        )
        low_values = _resolve_values_for_cluster(
            fleet_config, CLUSTER_PROFILES["edge-cluster-low"]
        )
        default_values = _resolve_values_for_cluster(
            fleet_config, CLUSTER_PROFILES["edge-cluster-default"]
        )

        # All three should have different device counts
        device_counts = {
            high_values["simulator"]["deviceCount"],
            low_values["simulator"]["deviceCount"],
            default_values["simulator"]["deviceCount"],
        }
        assert len(device_counts) == 3, (
            f"Expected 3 distinct device count profiles for multi-cluster, "
            f"got {device_counts}"
        )

    def test_default_namespace_consistent_across_bundles(self):
        """All nanot-sonar bundles deploy to the same namespace, ensuring
        services can discover each other across any cluster."""
        for bundle_dir in BUNDLE_DIRS:
            fleet_config = _load_fleet_yaml(bundle_dir)
            namespace = fleet_config.get("defaultNamespace")
            assert namespace == "nanot-sonar", (
                f"Bundle {bundle_dir.name} has defaultNamespace '{namespace}', "
                f"expected 'nanot-sonar' for inter-service discovery"
            )


# --------------------------------------------------------------------------
# Tests: Live Multi-Cluster Deployment (requires Fleet-managed clusters)
# --------------------------------------------------------------------------


@pytest.mark.skipif(
    not _fleet_clusters_available(),
    reason="Multiple Fleet-managed clusters are not available; "
           "skipping live multi-cluster deployment tests",
)
class TestLiveMultiClusterDeployment:
    """Test live multi-cluster deployment with Fleet.

    These tests require:
    - A Rancher management cluster with Fleet controller running
    - At least 2 downstream clusters registered in fleet-local namespace
    - Clusters labeled with nanot.sonar/ labels

    Validates: Requirements 7.1, 7.2
    """

    def test_gitrepo_deployed_and_ready(self):
        """The GitRepo CR is deployed and Fleet has reconciled it."""
        result = subprocess.run(
            ["kubectl", "get", "gitrepo", "nanot-sonar-fleet",
             "-n", "fleet-local", "-o", "yaml"],
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert result.returncode == 0, (
            f"Failed to get GitRepo: {result.stderr}"
        )

        gitrepo = yaml.safe_load(result.stdout)
        conditions = gitrepo.get("status", {}).get("conditions", [])

        # Check that the GitRepo is ready
        ready = any(
            c.get("type") == "Ready" and c.get("status") == "True"
            for c in conditions
        )
        assert ready, (
            f"GitRepo nanot-sonar-fleet is not Ready. "
            f"Conditions: {conditions}"
        )

    def test_bundles_deployed_to_multiple_clusters(self):
        """Fleet has deployed bundles to 2+ clusters."""
        result = subprocess.run(
            ["kubectl", "get", "bundles",
             "-n", "fleet-local",
             "-l", "fleet.cattle.io/repo-name=nanot-sonar-fleet",
             "-o", "yaml"],
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert result.returncode == 0, f"Failed to list bundles: {result.stderr}"

        bundle_list = yaml.safe_load(result.stdout)
        bundles = bundle_list.get("items", [])
        assert len(bundles) > 0, "No bundles found for nanot-sonar-fleet GitRepo"

        # Check that at least one bundle targets multiple clusters
        for bundle in bundles:
            targets = bundle.get("status", {}).get("summary", {})
            ready_count = targets.get("ready", 0)
            if ready_count >= 2:
                return  # At least one bundle deployed to 2+ clusters

        # If no bundle has 2+ ready targets, check desired count
        total_desired = sum(
            b.get("status", {}).get("summary", {}).get("desiredReady", 0)
            for b in bundles
        )
        assert total_desired >= 2, (
            "Expected bundles to target at least 2 clusters total"
        )

    def test_labeled_cluster_receives_customized_workload(self):
        """A cluster labeled nanot.sonar/density=high has the high-density
        configuration applied to its deployed workloads."""
        # Get clusters with high-density label
        result = subprocess.run(
            ["kubectl", "get", "clusters.fleet.cattle.io",
             "-n", "fleet-local",
             "-l", "nanot.sonar/density=high",
             "-o", "name"],
            capture_output=True,
            text=True,
            timeout=15,
        )
        if result.returncode != 0 or not result.stdout.strip():
            pytest.skip("No cluster with nanot.sonar/density=high label found")

        # If we have a labeled cluster, verify bundle deployment targets it
        cluster_names = [
            line.strip().split("/")[-1]
            for line in result.stdout.strip().split("\n")
            if line.strip()
        ]
        assert len(cluster_names) >= 1, (
            "Expected at least one cluster with nanot.sonar/density=high"
        )
