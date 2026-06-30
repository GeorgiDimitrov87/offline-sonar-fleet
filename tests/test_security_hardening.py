"""Automated verification of Kubernetes security hardening across all nanot-sonar bundles.

This test parses all Deployment manifests (both raw YAML and Helm chart templates)
across all nanot-sonar-* Fleet bundles and verifies:
1. runAsNonRoot: true (pod or container securityContext)
2. readOnlyRootFilesystem: true (container securityContext)
3. allowPrivilegeEscalation: false (container securityContext)
4. capabilities.drop includes "ALL" (container securityContext)
5. resources.requests and resources.limits defined for every container
6. livenessProbe and readinessProbe defined for every container

Bundles using Helm chart templates (nanot-sonar, nanot-sonar-broker, nanot-sonar-processing)
have their templates parsed with Helm template expressions stripped to extract the
underlying YAML structure. For templated values, the corresponding values.yaml defaults
are checked to confirm security settings are correct.

Bundles using raw manifests (nanot-sonar-ingestion, nanot-sonar-observability,
nanot-sonar-security) are parsed directly.

Requirements: 12.5, 8.1
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
import yaml


# Project root
PROJECT_ROOT = Path(__file__).parent.parent
FLEETS_DIR = PROJECT_ROOT / "fleets" / "general"

# All nanot-sonar bundle directories
BUNDLE_NAMES = [
    "nanot-sonar",
    "nanot-sonar-broker",
    "nanot-sonar-ingestion",
    "nanot-sonar-observability",
    "nanot-sonar-processing",
    "nanot-sonar-security",
]


def strip_helm_templates(content: str) -> str:
    """Strip Helm template expressions to make YAML parseable.

    Handles common patterns:
    - {{ .Values.foo }} -> replaced with a placeholder string
    - {{- with ... }} / {{- end }} -> removed
    - {{- range ... }} / {{- end }} -> removed
    - {{- if ... }} / {{- end }} -> removed
    - {{- toYaml ... | nindent N }} -> removed (parent key will have empty value)
    - Quoted strings containing multiple templates (e.g. "{{ .A }}:{{ .B }}")
    """
    # Remove full-line template directives (with, range, if, end, else)
    content = re.sub(
        r"^\s*\{\{-?\s*(with|range|if|else|end).*?\}\}\s*$",
        "",
        content,
        flags=re.MULTILINE,
    )
    # Replace toYaml expressions with placeholder
    content = re.sub(r"\{\{-?\s*toYaml.*?\}\}", "__TEMPLATE__", content)
    # Replace entire quoted strings containing templates (handles "{{ A }}:{{ B }}")
    content = re.sub(r'"[^"]*\{\{.*?\}\}[^"]*"', '"__TEMPLATE__"', content)
    # Replace remaining inline template expressions (unquoted)
    content = re.sub(r"\{\{.*?\}\}", "__TEMPLATE__", content)
    # Remove lines that are only whitespace after stripping
    content = re.sub(r"^\s*$\n", "", content, flags=re.MULTILINE)
    return content


def load_yaml_documents(file_path: Path) -> list[dict[str, Any]]:
    """Load all YAML documents from a file, stripping Helm templates if needed."""
    content = file_path.read_text()

    # If it contains Helm template expressions, strip them
    if "{{" in content:
        content = strip_helm_templates(content)

    docs = []
    for doc in yaml.safe_load_all(content):
        if doc is not None:
            docs.append(doc)
    return docs


def find_deployment_files(bundle_dir: Path) -> list[Path]:
    """Find all YAML files that contain Deployment manifests in a bundle directory."""
    yaml_files = []

    # Check for Helm chart templates directories
    for chart_dir in bundle_dir.rglob("templates"):
        for yaml_file in chart_dir.glob("*.yaml"):
            yaml_files.append(yaml_file)

    # Check for raw manifest files at bundle root level
    for yaml_file in bundle_dir.glob("*.yaml"):
        if yaml_file.name == "fleet.yaml":
            continue
        yaml_files.append(yaml_file)

    return yaml_files


def extract_deployments(yaml_files: list[Path]) -> list[tuple[Path, dict[str, Any]]]:
    """Extract all Deployment resources from the given YAML files."""
    deployments = []
    for yaml_file in yaml_files:
        try:
            docs = load_yaml_documents(yaml_file)
        except yaml.YAMLError:
            continue
        for doc in docs:
            if (
                isinstance(doc, dict)
                and doc.get("kind") == "Deployment"
                and doc.get("apiVersion", "").startswith("apps/")
            ):
                deployments.append((yaml_file, doc))
    return deployments


def get_values_yaml(bundle_dir: Path) -> dict[str, Any] | None:
    """Load values.yaml for Helm chart bundles."""
    # Check for values.yaml in chart subdirectories
    for values_file in bundle_dir.rglob("values.yaml"):
        content = values_file.read_text()
        return yaml.safe_load(content)
    return None


def get_containers(deployment: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    """Extract container specs from a deployment, returns (container_name, container_spec) pairs."""
    containers = []
    pod_spec = deployment.get("spec", {}).get("template", {}).get("spec", {})
    for container in pod_spec.get("containers", []):
        name = container.get("name", "unknown")
        containers.append((name, container))
    return containers


def get_pod_security_context(deployment: dict[str, Any]) -> dict[str, Any]:
    """Get the pod-level securityContext from a deployment."""
    return (
        deployment.get("spec", {})
        .get("template", {})
        .get("spec", {})
        .get("securityContext", {})
    )


# --- Collect all deployments across all bundles ---


def collect_all_deployments() -> (
    list[tuple[str, Path, dict[str, Any], dict[str, Any] | None]]
):
    """Collect all deployments across all nanot-sonar bundles.

    Returns list of (bundle_name, file_path, deployment_doc, values_yaml).
    """
    all_deployments = []
    for bundle_name in BUNDLE_NAMES:
        bundle_dir = FLEETS_DIR / bundle_name
        if not bundle_dir.exists():
            continue
        yaml_files = find_deployment_files(bundle_dir)
        deployments = extract_deployments(yaml_files)
        values = get_values_yaml(bundle_dir)
        for file_path, dep in deployments:
            all_deployments.append((bundle_name, file_path, dep, values))
    return all_deployments


# Generate test IDs from deployment metadata
ALL_DEPLOYMENTS = collect_all_deployments()


def deployment_id(item: tuple[str, Path, dict[str, Any], dict[str, Any] | None]) -> str:
    """Generate a readable test ID for a deployment."""
    bundle_name, file_path, dep, _ = item
    dep_name = dep.get("metadata", {}).get("name", file_path.stem)
    return f"{bundle_name}/{dep_name}"


def is_template_value(value: Any) -> bool:
    """Check if a value is a Helm template placeholder."""
    return value == "__TEMPLATE__" or (isinstance(value, str) and "__TEMPLATE__" in value)


# --- Test Classes ---


class TestRunAsNonRoot:
    """Verify runAsNonRoot: true is set on all deployments."""

    @pytest.mark.parametrize(
        "deployment_info",
        ALL_DEPLOYMENTS,
        ids=[deployment_id(d) for d in ALL_DEPLOYMENTS],
    )
    def test_run_as_non_root(
        self,
        deployment_info: tuple[str, Path, dict[str, Any], dict[str, Any] | None],
    ) -> None:
        """Each deployment must set runAsNonRoot: true at pod or container level."""
        bundle_name, file_path, deployment, values = deployment_info
        pod_sc = get_pod_security_context(deployment)
        run_as_non_root = pod_sc.get("runAsNonRoot")

        if is_template_value(run_as_non_root):
            # Check values.yaml for the default
            assert values is not None, (
                f"{bundle_name}: Helm template used for runAsNonRoot but no values.yaml found"
            )
            sc_values = values.get("securityContext", {})
            assert sc_values.get("runAsNonRoot") is True, (
                f"{bundle_name}: values.yaml securityContext.runAsNonRoot must be true"
            )
        else:
            assert run_as_non_root is True, (
                f"{bundle_name}/{file_path.name}: "
                f"pod securityContext.runAsNonRoot must be true, got {run_as_non_root}"
            )


class TestReadOnlyRootFilesystem:
    """Verify readOnlyRootFilesystem: true on all containers."""

    @pytest.mark.parametrize(
        "deployment_info",
        ALL_DEPLOYMENTS,
        ids=[deployment_id(d) for d in ALL_DEPLOYMENTS],
    )
    def test_read_only_root_filesystem(
        self,
        deployment_info: tuple[str, Path, dict[str, Any], dict[str, Any] | None],
    ) -> None:
        """Each container must set readOnlyRootFilesystem: true."""
        bundle_name, file_path, deployment, values = deployment_info
        containers = get_containers(deployment)

        for container_name, container in containers:
            sc = container.get("securityContext", {})
            read_only = sc.get("readOnlyRootFilesystem")

            if is_template_value(read_only):
                assert values is not None, (
                    f"{bundle_name}/{container_name}: "
                    "Helm template used for readOnlyRootFilesystem but no values.yaml"
                )
                csc = values.get("containerSecurityContext", {})
                assert csc.get("readOnlyRootFilesystem") is True, (
                    f"{bundle_name}/{container_name}: "
                    "values.yaml containerSecurityContext.readOnlyRootFilesystem must be true"
                )
            else:
                assert read_only is True, (
                    f"{bundle_name}/{file_path.name}/{container_name}: "
                    f"securityContext.readOnlyRootFilesystem must be true, got {read_only}"
                )


class TestAllowPrivilegeEscalation:
    """Verify allowPrivilegeEscalation: false on all containers."""

    @pytest.mark.parametrize(
        "deployment_info",
        ALL_DEPLOYMENTS,
        ids=[deployment_id(d) for d in ALL_DEPLOYMENTS],
    )
    def test_allow_privilege_escalation_false(
        self,
        deployment_info: tuple[str, Path, dict[str, Any], dict[str, Any] | None],
    ) -> None:
        """Each container must set allowPrivilegeEscalation: false."""
        bundle_name, file_path, deployment, values = deployment_info
        containers = get_containers(deployment)

        for container_name, container in containers:
            sc = container.get("securityContext", {})
            allow_pe = sc.get("allowPrivilegeEscalation")

            if is_template_value(allow_pe):
                assert values is not None, (
                    f"{bundle_name}/{container_name}: "
                    "Helm template used for allowPrivilegeEscalation but no values.yaml"
                )
                csc = values.get("containerSecurityContext", {})
                assert csc.get("allowPrivilegeEscalation") is False, (
                    f"{bundle_name}/{container_name}: "
                    "values.yaml containerSecurityContext.allowPrivilegeEscalation must be false"
                )
            else:
                assert allow_pe is False, (
                    f"{bundle_name}/{file_path.name}/{container_name}: "
                    f"securityContext.allowPrivilegeEscalation must be false, got {allow_pe}"
                )


class TestCapabilitiesDrop:
    """Verify capabilities.drop includes ALL on all containers."""

    @pytest.mark.parametrize(
        "deployment_info",
        ALL_DEPLOYMENTS,
        ids=[deployment_id(d) for d in ALL_DEPLOYMENTS],
    )
    def test_capabilities_drop_all(
        self,
        deployment_info: tuple[str, Path, dict[str, Any], dict[str, Any] | None],
    ) -> None:
        """Each container must drop ALL capabilities."""
        bundle_name, file_path, deployment, values = deployment_info
        containers = get_containers(deployment)

        for container_name, container in containers:
            sc = container.get("securityContext", {})
            caps = sc.get("capabilities", {})
            drop_list = caps.get("drop", [])

            # For Helm templates, the drop list might be empty after stripping
            # Check values.yaml in that case
            if not drop_list or (
                len(drop_list) == 1 and is_template_value(drop_list[0])
            ):
                if values is not None:
                    csc = values.get("containerSecurityContext", {})
                    caps_values = csc.get("capabilities", {})
                    drop_values = caps_values.get("drop", [])
                    assert "ALL" in drop_values, (
                        f"{bundle_name}/{container_name}: "
                        "values.yaml containerSecurityContext.capabilities.drop must include 'ALL'"
                    )
                else:
                    # Raw manifest with no drop — fail
                    assert False, (
                        f"{bundle_name}/{file_path.name}/{container_name}: "
                        "securityContext.capabilities.drop must include 'ALL'"
                    )
            else:
                assert "ALL" in drop_list, (
                    f"{bundle_name}/{file_path.name}/{container_name}: "
                    f"capabilities.drop must include 'ALL', got {drop_list}"
                )


class TestResourceRequestsAndLimits:
    """Verify resources.requests and resources.limits defined for all containers."""

    @pytest.mark.parametrize(
        "deployment_info",
        ALL_DEPLOYMENTS,
        ids=[deployment_id(d) for d in ALL_DEPLOYMENTS],
    )
    def test_resources_defined(
        self,
        deployment_info: tuple[str, Path, dict[str, Any], dict[str, Any] | None],
    ) -> None:
        """Each container must have resources.requests and resources.limits defined."""
        bundle_name, file_path, deployment, values = deployment_info
        containers = get_containers(deployment)

        for container_name, container in containers:
            resources = container.get("resources", {})

            # Helm templates may use toYaml for resources block
            # In that case, resources might be a placeholder string or empty
            if not resources or resources == "__TEMPLATE__":
                # Check values.yaml
                assert values is not None, (
                    f"{bundle_name}/{file_path.name}/{container_name}: "
                    "resources must be defined (no values.yaml found)"
                )
                res_values = values.get("resources", {})
                assert "requests" in res_values, (
                    f"{bundle_name}/{container_name}: "
                    "values.yaml resources.requests must be defined"
                )
                assert "limits" in res_values, (
                    f"{bundle_name}/{container_name}: "
                    "values.yaml resources.limits must be defined"
                )
                # Verify at least cpu and memory in each
                requests = res_values["requests"]
                limits = res_values["limits"]
                assert "cpu" in requests and "memory" in requests, (
                    f"{bundle_name}/{container_name}: "
                    "resources.requests must specify cpu and memory"
                )
                assert "cpu" in limits and "memory" in limits, (
                    f"{bundle_name}/{container_name}: "
                    "resources.limits must specify cpu and memory"
                )
            else:
                # Direct values in manifest
                requests = resources.get("requests", {})
                limits = resources.get("limits", {})

                # Handle case where values are all template placeholders
                # (e.g. {'cpu': '__TEMPLATE__', 'memory': '__TEMPLATE__'})
                requests_are_templates = isinstance(requests, str) or (
                    isinstance(requests, dict)
                    and all(is_template_value(v) for v in requests.values())
                )
                limits_are_templates = isinstance(limits, str) or (
                    isinstance(limits, dict)
                    and all(is_template_value(v) for v in limits.values())
                )

                if requests_are_templates or limits_are_templates:
                    # Fall back to values.yaml
                    assert values is not None, (
                        f"{bundle_name}/{container_name}: "
                        "Helm template used for resources but no values.yaml found"
                    )
                    res_values = values.get("resources", {})
                    assert "requests" in res_values and "limits" in res_values, (
                        f"{bundle_name}/{container_name}: "
                        "values.yaml must define resources.requests and resources.limits"
                    )
                    req_v = res_values["requests"]
                    lim_v = res_values["limits"]
                    assert "cpu" in req_v and "memory" in req_v, (
                        f"{bundle_name}/{container_name}: "
                        "values.yaml resources.requests must specify cpu and memory"
                    )
                    assert "cpu" in lim_v and "memory" in lim_v, (
                        f"{bundle_name}/{container_name}: "
                        "values.yaml resources.limits must specify cpu and memory"
                    )
                else:
                    assert requests, (
                        f"{bundle_name}/{file_path.name}/{container_name}: "
                        "resources.requests must be defined"
                    )
                    assert limits, (
                        f"{bundle_name}/{file_path.name}/{container_name}: "
                        "resources.limits must be defined"
                    )
                    assert "cpu" in requests and "memory" in requests, (
                        f"{bundle_name}/{file_path.name}/{container_name}: "
                        "resources.requests must specify cpu and memory"
                    )
                    assert "cpu" in limits and "memory" in limits, (
                        f"{bundle_name}/{file_path.name}/{container_name}: "
                        "resources.limits must specify cpu and memory"
                    )


class TestLivenessAndReadinessProbes:
    """Verify livenessProbe and readinessProbe defined for all containers."""

    @pytest.mark.parametrize(
        "deployment_info",
        ALL_DEPLOYMENTS,
        ids=[deployment_id(d) for d in ALL_DEPLOYMENTS],
    )
    def test_probes_defined(
        self,
        deployment_info: tuple[str, Path, dict[str, Any], dict[str, Any] | None],
    ) -> None:
        """Each container must have livenessProbe and readinessProbe defined."""
        bundle_name, file_path, deployment, values = deployment_info
        containers = get_containers(deployment)

        for container_name, container in containers:
            liveness = container.get("livenessProbe")
            readiness = container.get("readinessProbe")

            assert liveness is not None, (
                f"{bundle_name}/{file_path.name}/{container_name}: "
                "livenessProbe must be defined"
            )
            assert readiness is not None, (
                f"{bundle_name}/{file_path.name}/{container_name}: "
                "readinessProbe must be defined"
            )

            # Verify probes have some actual configuration
            if isinstance(liveness, dict):
                assert any(
                    key in liveness
                    for key in ("httpGet", "tcpSocket", "exec", "grpc")
                ), (
                    f"{bundle_name}/{file_path.name}/{container_name}: "
                    "livenessProbe must specify a probe type (httpGet, tcpSocket, exec, or grpc)"
                )
            if isinstance(readiness, dict):
                assert any(
                    key in readiness
                    for key in ("httpGet", "tcpSocket", "exec", "grpc")
                ), (
                    f"{bundle_name}/{file_path.name}/{container_name}: "
                    "readinessProbe must specify a probe type (httpGet, tcpSocket, exec, or grpc)"
                )


class TestDeploymentCoverage:
    """Verify that we found deployments in all expected bundles."""

    def test_all_bundles_have_deployments(self) -> None:
        """Every nanot-sonar bundle should have at least one Deployment manifest."""
        bundles_with_deployments = {d[0] for d in ALL_DEPLOYMENTS}
        for bundle_name in BUNDLE_NAMES:
            bundle_dir = FLEETS_DIR / bundle_name
            if not bundle_dir.exists():
                pytest.skip(f"Bundle directory {bundle_name} does not exist")
            assert bundle_name in bundles_with_deployments, (
                f"Bundle {bundle_name} has no Deployment manifests detected"
            )

    def test_minimum_deployment_count(self) -> None:
        """We expect at least 8 deployments across all bundles (simulator, broker,
        ingestion, processing, prometheus, grafana, alertmanager, victoriametrics,
        gatekeeper, sealed-secrets)."""
        assert len(ALL_DEPLOYMENTS) >= 8, (
            f"Expected at least 8 deployments, found {len(ALL_DEPLOYMENTS)}: "
            f"{[deployment_id(d) for d in ALL_DEPLOYMENTS]}"
        )
