"""Integration test: Gatekeeper admission policies.

Tests that OPA/Gatekeeper policies correctly:
1. Block privileged containers (allowPrivilegeEscalation: true → rejected)
2. Admit non-root containers with resource limits
3. Ensure Gatekeeper unavailability blocks all admissions (failurePolicy: Fail)

This test uses conftest to evaluate test manifests against the Rego policies
in the `policies/` directory. If conftest is not available, the conftest-based
tests are skipped. The webhook failurePolicy verification uses YAML parsing
and runs regardless of conftest availability.

Requirements: 12.3, 12.4
"""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import pytest
import yaml

# --------------------------------------------------------------------------
# Paths
# --------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]
POLICIES_DIR = PROJECT_ROOT / "policies"
SECURITY_BUNDLE_DIR = PROJECT_ROOT / "fleets" / "general" / "nanot-sonar-security"
WEBHOOK_YAML = SECURITY_BUNDLE_DIR / "gatekeeper-webhook.yaml"


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------

def _conftest_available() -> bool:
    """Check if conftest CLI is available."""
    return shutil.which("conftest") is not None


def _run_conftest(manifest_path: str, policy_dir: str) -> subprocess.CompletedProcess:
    """Run conftest test against a manifest using the given policy directory."""
    return subprocess.run(
        [
            "conftest", "test",
            manifest_path,
            "--policy", policy_dir,
            "--no-color",
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )


# --------------------------------------------------------------------------
# Test Manifests (fixtures)
# --------------------------------------------------------------------------

PRIVILEGED_DEPLOYMENT = {
    "apiVersion": "apps/v1",
    "kind": "Deployment",
    "metadata": {
        "name": "privileged-app",
        "labels": {"app": "privileged-app"},
    },
    "spec": {
        "replicas": 1,
        "selector": {"matchLabels": {"app": "privileged-app"}},
        "template": {
            "metadata": {"labels": {"app": "privileged-app"}},
            "spec": {
                "securityContext": {
                    "runAsNonRoot": True,
                    "runAsUser": 1000,
                },
                "containers": [
                    {
                        "name": "app",
                        "image": "nginx:latest",
                        "securityContext": {
                            "allowPrivilegeEscalation": True,  # VIOLATION
                        },
                        "resources": {
                            "limits": {"cpu": "200m", "memory": "128Mi"},
                            "requests": {"cpu": "50m", "memory": "64Mi"},
                        },
                    }
                ],
            },
        },
    },
}

COMPLIANT_DEPLOYMENT = {
    "apiVersion": "apps/v1",
    "kind": "Deployment",
    "metadata": {
        "name": "compliant-app",
        "labels": {"app": "compliant-app"},
    },
    "spec": {
        "replicas": 1,
        "selector": {"matchLabels": {"app": "compliant-app"}},
        "template": {
            "metadata": {"labels": {"app": "compliant-app"}},
            "spec": {
                "securityContext": {
                    "runAsNonRoot": True,
                    "runAsUser": 1000,
                },
                "containers": [
                    {
                        "name": "app",
                        "image": "python:3.12-slim",
                        "securityContext": {
                            "allowPrivilegeEscalation": False,
                            "readOnlyRootFilesystem": True,
                            "capabilities": {"drop": ["ALL"]},
                        },
                        "resources": {
                            "limits": {"cpu": "200m", "memory": "128Mi"},
                            "requests": {"cpu": "50m", "memory": "64Mi"},
                        },
                    }
                ],
            },
        },
    },
}

NO_RESOURCE_LIMITS_DEPLOYMENT = {
    "apiVersion": "apps/v1",
    "kind": "Deployment",
    "metadata": {
        "name": "no-limits-app",
        "labels": {"app": "no-limits-app"},
    },
    "spec": {
        "replicas": 1,
        "selector": {"matchLabels": {"app": "no-limits-app"}},
        "template": {
            "metadata": {"labels": {"app": "no-limits-app"}},
            "spec": {
                "securityContext": {
                    "runAsNonRoot": True,
                    "runAsUser": 1000,
                },
                "containers": [
                    {
                        "name": "app",
                        "image": "python:3.12-slim",
                        "securityContext": {
                            "allowPrivilegeEscalation": False,
                        },
                        # Missing resources.limits — VIOLATION
                    }
                ],
            },
        },
    },
}

NOT_NON_ROOT_DEPLOYMENT = {
    "apiVersion": "apps/v1",
    "kind": "Deployment",
    "metadata": {
        "name": "root-app",
        "labels": {"app": "root-app"},
    },
    "spec": {
        "replicas": 1,
        "selector": {"matchLabels": {"app": "root-app"}},
        "template": {
            "metadata": {"labels": {"app": "root-app"}},
            "spec": {
                # Missing runAsNonRoot: true — VIOLATION
                "containers": [
                    {
                        "name": "app",
                        "image": "python:3.12-slim",
                        "securityContext": {
                            "allowPrivilegeEscalation": False,
                        },
                        "resources": {
                            "limits": {"cpu": "200m", "memory": "128Mi"},
                            "requests": {"cpu": "50m", "memory": "64Mi"},
                        },
                    }
                ],
            },
        },
    },
}


# --------------------------------------------------------------------------
# Fixtures
# --------------------------------------------------------------------------

@pytest.fixture
def temp_manifest_dir():
    """Create a temporary directory for test manifests."""
    tmpdir = tempfile.mkdtemp(prefix="gatekeeper_test_")
    yield tmpdir
    shutil.rmtree(tmpdir, ignore_errors=True)


def _write_manifest(tmpdir: str, name: str, manifest: dict) -> str:
    """Write a manifest dict to a YAML file and return the path."""
    path = os.path.join(tmpdir, name)
    with open(path, "w") as f:
        yaml.dump(manifest, f, default_flow_style=False)
    return path


# --------------------------------------------------------------------------
# Tests: Policy Evaluation via conftest
# --------------------------------------------------------------------------

# Skip all conftest-based tests if conftest is not installed
conftest_skip = pytest.mark.skipif(
    not _conftest_available(),
    reason="conftest is not available; install conftest to run policy evaluation tests",
)


@conftest_skip
class TestGatekeeperPolicyEnforcement:
    """Test that OPA policies enforce admission control correctly.

    Uses conftest to evaluate Kubernetes manifests against Rego policies
    in the policies/ directory.

    Validates: Requirements 12.3
    """

    def test_privileged_container_is_blocked(self, temp_manifest_dir):
        """A deployment with allowPrivilegeEscalation: true is rejected by policy.

        Validates: Requirement 12.3 — OPA SHALL enforce admission policies
        including disallowing privileged containers.
        """
        manifest_path = _write_manifest(
            temp_manifest_dir, "privileged.yaml", PRIVILEGED_DEPLOYMENT
        )

        result = _run_conftest(manifest_path, str(POLICIES_DIR))

        # conftest exits with non-zero when policies are violated
        assert result.returncode != 0, (
            f"Expected conftest to reject privileged container but it passed.\n"
            f"stdout: {result.stdout}\nstderr: {result.stderr}"
        )
        # Verify the failure message mentions privilege escalation
        combined_output = result.stdout + result.stderr
        assert "allowPrivilegeEscalation" in combined_output.lower() or \
               "privilege" in combined_output.lower(), (
            f"Expected policy violation about privilege escalation.\n"
            f"Output: {combined_output}"
        )

    def test_non_root_with_resource_limits_is_admitted(self, temp_manifest_dir):
        """A compliant deployment (non-root, no privilege escalation, resource
        limits) passes all policies.

        Validates: Requirement 12.3 — OPA SHALL enforce admission policies
        including requiring resource limits.
        """
        manifest_path = _write_manifest(
            temp_manifest_dir, "compliant.yaml", COMPLIANT_DEPLOYMENT
        )

        result = _run_conftest(manifest_path, str(POLICIES_DIR))

        assert result.returncode == 0, (
            f"Expected conftest to admit compliant deployment but it failed.\n"
            f"stdout: {result.stdout}\nstderr: {result.stderr}"
        )

    def test_missing_resource_limits_is_blocked(self, temp_manifest_dir):
        """A deployment without resource limits is rejected by policy.

        Validates: Requirement 12.3 — OPA SHALL enforce requiring resource limits.
        """
        manifest_path = _write_manifest(
            temp_manifest_dir, "no_limits.yaml", NO_RESOURCE_LIMITS_DEPLOYMENT
        )

        result = _run_conftest(manifest_path, str(POLICIES_DIR))

        assert result.returncode != 0, (
            f"Expected conftest to reject deployment without resource limits.\n"
            f"stdout: {result.stdout}\nstderr: {result.stderr}"
        )
        combined_output = result.stdout + result.stderr
        assert "limits" in combined_output.lower() or "resources" in combined_output.lower(), (
            f"Expected policy violation about resource limits.\n"
            f"Output: {combined_output}"
        )

    def test_non_root_requirement_enforced(self, temp_manifest_dir):
        """A deployment without runAsNonRoot: true is rejected by policy.

        Validates: Requirement 12.3 — OPA SHALL enforce requiring non-root.
        """
        manifest_path = _write_manifest(
            temp_manifest_dir, "root.yaml", NOT_NON_ROOT_DEPLOYMENT
        )

        result = _run_conftest(manifest_path, str(POLICIES_DIR))

        assert result.returncode != 0, (
            f"Expected conftest to reject deployment without runAsNonRoot.\n"
            f"stdout: {result.stdout}\nstderr: {result.stderr}"
        )
        combined_output = result.stdout + result.stderr
        assert "nonroot" in combined_output.lower() or "non-root" in combined_output.lower() or \
               "runasnonroot" in combined_output.lower(), (
            f"Expected policy violation about non-root.\n"
            f"Output: {combined_output}"
        )


# --------------------------------------------------------------------------
# Tests: Webhook failurePolicy (Gatekeeper unavailability blocks admissions)
# --------------------------------------------------------------------------

class TestGatekeeperFailurePolicy:
    """Test that the Gatekeeper webhook is configured with failurePolicy: Fail,
    ensuring that if Gatekeeper is unavailable, all workload admissions are
    blocked until it is restored.

    Validates: Requirements 12.4
    """

    def test_webhook_yaml_exists(self):
        """The Gatekeeper webhook configuration YAML exists in the security bundle."""
        assert WEBHOOK_YAML.exists(), (
            f"Expected Gatekeeper webhook YAML at {WEBHOOK_YAML}"
        )

    def test_webhook_failure_policy_is_fail(self):
        """The Gatekeeper validating webhook failurePolicy is set to 'Fail',
        ensuring unavailability blocks all admissions.

        Validates: Requirement 12.4 — WHILE the OPA is unavailable, THE
        Edge_Cluster SHALL block all workload admissions until restored.
        """
        with open(WEBHOOK_YAML) as f:
            webhook_config = yaml.safe_load(f)

        assert webhook_config is not None, "Webhook YAML is empty"
        assert webhook_config["kind"] == "ValidatingWebhookConfiguration", (
            f"Expected ValidatingWebhookConfiguration, got {webhook_config.get('kind')}"
        )

        webhooks = webhook_config.get("webhooks", [])
        assert len(webhooks) > 0, "No webhooks defined in configuration"

        # The primary validation webhook must have failurePolicy: Fail
        primary_webhook = webhooks[0]
        assert primary_webhook["name"] == "validation.gatekeeper.sh", (
            f"Expected primary webhook 'validation.gatekeeper.sh', "
            f"got '{primary_webhook.get('name')}'"
        )
        assert primary_webhook["failurePolicy"] == "Fail", (
            f"Expected failurePolicy 'Fail' (deny on unavailability), "
            f"got '{primary_webhook.get('failurePolicy')}'"
        )

    def test_all_webhooks_have_fail_policy(self):
        """All webhooks in the configuration use failurePolicy: Fail for
        consistent fail-closed behavior.

        Validates: Requirement 12.4
        """
        with open(WEBHOOK_YAML) as f:
            webhook_config = yaml.safe_load(f)

        webhooks = webhook_config.get("webhooks", [])
        for webhook in webhooks:
            assert webhook["failurePolicy"] == "Fail", (
                f"Webhook '{webhook.get('name')}' has failurePolicy "
                f"'{webhook.get('failurePolicy')}' instead of 'Fail'. "
                f"All webhooks must block admissions when Gatekeeper is unavailable."
            )

    def test_webhook_covers_workload_resources(self):
        """The primary webhook intercepts CREATE and UPDATE operations on
        workload resources (pods, deployments, etc.) to enforce admission policies.

        Validates: Requirement 12.3
        """
        with open(WEBHOOK_YAML) as f:
            webhook_config = yaml.safe_load(f)

        primary_webhook = webhook_config["webhooks"][0]
        rules = primary_webhook.get("rules", [])
        assert len(rules) > 0, "No rules defined for primary webhook"

        # Collect all covered resources
        covered_resources = set()
        covered_operations = set()
        for rule in rules:
            covered_resources.update(rule.get("resources", []))
            covered_operations.update(rule.get("operations", []))

        # Must cover at minimum pods and deployments
        expected_resources = {"pods", "deployments"}
        assert expected_resources.issubset(covered_resources), (
            f"Webhook must cover at least {expected_resources}, "
            f"but only covers {covered_resources}"
        )

        # Must intercept CREATE and UPDATE
        expected_operations = {"CREATE", "UPDATE"}
        assert expected_operations.issubset(covered_operations), (
            f"Webhook must intercept at least {expected_operations}, "
            f"but only intercepts {covered_operations}"
        )

    def test_webhook_timeout_is_reasonable(self):
        """The webhook timeout is set to a reasonable value (≤30s) to avoid
        blocking admission indefinitely while still giving Gatekeeper time
        to respond.
        """
        with open(WEBHOOK_YAML) as f:
            webhook_config = yaml.safe_load(f)

        primary_webhook = webhook_config["webhooks"][0]
        timeout = primary_webhook.get("timeoutSeconds", 30)
        assert 1 <= timeout <= 30, (
            f"Webhook timeout {timeout}s is outside reasonable range [1, 30]"
        )
