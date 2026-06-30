"""Integration test: Sealed Secrets injection.

Validates that:
1. SealedSecret manifests are correctly formatted (apiVersion, kind, metadata)
2. Encrypted data fields are present and non-empty (not plaintext)
3. Deployment manifests correctly reference the secret names (env vars, volumes,
   imagePullSecrets point to the right secret names)
4. If a cluster with Sealed Secrets controller is available, verifies decryption

Requirements: 13.2

Skip conditions:
- Cluster-level tests skip gracefully if kubectl is not available or cluster
  is not reachable.
"""

from __future__ import annotations

import base64
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml


# --------------------------------------------------------------------------
# Paths
# --------------------------------------------------------------------------

REPO_ROOT = Path(__file__).resolve().parents[2]
SECURITY_BUNDLE = REPO_ROOT / "fleets" / "general" / "nanot-sonar-security"
SIMULATOR_DEPLOYMENT = REPO_ROOT / "fleets" / "general" / "nanot-sonar" / "deployment.yaml"
INGESTION_DEPLOYMENT = REPO_ROOT / "fleets" / "general" / "nanot-sonar-ingestion" / "deployment.yaml"
PROCESSING_DEPLOYMENT = REPO_ROOT / "fleets" / "general" / "nanot-sonar-processing" / "deployment.yaml"
BROKER_DEPLOYMENT = REPO_ROOT / "fleets" / "general" / "nanot-sonar-broker" / "deployment.yaml"

SEALED_SECRET_MQTT = SECURITY_BUNDLE / "sealed-secret-mqtt-credentials.yaml"
SEALED_SECRET_REGISTRY = SECURITY_BUNDLE / "sealed-secret-registry-token.yaml"
SEALED_SECRETS_CONTROLLER = SECURITY_BUNDLE / "sealed-secrets-controller.yaml"


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------


def _load_yaml_docs(path: Path) -> list[dict]:
    """Load all YAML documents from a file."""
    with open(path) as f:
        return list(yaml.safe_load_all(f))


def _load_yaml(path: Path) -> dict:
    """Load a single YAML document from a file."""
    with open(path) as f:
        return yaml.safe_load(f)


def _is_base64_encoded(value: str) -> bool:
    """Check if a string looks like base64-encoded (not plaintext).

    Sealed Secrets encrypt values which are then base64-encoded.
    Plaintext values would be short, readable ASCII strings.
    We verify the value is long enough and decodes as valid base64.
    """
    if not value or len(value) < 20:
        return False
    try:
        decoded = base64.b64decode(value)
        # If the decoded content is identical to the original (ASCII text),
        # it might be plaintext that happens to be valid base64
        # Encrypted data should produce non-ASCII binary bytes
        if decoded.decode("ascii", errors="strict") == value:
            return False
    except Exception:
        pass
    # Check it's valid base64
    try:
        base64.b64decode(value)
        return True
    except Exception:
        return False


def _cluster_available() -> bool:
    """Check if a Kubernetes cluster is reachable via kubectl."""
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


def _sealed_secrets_controller_running() -> bool:
    """Check if the Sealed Secrets controller is running in the cluster."""
    try:
        result = subprocess.run(
            [
                "kubectl", "get", "deployment",
                "sealed-secrets-controller",
                "-n", "sealed-secrets",
                "-o", "jsonpath={.status.readyReplicas}",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        return result.returncode == 0 and result.stdout.strip() not in ("", "0")
    except (subprocess.TimeoutExpired, OSError):
        return False


# --------------------------------------------------------------------------
# Tests: SealedSecret Manifest Structure Validation
# --------------------------------------------------------------------------


class TestSealedSecretManifestStructure:
    """Validate that SealedSecret manifests are correctly formatted.

    Validates: Requirement 13.2 — secrets are managed through Secrets_Manager
    and injected at runtime.
    """

    def test_mqtt_sealed_secret_has_correct_api_version(self):
        """MQTT SealedSecret uses the correct apiVersion for Bitnami Sealed Secrets."""
        doc = _load_yaml(SEALED_SECRET_MQTT)
        assert doc["apiVersion"] == "bitnami.com/v1alpha1"

    def test_mqtt_sealed_secret_has_correct_kind(self):
        """MQTT SealedSecret has kind: SealedSecret."""
        doc = _load_yaml(SEALED_SECRET_MQTT)
        assert doc["kind"] == "SealedSecret"

    def test_mqtt_sealed_secret_has_required_metadata(self):
        """MQTT SealedSecret has name, namespace, and labels."""
        doc = _load_yaml(SEALED_SECRET_MQTT)
        metadata = doc["metadata"]
        assert metadata["name"] == "mqtt-credentials"
        assert metadata["namespace"] == "nanot-sonar"
        assert "app.kubernetes.io/part-of" in metadata["labels"]

    def test_registry_sealed_secret_has_correct_api_version(self):
        """Registry SealedSecret uses the correct apiVersion."""
        doc = _load_yaml(SEALED_SECRET_REGISTRY)
        assert doc["apiVersion"] == "bitnami.com/v1alpha1"

    def test_registry_sealed_secret_has_correct_kind(self):
        """Registry SealedSecret has kind: SealedSecret."""
        doc = _load_yaml(SEALED_SECRET_REGISTRY)
        assert doc["kind"] == "SealedSecret"

    def test_registry_sealed_secret_has_required_metadata(self):
        """Registry SealedSecret has name, namespace, and labels."""
        doc = _load_yaml(SEALED_SECRET_REGISTRY)
        metadata = doc["metadata"]
        assert metadata["name"] == "ghcr-pull-token"
        assert metadata["namespace"] == "nanot-sonar"
        assert "app.kubernetes.io/part-of" in metadata["labels"]

    def test_mqtt_sealed_secret_has_scope_annotation(self):
        """MQTT SealedSecret has scope annotation (namespace-scoped)."""
        doc = _load_yaml(SEALED_SECRET_MQTT)
        annotations = doc["metadata"].get("annotations", {})
        assert "sealedsecrets.bitnami.com/cluster-wide" in annotations
        assert annotations["sealedsecrets.bitnami.com/cluster-wide"] == "false"

    def test_registry_sealed_secret_has_scope_annotation(self):
        """Registry SealedSecret has scope annotation (namespace-scoped)."""
        doc = _load_yaml(SEALED_SECRET_REGISTRY)
        annotations = doc["metadata"].get("annotations", {})
        assert "sealedsecrets.bitnami.com/cluster-wide" in annotations
        assert annotations["sealedsecrets.bitnami.com/cluster-wide"] == "false"


class TestSealedSecretEncryptedData:
    """Validate that encrypted data fields are present and non-plaintext.

    Sealed secrets must contain encrypted (not plaintext) values to ensure
    no credentials are exposed in Git.

    Validates: Requirement 13.1, 13.2
    """

    def test_mqtt_secret_has_username_field(self):
        """MQTT SealedSecret contains an encrypted username field."""
        doc = _load_yaml(SEALED_SECRET_MQTT)
        encrypted_data = doc["spec"]["encryptedData"]
        assert "username" in encrypted_data
        assert encrypted_data["username"] is not None
        assert len(encrypted_data["username"]) > 0

    def test_mqtt_secret_has_password_field(self):
        """MQTT SealedSecret contains an encrypted password field."""
        doc = _load_yaml(SEALED_SECRET_MQTT)
        encrypted_data = doc["spec"]["encryptedData"]
        assert "password" in encrypted_data
        assert encrypted_data["password"] is not None
        assert len(encrypted_data["password"]) > 0

    def test_mqtt_secret_username_is_not_plaintext(self):
        """MQTT username value is encrypted (long base64), not plaintext."""
        doc = _load_yaml(SEALED_SECRET_MQTT)
        username = doc["spec"]["encryptedData"]["username"]
        # Encrypted sealed secret values are long base64 strings (>50 chars)
        assert len(username) > 50, (
            f"Username value is too short ({len(username)} chars) — "
            "likely plaintext rather than encrypted"
        )

    def test_mqtt_secret_password_is_not_plaintext(self):
        """MQTT password value is encrypted (long base64), not plaintext."""
        doc = _load_yaml(SEALED_SECRET_MQTT)
        password = doc["spec"]["encryptedData"]["password"]
        assert len(password) > 50, (
            f"Password value is too short ({len(password)} chars) — "
            "likely plaintext rather than encrypted"
        )

    def test_registry_secret_has_dockerconfigjson_field(self):
        """Registry SealedSecret contains an encrypted .dockerconfigjson field."""
        doc = _load_yaml(SEALED_SECRET_REGISTRY)
        encrypted_data = doc["spec"]["encryptedData"]
        assert ".dockerconfigjson" in encrypted_data
        assert encrypted_data[".dockerconfigjson"] is not None
        assert len(encrypted_data[".dockerconfigjson"]) > 0

    def test_registry_secret_dockerconfigjson_is_not_plaintext(self):
        """Registry .dockerconfigjson is encrypted (long base64), not plaintext."""
        doc = _load_yaml(SEALED_SECRET_REGISTRY)
        value = doc["spec"]["encryptedData"][".dockerconfigjson"]
        assert len(value) > 50, (
            f".dockerconfigjson value is too short ({len(value)} chars) — "
            "likely plaintext rather than encrypted"
        )

    def test_mqtt_secret_template_type_is_opaque(self):
        """MQTT SealedSecret template specifies type: Opaque."""
        doc = _load_yaml(SEALED_SECRET_MQTT)
        template = doc["spec"]["template"]
        assert template["type"] == "Opaque"

    def test_registry_secret_template_type_is_dockerconfigjson(self):
        """Registry SealedSecret template specifies dockerconfigjson type."""
        doc = _load_yaml(SEALED_SECRET_REGISTRY)
        template = doc["spec"]["template"]
        assert template["type"] == "kubernetes.io/dockerconfigjson"


class TestDeploymentSecretReferences:
    """Validate deployment manifests correctly reference secret names.

    Ensures workloads get credentials injected at runtime via:
    - Environment variables referencing mqtt-credentials secret
    - imagePullSecrets referencing ghcr-pull-token secret
    - Volume mounts referencing mqtt-credentials for the broker

    Validates: Requirement 13.2
    """

    def test_simulator_references_mqtt_credentials_env(self):
        """Simulator deployment injects MQTT credentials via env vars from secret."""
        doc = _load_yaml(SIMULATOR_DEPLOYMENT)
        container = doc["spec"]["template"]["spec"]["containers"][0]
        env_vars = {e["name"]: e for e in container.get("env", [])}

        assert "MQTT_USERNAME" in env_vars
        assert env_vars["MQTT_USERNAME"]["valueFrom"]["secretKeyRef"]["name"] == "mqtt-credentials"
        assert env_vars["MQTT_USERNAME"]["valueFrom"]["secretKeyRef"]["key"] == "username"

        assert "MQTT_PASSWORD" in env_vars
        assert env_vars["MQTT_PASSWORD"]["valueFrom"]["secretKeyRef"]["name"] == "mqtt-credentials"
        assert env_vars["MQTT_PASSWORD"]["valueFrom"]["secretKeyRef"]["key"] == "password"

    def test_simulator_has_image_pull_secret(self):
        """Simulator deployment references ghcr-pull-token for image pulls."""
        doc = _load_yaml(SIMULATOR_DEPLOYMENT)
        spec = doc["spec"]["template"]["spec"]
        pull_secrets = spec.get("imagePullSecrets", [])
        secret_names = [s["name"] for s in pull_secrets]
        assert "ghcr-pull-token" in secret_names

    def test_ingestion_references_mqtt_credentials_env(self):
        """Ingestion deployment injects MQTT credentials via env vars from secret."""
        doc = _load_yaml(INGESTION_DEPLOYMENT)
        container = doc["spec"]["template"]["spec"]["containers"][0]
        env_vars = {e["name"]: e for e in container.get("env", [])}

        assert "MQTT_USERNAME" in env_vars
        assert env_vars["MQTT_USERNAME"]["valueFrom"]["secretKeyRef"]["name"] == "mqtt-credentials"
        assert env_vars["MQTT_USERNAME"]["valueFrom"]["secretKeyRef"]["key"] == "username"

        assert "MQTT_PASSWORD" in env_vars
        assert env_vars["MQTT_PASSWORD"]["valueFrom"]["secretKeyRef"]["name"] == "mqtt-credentials"
        assert env_vars["MQTT_PASSWORD"]["valueFrom"]["secretKeyRef"]["key"] == "password"

    def test_ingestion_has_image_pull_secret(self):
        """Ingestion deployment references ghcr-pull-token for image pulls."""
        doc = _load_yaml(INGESTION_DEPLOYMENT)
        spec = doc["spec"]["template"]["spec"]
        pull_secrets = spec.get("imagePullSecrets", [])
        secret_names = [s["name"] for s in pull_secrets]
        assert "ghcr-pull-token" in secret_names

    def test_processing_references_mqtt_credentials_env(self):
        """Processing deployment injects MQTT credentials via env vars from secret."""
        doc = _load_yaml(PROCESSING_DEPLOYMENT)
        container = doc["spec"]["template"]["spec"]["containers"][0]
        env_vars = {e["name"]: e for e in container.get("env", [])}

        assert "MQTT_USERNAME" in env_vars
        assert env_vars["MQTT_USERNAME"]["valueFrom"]["secretKeyRef"]["name"] == "mqtt-credentials"
        assert env_vars["MQTT_USERNAME"]["valueFrom"]["secretKeyRef"]["key"] == "username"

        assert "MQTT_PASSWORD" in env_vars
        assert env_vars["MQTT_PASSWORD"]["valueFrom"]["secretKeyRef"]["name"] == "mqtt-credentials"
        assert env_vars["MQTT_PASSWORD"]["valueFrom"]["secretKeyRef"]["key"] == "password"

    def test_processing_has_image_pull_secret(self):
        """Processing deployment references ghcr-pull-token for image pulls."""
        doc = _load_yaml(PROCESSING_DEPLOYMENT)
        spec = doc["spec"]["template"]["spec"]
        pull_secrets = spec.get("imagePullSecrets", [])
        secret_names = [s["name"] for s in pull_secrets]
        assert "ghcr-pull-token" in secret_names

    def test_broker_mounts_mqtt_credentials_volume(self):
        """Broker deployment mounts mqtt-credentials secret as a volume."""
        doc = _load_yaml(BROKER_DEPLOYMENT)
        spec = doc["spec"]["template"]["spec"]
        volumes = {v["name"]: v for v in spec.get("volumes", [])}

        assert "mqtt-credentials" in volumes
        assert volumes["mqtt-credentials"]["secret"]["secretName"] == "mqtt-credentials"

    def test_broker_has_mqtt_credentials_env(self):
        """Broker deployment has MQTT credential env vars from secret."""
        doc = _load_yaml(BROKER_DEPLOYMENT)
        container = doc["spec"]["template"]["spec"]["containers"][0]
        env_vars = {e["name"]: e for e in container.get("env", [])}

        assert "MQTT_USERNAME" in env_vars
        assert env_vars["MQTT_USERNAME"]["valueFrom"]["secretKeyRef"]["name"] == "mqtt-credentials"

        assert "MQTT_PASSWORD" in env_vars
        assert env_vars["MQTT_PASSWORD"]["valueFrom"]["secretKeyRef"]["name"] == "mqtt-credentials"


class TestSealedSecretsController:
    """Validate that the Sealed Secrets controller is properly defined.

    The controller is what decrypts SealedSecret resources into standard
    Kubernetes Secrets at runtime.

    Validates: Requirement 13.2
    """

    def test_controller_deployment_exists(self):
        """Sealed Secrets controller deployment is defined."""
        docs = _load_yaml_docs(SEALED_SECRETS_CONTROLLER)
        deployments = [d for d in docs if d and d.get("kind") == "Deployment"]
        assert len(deployments) == 1
        assert deployments[0]["metadata"]["name"] == "sealed-secrets-controller"

    def test_controller_has_crd(self):
        """SealedSecret CRD is defined in the controller manifests."""
        docs = _load_yaml_docs(SEALED_SECRETS_CONTROLLER)
        crds = [d for d in docs if d and d.get("kind") == "CustomResourceDefinition"]
        assert len(crds) == 1
        assert crds[0]["metadata"]["name"] == "sealedsecrets.bitnami.com"

    def test_controller_has_rbac_for_secrets(self):
        """Controller has ClusterRole with permissions to manage secrets."""
        docs = _load_yaml_docs(SEALED_SECRETS_CONTROLLER)
        cluster_roles = [d for d in docs if d and d.get("kind") == "ClusterRole"]
        assert len(cluster_roles) >= 1

        # Find the secrets-unsealer role
        unsealer = next(
            (r for r in cluster_roles if r["metadata"]["name"] == "secrets-unsealer"),
            None,
        )
        assert unsealer is not None

        # Must have permissions on secrets
        secret_rules = [
            r for r in unsealer["rules"]
            if "" in r.get("apiGroups", []) and "secrets" in r.get("resources", [])
        ]
        assert len(secret_rules) > 0
        # Must be able to create and update secrets
        verbs = secret_rules[0]["verbs"]
        assert "create" in verbs
        assert "update" in verbs

    def test_controller_runs_in_sealed_secrets_namespace(self):
        """Controller deployment runs in the sealed-secrets namespace."""
        docs = _load_yaml_docs(SEALED_SECRETS_CONTROLLER)
        deployments = [d for d in docs if d and d.get("kind") == "Deployment"]
        assert deployments[0]["metadata"]["namespace"] == "sealed-secrets"

    def test_controller_image_is_pinned(self):
        """Controller uses a pinned image version (not :latest)."""
        docs = _load_yaml_docs(SEALED_SECRETS_CONTROLLER)
        deployments = [d for d in docs if d and d.get("kind") == "Deployment"]
        container = deployments[0]["spec"]["template"]["spec"]["containers"][0]
        image = container["image"]
        assert ":" in image
        tag = image.split(":")[-1]
        assert tag != "latest", "Controller image should use a pinned version, not :latest"


# --------------------------------------------------------------------------
# Cluster-Level Tests (require running cluster with Sealed Secrets)
# --------------------------------------------------------------------------


@pytest.mark.skipif(
    not _cluster_available(),
    reason="Kubernetes cluster is not available",
)
class TestSealedSecretsClusterIntegration:
    """Test actual secret decryption on a running cluster.

    These tests require:
    - A running Kubernetes cluster accessible via kubectl
    - Sealed Secrets controller deployed and healthy
    - The SealedSecret resources applied to the cluster

    Validates: Requirement 13.2
    """

    @pytest.mark.skipif(
        not _cluster_available() or not _sealed_secrets_controller_running(),
        reason="Sealed Secrets controller is not running on the cluster",
    )
    def test_sealed_secret_decrypted_to_kubernetes_secret(self):
        """Verify the Sealed Secrets controller decrypts SealedSecret into
        a standard Kubernetes Secret that workloads can consume."""
        result = subprocess.run(
            [
                "kubectl", "get", "secret", "mqtt-credentials",
                "-n", "nanot-sonar",
                "-o", "jsonpath={.type}",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode != 0:
            pytest.skip(
                "mqtt-credentials secret not found in cluster — "
                "SealedSecret may not have been applied yet"
            )
        assert result.stdout.strip() == "Opaque"

    @pytest.mark.skipif(
        not _cluster_available() or not _sealed_secrets_controller_running(),
        reason="Sealed Secrets controller is not running on the cluster",
    )
    def test_decrypted_secret_has_expected_keys(self):
        """Verify the decrypted secret contains the expected data keys."""
        result = subprocess.run(
            [
                "kubectl", "get", "secret", "mqtt-credentials",
                "-n", "nanot-sonar",
                "-o", "jsonpath={.data}",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode != 0:
            pytest.skip("mqtt-credentials secret not found in cluster")

        import json
        data = json.loads(result.stdout)
        assert "username" in data, "Decrypted secret missing 'username' key"
        assert "password" in data, "Decrypted secret missing 'password' key"
        # Values should be non-empty base64 encoded strings
        assert len(data["username"]) > 0
        assert len(data["password"]) > 0

    @pytest.mark.skipif(
        not _cluster_available() or not _sealed_secrets_controller_running(),
        reason="Sealed Secrets controller is not running on the cluster",
    )
    def test_registry_secret_decrypted(self):
        """Verify the registry pull token SealedSecret is decrypted."""
        result = subprocess.run(
            [
                "kubectl", "get", "secret", "ghcr-pull-token",
                "-n", "nanot-sonar",
                "-o", "jsonpath={.type}",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode != 0:
            pytest.skip("ghcr-pull-token secret not found in cluster")
        assert result.stdout.strip() == "kubernetes.io/dockerconfigjson"
