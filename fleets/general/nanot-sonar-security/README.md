# NanoT Sonar Security Bundle

This Fleet bundle deploys security infrastructure for the NanoT Sonar Fleet:

- **OPA Gatekeeper** — Admission controller enforcing security policies (fail-closed)
- **Cosign Signature Verification** — Gatekeeper constraint requiring valid Cosign signatures on all images in the nanot-sonar namespace
- **Cosign Gatekeeper Provider** — External data provider that performs Cosign signature verification for Gatekeeper
- **Admission Policies** — Disallow privileged containers, require resource limits, require non-root
- **Sealed Secrets Controller** — Decrypts `SealedSecret` resources into standard Kubernetes Secrets at runtime
- **MQTT Credentials** — Sealed secret containing broker username/password for service authentication
- **Registry Pull Token** — Sealed secret containing ghcr.io credentials for private image pulls

## Cosign Signature Verification

All container images admitted to the `nanot-sonar` namespace must have a valid Cosign signature.
This is enforced by the `K8sCosignVerification` Gatekeeper constraint, which uses the
`cosign-gatekeeper-provider` external data provider to verify signatures at admission time.

**Behavior:**
- Images with valid Cosign signatures are admitted
- Images without signatures (or with invalid signatures) are rejected
- If Gatekeeper is unavailable, all admissions are blocked (webhook `failurePolicy: Fail`)

**Exempt images** (configured in `constraint-cosign-verification.yaml`):
- `registry.k8s.io/**` — Kubernetes system images
- `docker.io/library/**` — Official Docker library images

To configure your signing key, update the `cosignPublicKey` field in
`constraint-cosign-verification.yaml` with your PEM-encoded public key.
For keyless verification (Fulcio/Rekor), leave the field empty.

## Sealed Secrets Overview

Sealed Secrets allows encrypted secrets to be stored safely in Git. Only the controller
running in the cluster holds the private key needed to decrypt them. This satisfies the
GitOps requirement of having all resources in Git without exposing plaintext credentials.

## Initial Setup

Before deploying, you must re-encrypt the placeholder `SealedSecret` resources with your
cluster's actual sealing key:

### 1. Install kubeseal CLI

```bash
# macOS
brew install kubeseal

# Linux
wget https://github.com/bitnami-labs/sealed-secrets/releases/download/v0.27.1/kubeseal-0.27.1-linux-amd64.tar.gz
tar -xzf kubeseal-0.27.1-linux-amd64.tar.gz
sudo install -m 755 kubeseal /usr/local/bin/kubeseal
```

### 2. Deploy the controller first

The controller must be running so you can fetch its public key:

```bash
kubectl apply -f sealed-secrets-controller.yaml
kubectl -n sealed-secrets rollout status deployment/sealed-secrets-controller
```

### 3. Fetch the cluster's public key

```bash
kubeseal --fetch-cert \
  --controller-name=sealed-secrets-controller \
  --controller-namespace=sealed-secrets \
  > pub-cert.pem
```

### 4. Re-encrypt MQTT credentials

```bash
kubectl create secret generic mqtt-credentials \
  --namespace=nanot-sonar \
  --from-literal=username=sonar-service \
  --from-literal=password=YOUR_SECURE_PASSWORD \
  --dry-run=client -o yaml | \
kubeseal --cert pub-cert.pem --format yaml \
  > sealed-secret-mqtt-credentials.yaml
```

### 5. Re-encrypt registry pull token

```bash
kubectl create secret docker-registry ghcr-pull-token \
  --namespace=nanot-sonar \
  --docker-server=ghcr.io \
  --docker-username=YOUR_GITHUB_USERNAME \
  --docker-password=YOUR_GITHUB_PAT \
  --dry-run=client -o yaml | \
kubeseal --cert pub-cert.pem --format yaml \
  > sealed-secret-registry-token.yaml
```

### 6. Commit and push

After re-encrypting, commit the updated sealed secret files. The plaintext
secrets never touch Git — only the encrypted `SealedSecret` manifests are stored.

## Using Secrets in Workloads

Once the controller decrypts `SealedSecret` resources, they become standard
Kubernetes `Secret` objects. Reference them in Deployments:

```yaml
# MQTT credentials as environment variables
env:
- name: MQTT_USERNAME
  valueFrom:
    secretKeyRef:
      name: mqtt-credentials
      key: username
- name: MQTT_PASSWORD
  valueFrom:
    secretKeyRef:
      name: mqtt-credentials
      key: password

# Registry pull token as imagePullSecret
imagePullSecrets:
- name: ghcr-pull-token
```

## Key Rotation

To rotate the controller's sealing key:

```bash
# Label the current key for archival (controller keeps old keys for decryption)
kubectl -n sealed-secrets label secret sealed-secrets-key sealedsecrets.bitnami.com/sealed-secrets-key=active

# Restart the controller to generate a new key
kubectl -n sealed-secrets rollout restart deployment/sealed-secrets-controller

# Re-fetch the new public key and re-seal all secrets
kubeseal --fetch-cert ... > pub-cert.pem
# Re-encrypt each SealedSecret with the new key
```
