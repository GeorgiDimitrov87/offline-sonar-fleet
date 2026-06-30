# NanoT Sonar Fleet

GitOps-managed underwater sonar simulation deployed across edge Kubernetes clusters using Rancher Fleet.

## Quick Start

Prerequisites: A Kubernetes cluster with [Rancher Fleet](https://fleet.rancher.io/) installed.

```bash
kubectl apply -f https://raw.githubusercontent.com/GeorgiDimitrov87/offline-sonar-fleet/main/gitrepos/general/nanot-sonar-gitrepo.yaml
```

Fleet will reconcile and deploy the sonar simulator workload. Check status:

```bash
kubectl get gitrepo -n fleet-local
kubectl get pods -n nanot-sonar
kubectl port-forward -n nanot-sonar svc/sonar-simulator 9090:9090
curl http://localhost:9090/metrics
```

## What It Does

Simulates Forward Looking Sonar (FLS) edge devices that generate telemetry at 10 Hz per device. Each device produces sonar frames with beam intensity data, exposes Prometheus-format metrics, and runs hardened (non-root, read-only filesystem, all capabilities dropped).

The system is deployed via GitOps — Fleet watches this repo and reconciles cluster state automatically on every push.

## Architecture

- **Rancher Fleet** for GitOps multi-cluster deployment
- **Raw Kubernetes manifests** in `fleets/general/nanot-sonar/`
- **GitRepo CR** at `gitrepos/general/nanot-sonar-gitrepo.yaml`
- **Security-hardened** Pod spec (non-root UID 1000, readOnlyRootFilesystem, dropped capabilities)
- **Prometheus metrics** at `/metrics` on port 9090

## License

Apache-2.0
