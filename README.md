# kubernetes-upgrade-operator

A Kubernetes operator that upgrades clusters set up with kubeadm, safely and resumably. You create one resource with `spec.targetVersion`, and the operator discovers the nodes from live cluster state, upgrades the control plane one node at a time behind etcd health checks, then drains and upgrades the workers in batches, one minor version at a time. Adapters for managed node pools (AWS EKS, AWS Auto Scaling Groups, Linode LKE) are planned but not implemented.

## Goals

- **Safety first.** Control-plane nodes are upgraded one at a time with a health gate before proceeding; worker drains are PDB-aware and pause (rather than force-evict) when blocked; a stuck or failed upgrade halts and waits for a human, it never auto-rolls-back.
- **Small, declarative CRs.** You shouldn't have to hand-enumerate every node pool. The operator inspects `Node` objects (`providerID`, well-known labels) to classify nodes into logical groups, infer their provider, and pick a sensible default upgrade strategy — with explicit overrides available when the defaults are wrong for your environment.
- **One operator, two upgrade mechanisms.** `InPlace` (run `kubeadm upgrade` / restart kubelet directly on the host — for bare-metal nodes that can't just be replaced) and `Replace` (cordon/drain/delete, let cloud infrastructure recreate — for managed node pools and immutable instances), dispatched per node group.
- **Idempotent and resumable.** Progress lives in `status`, not in memory — a controller restart or a requeued reconcile picks up exactly where it left off.
- **No hidden multi-minor jumps.** Kubernetes only supports upgrading one minor version at a time. A request to go from, say, `v1.27` to `v1.30` is automatically decomposed into three sequential single-minor hops, applied to the whole fleet one hop at a time (never some nodes on `v1.30` while others sit on `v1.27`).

## Non-goals

- Fully automated rollback of a failed or partial upgrade.
- Replacing your cluster's broader lifecycle tooling (backups, cert rotation, etc.).
- "Best-effort" upgrades that race ahead without health checks — this operator is deliberately conservative.

## Architecture

Two CRDs, two controllers, one provider-adapter interface: a top-level `KubernetesUpgrade` state machine discovers and drives per-group `NodeGroupUpgrade` children, each dispatched to a `pkg/provider.Adapter` implementation based on its discovered provider.

See **[docs/architecture.md](docs/architecture.md)** for the full state machines, the discovery mechanism that keeps the CR small, and the safety mechanics (control-plane sequencing, the etcd health check, drain policy, mutual exclusion). See **[SECURITY.md](SECURITY.md)** for the reasoning behind the executor Job — this operator's single highest-risk operation — including alternatives considered and why they weren't chosen.

## Installing

Install a release of the operator with its Helm chart:

```sh
helm install kubernetes-upgrade-operator oci://ghcr.io/ningendo7/charts/kubernetes-upgrade-operator \
  --version <version> \
  --namespace kubernetes-upgrade-operator-system --create-namespace
```

The chart installs the two CRDs, the manager and its RBAC. It also creates the `kubernetes-upgrade-operator-executor` namespace, where the operator runs the Jobs that check and upgrade nodes. That namespace runs at the `privileged` Pod Security Standard, and the operator may create Jobs only there (see [SECURITY.md](SECURITY.md)). The chart also adds a Role in `kube-system` that lets the operator read the `kubeadm-config` ConfigMap and nothing else there. Uninstalling keeps the CRDs, and with them every upgrade's record.

- **Images:** a release's chart runs that release's images, `ghcr.io/ningendo7/kubernetes-upgrade-operator` and `ghcr.io/ningendo7/kubernetes-upgrade-operator-executor`, both tagged `v<version>` and selected by digest as well, so moving the tag later cannot change what an install runs. `manager.image` sets the manager and `executor.image` the executor. The executor's tag follows the manager's unless set, so both come from one release. Setting either tag drops the release's digests, since that selects another image. The chart in the repository (`./charts/chart`) is version `0.0.0-dev` and defaults both to `latest`.
- **Verifying a release:** both images and the chart are signed with cosign; see [SECURITY.md](SECURITY.md#verifying-a-release).
- **Settings:** `manager.envOverrides` sets the manager's environment, for example `KUBEADM_IGNORE_PREFLIGHT_ERRORS`, `KUBEADM_PATCHES_DIR` for a cluster set up with kubeadm patches (see [docs/operating.md](docs/operating.md#kubeadm-patches)), or the download mirrors described in SECURITY.md.
- **Without Helm:** each GitHub Release attaches `install.yaml`, the same objects with that release's images, by tag and digest: `kubectl apply -f install.yaml`. From a checkout, `kustomize build config/executor` and `kustomize build config/default` produce them; apply both.

## Provider support

| Provider | Strategy default | Status |
|---|---|---|
| Kubeadm (on-prem / bare-metal) | `InPlace` | Implemented |
| Generic (unrecognized infrastructure) | `InPlace` | Implemented, for clusters set up with kubeadm |
| AWS EKS-managed node group | `Replace` (not overridable) | Not yet implemented |
| AWS self-managed Auto Scaling Group | `Replace` (overridable to `InPlace`) | Not yet implemented |
| Linode LKE node pool | `Replace` (not overridable) | Not yet implemented |

## What does not work yet

- AWS EKS, AWS Auto Scaling Groups and Linode LKE. An upgrade that finds a node group of one fails before touching any node, unless that group is skipped or outside `spec.scope`.
- Kubeadm clusters on AWS that run the AWS cloud provider: their nodes look like Auto Scaling Group nodes, so each one needs the `upgrade.k8s-upgrade-operator/provider-override: Kubeadm` annotation.
- etcd that does not run on the control-plane nodes (external etcd): the control-plane upgrade never starts.
- API servers on a port other than 6443, or reached over IPv6.
- Kubelets installed from RPM packages: preflight refuses such a node before any node changes.
- Windows nodes: leave them out with `spec.scope.nodeSelector`.
- Rolling back: a failed upgrade stops and waits for a human. Restoring etcd from the snapshots the operator takes is a manual procedure.
- The chart ships no Prometheus alert rules or Grafana dashboard. Both are in `config/prometheus` and `config/grafana`.
- The API is `v1alpha1` and may change between releases without a migration.

Running upgrades without clients noticing depends partly on the load balancer and the workloads; see [docs/operating.md](docs/operating.md).

## Development

[docs/development.md](docs/development.md) covers how the Helm chart is generated and how releases are made.
