# kubernetes-upgrade-operator

A production-focused Kubernetes operator for orchestrating safe, resumable cluster upgrades — across on-prem/bare-metal kubeadm clusters, AWS (EKS-managed node groups and self-managed Auto Scaling Groups), Linode LKE, and any other infrastructure via a generic fallback. One CR, `spec.targetVersion`, is usually all a user needs to provide: the operator discovers the rest from live cluster state.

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
- **Verifying a release:** the release workflow signs both images and the chart with cosign, keyless, and attaches provenance and an SBOM to each image. To check one: `cosign verify ghcr.io/ningendo7/kubernetes-upgrade-operator:v<version> --certificate-identity https://github.com/Ningendo7/kubernetes-upgrade-operator/.github/workflows/release.yml@refs/tags/v<version> --certificate-oidc-issuer https://token.actions.githubusercontent.com`.
- **Settings:** `manager.envOverrides` sets the manager's environment, for example `KUBEADM_IGNORE_PREFLIGHT_ERRORS` or the download mirrors described in SECURITY.md.
- **Without Helm:** each GitHub Release attaches `install.yaml`, the same objects with that release's images, by tag and digest: `kubectl apply -f install.yaml`. From a checkout, `kustomize build config/executor` and `kustomize build config/default` produce them; apply both.

The chart is generated from `config/` by `make helm-generate`, which also reapplies what the chart adds. CI fails when the committed chart differs from a fresh one.

## Provider support

| Provider | Strategy default | Status |
|---|---|---|
| Kubeadm (on-prem / bare-metal) | `InPlace` | Implemented |
| Generic (unrecognized infrastructure) | `InPlace` | Implemented, for clusters set up with kubeadm |
| AWS EKS-managed node group | `Replace` (not overridable) | Interface-conformant, not yet implemented |
| AWS self-managed Auto Scaling Group | `Replace` (overridable to `InPlace`) | Interface-conformant, not yet implemented |
| Linode LKE node pool | `Replace` (not overridable) | Interface-conformant, not yet implemented |

## Keeping the API and workloads available during an upgrade

The operator controls the order and pace of an upgrade. Two things it does not control decide whether clients notice one.

**The load balancer in front of the API servers (kubeadm HA).** When a control-plane node's etcd restarts, its API server keeps accepting requests and answers each one with a timeout for up to a minute, because with stacked etcd it talks only to the etcd on its own node. A client already connected to it, such as the kubelet of a worker, stays connected and keeps failing. If that lasts longer than the node monitor grace period, the worker is marked `NotReady` and its pods are removed from every Service. To prevent this, the load balancer must:

- check each API server's `/readyz` over HTTPS rather than only opening a TCP connection, so a server that cannot reach its etcd is taken out within seconds, and
- close the connections it already holds to a server it takes out, so their clients reconnect to a healthy one.

With HAProxy:

```
backend control-plane
  option httpchk GET /readyz
  http-check expect status 200
  default-server inter 2s fall 2 rise 2 on-marked-down shutdown-sessions
  server cp1 10.0.0.11:6443 check check-ssl verify none
  # ...one line per control-plane node
```

Restart HAProxy after changing this rather than reloading it. A reload leaves the connections already open on the old process, under the old settings. On a three-node lab cluster, a worker went `NotReady` and an application on it was unreachable for up to 12 seconds when connections were left open. With both settings in place, no worker went `NotReady` across the upgrade of all three control-plane nodes.

**The workloads on drained nodes.** A drain respects PodDisruptionBudgets, but a pod that exits the moment it is told to stop can still drop requests for the second or so before every node stops sending it traffic. A short `preStop` sleep closes that gap. Spreading replicas across nodes (`topologySpreadConstraints`) keeps one node going `NotReady` from taking every replica with it. A pod that no controller manages is not evicted, since nothing would recreate it: it holds the drain until you delete it, or until `spec.defaults.evictUnmanagedPods` allows evicting it. Pods using emptyDir volumes are evicted, and that data is lost, as it is whenever a pod moves.

## Development

Standard kubebuilder v4 workflow:

```sh
make manifests generate   # regenerate CRD YAML + deepcopy after editing api/v1alpha1
make test                 # fmt, vet, manifests, generate, then unit + envtest suites
make lint                 # golangci-lint, matches CI
make run                  # run the manager against your current kubeconfig
make helm-generate        # regenerate charts/chart from config/
```

**Releasing.** Pushing a `vX.Y.Z` tag on `main` runs `.github/workflows/release.yml`. It waits for every other check on that commit to pass. It then builds both images for amd64 and arm64, signs and scans them, and publishes the chart as an OCI artifact. `smoke-release.yml` installs the published chart anonymously and upgrades a Kind cluster with it. Only after that does the workflow move `:latest` and create the GitHub Release. GHCR makes a new package private. After the first release's push, make `kubernetes-upgrade-operator`, `kubernetes-upgrade-operator-executor` and `charts/kubernetes-upgrade-operator` public in the packages' settings, then re-run the failed jobs. Between releases, `.github/workflows/weekly.yml` fails when dl.k8s.io has a Kubernetes patch the checksum table does not pin (add it with `hack/update-checksums.sh`), or when the released images have a fixable high or critical vulnerability (a new release rebuilds them).

## Status

This project is under active development. Current progress:

- [x] `KubernetesUpgrade` and `NodeGroupUpgrade` API types
- [x] `pkg/k8sutil` — cordon/uncordon, PDB-aware drain (explicit per-pod state), node readiness/version checks, control-plane health (Node-Ready proxy + real per-node etcd `/healthz` check + a real `etcdctl` quorum check via a dedicated privileged Job)
- [x] `pkg/upgrade` — node discovery/classification (fail-closed on ambiguity), multi-minor step-plan computation, batching, strategy resolution
- [x] `pkg/provider` — adapter interface and registry
- [x] `pkg/provider/kubeadm` and `pkg/provider/generic` real implementations
- [x] `pkg/provider/{awseks,awsasg,linodelke}` stub implementations
- [x] `KubernetesUpgrade` and `NodeGroupUpgrade` controllers (full state machines, wired into `cmd/main.go`)
- [x] Validation without an admission webhook: `targetVersion` format (a release or prerelease version, with or without a leading `v`) and immutability, and the 63-character name limit, are enforced by the CRD schema (CEL). Unreachable targets (any downgrade, or more than 5 minor versions ahead), a malformed `maxUnavailable`, a scope or overrides that leave nothing to upgrade, and workers that would pass a control plane the upgrade leaves out all fail the upgrade before any node is touched, so no cert-manager or webhook availability is needed
- [x] Preflight before any node is touched: on kubeadm, the target `kubeadm`'s own preflight checks run as a dry run on every node below the target, each control-plane node pulls the target control-plane images and checks that its certificates and CAs will not run out, and a node that would refuse the upgrade, cannot pull them or has a certificate about to expire fails it with the node and the reason while every node is still at the old version (see [docs/architecture.md](docs/architecture.md))
- [x] Events for every stored status transition on both resources, so a clean upgrade is traceable with `kubectl events`, not only a failed one
- [x] Nodes already at a group's target are never cordoned or drained
- [x] An upgrade queued behind another shows why it is waiting (`Pending`, a `Waiting` condition naming the active upgrade, and an event), and does not start after an upgrade that failed or was paused mid-way until that one is deleted
- [x] An executor Job deleted mid-upgrade is recreated once its old pod has stopped, instead of failing the upgrade
- [x] A drain blocked past its timeout (typically by a PodDisruptionBudget) is reported on the group and on the `KubernetesUpgrade`, naming the blocking pods
- [x] Leader election survives the control-plane restarts the operator itself causes: the lease is renewed over its own HTTP/1.1 connection, so a renewal stuck on a restarting API server is retried on another (see [docs/architecture.md](docs/architecture.md))
- [x] envtest integration coverage for both controllers, including a full multi-hop upgrade cycle
- [x] Kubeadm executor image source (`images/kubeadm-executor/`) — hardened per [SECURITY.md](SECURITY.md)
- [x] A pinned, version-checksummed table for the kubeadm and kubelet fetches (`pkg/checksums`, see [SECURITY.md](SECURITY.md))
- [x] Release pipeline: both images built for amd64 and arm64, tagged with the release, signed with cosign, with provenance and an SBOM, and scanned; the chart released alongside them selects them by tag, and a release is smoke-tested by a real upgrade before it is advertised
- [x] A release's chart and `install.yaml` selecting both images by tag and digest, so a moved tag cannot change what they run
- [x] End-to-end testing against real multi-control-plane kubeadm clusters (InPlace worker upgrades, control-plane upgrades with real etcd quorum via both the apiserver-proxy and real-`etcdctl` checks, multi-minor-hop upgrades, patch-only upgrades, and failure injection: etcd member loss, operator crashes, node reboots and permanent node loss mid-upgrade; preflight refusals and unpinned targets stopped before any node changed; two upgrades at once, with the active one deleted mid-preflight)
- [x] Nodes joining or leaving mid-upgrade: a joined worker or control-plane node is upgraded in the same run (or left alone if already at the target), a node in a new group gets its own group, and a node deleted mid-batch is dropped so the rest still finish. Workers never move past a control-plane node that joined behind (see [docs/architecture.md](docs/architecture.md))
- [x] Prometheus metrics beyond controller-runtime's reconcile metrics, all prefixed `kuo_`: phase and phase start time, nodes per group phase, adapter operations and their duration, executor Jobs, etcd quorum health, upgrade lease acquisition and blocked drains (see [pkg/observability/metrics.go](pkg/observability/metrics.go))
- [ ] Grafana dashboard
- [x] `make lint` runs clean (also enforced in CI — see `.github/workflows/lint.yml`)
