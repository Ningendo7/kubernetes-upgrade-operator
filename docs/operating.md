# Operating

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

**A node someone already cordoned.** A node cordoned before its turn, for a disk replacement or an investigation, is drained and upgraded like the rest of its group: left at the old version, it would fall behind the control plane. The cordon is not the operator's, so the node stays cordoned afterwards, and its group records a `NodeLeftCordoned` event. The drain still evicts its pods. To keep such a node out of an upgrade, label it, for example `upgrade-hold=true`, and give the upgrade a `spec.scope.nodeSelector` that leaves it out:

```yaml
spec:
  scope:
    nodeSelector:
      matchExpressions:
      - {key: upgrade-hold, operator: DoesNotExist}
```

Upgrade it later with a scope that selects it. An upgrade refuses a target that would leave a node outside its scope further behind the control plane than a kubelet may be.

**The operator itself.** Two manager replicas run, preferably on different nodes; one leads and the other takes the lease within seconds if the leader's node fails. A drain never evicts the leader's own pod. A PodDisruptionBudget (`maxUnavailable: 1`) keeps any drain, the operator's or anyone else's, from evicting both replicas at once. The manager runs at the built-in `system-cluster-critical` priority, so the pods a drain displaces cannot preempt it; `manager.priorityClassName` in the chart changes it. A cluster whose API server limits these priorities to namespaces with a matching ResourceQuota (`limitedResources` in its ResourceQuota admission configuration) needs one in the manager's namespace, as it does for the executor Jobs' `system-node-critical` in theirs.

## Maintenance windows and a deadline

`spec.maintenanceWindow` limits when the nodes are changed, and `spec.deadline` sets a time after which they are not:

```yaml
spec:
  targetVersion: "v1.36.8"
  maintenanceWindow:
    timeZone: Europe/Berlin   # an IANA time zone; UTC if left out
    windows:
    - days: [Sat, Sun]
      start: "01:00"
      durationMinutes: 240
  deadline: "2026-12-21T05:00:00Z"
```

A window opens on each of its days at `start`, in `timeZone`, and stays open for `durationMinutes`, up to a week (10080), so it can run past midnight. The length is elapsed time: on a night the clocks change, the window closes an hour earlier or later by the clock on the wall. Windows may overlap. A batch of nodes starts only while a window is open and before the deadline. Either can be set alone.

Discovery runs at once. The prechecks, including the etcd snapshot, wait with the first batch, so they describe the cluster as it is when nodes start to change and the snapshot is the latest restore point. A batch under way when a window closes or the deadline passes is finished, so no node is left drained or cordoned; leave room in the window for one batch to drain, upgrade and verify. Between batches the nodes run two versions, which the version skew policy allows, and workers wait for the whole control plane as usual.

While held, the upgrade stays in its phase and keeps the lease that lets one upgrade run at a time, so no other starts in the gap. The `Halted` condition on the upgrade and on its groups says why, and when the next window opens, and the upgrade records a `Halted` event. The upgrade goes on by itself when the window opens. Past the deadline it waits for a person: move or remove `spec.deadline`, or delete the upgrade. Edits to either field act at once, on a running upgrade too.

A time zone the operator does not know fails an upgrade before it plans anything. Set on an upgrade already running, it holds every batch, with `Reason=InvalidMaintenanceWindow`, until it is fixed. The operator carries its own copy of the time zone database, so the zones it knows do not depend on the image.

## Scale

An upgrade starts only with node groups of up to 1,000 nodes, and covers up to 256 groups. While it runs, a group may grow to 1,500 nodes, as the cluster autoscaler adds nodes for the pods a drain evicts or a replacement brings new nodes up before the old ones go; past that the upgrade fails. Each group's `NodeGroupUpgrade` holds an entry for every node, and each status write sends the whole object: about 230 KB at 1,000 nodes and 350 KB at 1,500.

Every kubeadm worker is in one group, `workers`. Upgrade a larger pool in parts: label its nodes, for example `upgrade-part=a` and `upgrade-part=b`, and run one upgrade per label, one after the other, each with a `spec.scope.nodeSelector` that matches its label. Label the control-plane nodes for the first part. An upgrade refuses a target that would leave the nodes outside its scope further behind the control plane than a kubelet may be (three minor versions from Kubernetes 1.28), so the parts never get further apart than that.

**The manager's memory.** The leader caches every Node in the cluster, and during an upgrade the executor Jobs and the upgrade's own objects. With 5,000 Nodes it uses about 40 MiB idle and up to about 140 MiB during a 1,000-node upgrade. The objects it keeps are about 40 MiB of that; the rest is garbage the Go runtime has not collected yet, which it collects sooner as the container's limit nears (`MEMORY_LIMIT`). The standby caches nothing until it leads, and uses about 20 MiB. The manager requests 128Mi and is limited to 256Mi. For a larger cluster, or one whose Nodes carry many labels and annotations, raise both: `manager.resources` in the chart.

## Waiting for an upgrade

Each `KubernetesUpgrade` and `NodeGroupUpgrade` has three conditions that say where it stands, the convention that `kubectl wait`, Flux, Config Sync and kpt read:

| Condition | True when |
|---|---|
| `Ready` | The upgrade is `Complete`. While it is not, `Ready` is `False` and its reason says why: the phase, `Paused`, or what it waits for. |
| `Reconciling` | It is under way and goes on by itself, including while it waits for its maintenance window or for another upgrade to finish. |
| `Stalled` | It cannot go on without a person: it `Failed`, its deadline passed, its maintenance window cannot be used, or one of its groups waits on a provider that was only guessed or that the operator cannot upgrade. Also, with reason `UnknownPhase`, when its phase is one this version of the operator does not know, as after rolling the operator back past the release that added the phase. It is then left alone until a version that knows the phase runs again. |

A paused upgrade has neither `Reconciling` nor `Stalled`. `status.observedGeneration` follows each edit once the controller has taken it in, as these tools expect.

```sh
kubectl wait kubernetesupgrade/<name> --for=condition=Ready --timeout=6h
```

A failed upgrade never becomes `Ready`, so the wait above runs to its timeout; `--for=condition=Stalled` waits for that instead. kstatus, which a Flux `Kustomization` with `wait: true` or `healthChecks` uses, reads the upgrade as Current once it is `Ready`, and as Failed once it is `Stalled`. Argo CD needs a health check for the kind, in `argocd-cm`:

```yaml
data:
  resource.customizations.health.upgrade.ningendo7.github.io_KubernetesUpgrade: |
    hs = { status = "Progressing", message = "Waiting for the upgrade to start" }
    if obj.status == nil or obj.status.conditions == nil then
      return hs
    end
    for _, c in ipairs(obj.status.conditions) do
      if c.type == "Stalled" and c.status == "True" then
        return { status = "Degraded", message = c.message }
      end
    end
    for _, c in ipairs(obj.status.conditions) do
      if c.type == "Ready" then
        if c.status == "True" then
          return { status = "Healthy", message = c.message }
        end
        if c.reason == "Paused" or c.reason == "GroupPaused" then
          return { status = "Suspended", message = c.message }
        end
        return { status = "Progressing", message = c.message }
      end
    end
    return hs
```

## Monitoring

The manager serves Prometheus metrics, all named `kuo_*`, on port 8443 over HTTPS. A scraper needs a bearer token whose ServiceAccount may `get` `/metrics`; any other caller is refused with 403. The chart's switches, all off by default:

| Value | What it adds |
|---|---|
| `prometheus.enabled` | A `ServiceMonitor`, for a Prometheus run by prometheus-operator. |
| `prometheus.rules.enabled` | A `PrometheusRule` with the alerts below. Separate from `prometheus.enabled`: scraping is harmless, alerts that can page someone are a decision. |
| `prometheus.labels` | Extra labels on the `ServiceMonitor` and the `PrometheusRule`. kube-prometheus-stack picks up only those matching its selectors, usually `release: <its release name>`. |
| `prometheus.serviceAccount.name`, `.namespace` | Binds the chart's `metrics-reader` ClusterRole to Prometheus's ServiceAccount, so its scrapes are not refused. |
| `grafana.dashboard.enabled` | A dashboard `ConfigMap` labeled `grafana_dashboard: "1"`, which kube-prometheus-stack's Grafana sidecar imports. `grafana.dashboard.namespace` puts it where the sidecar looks, if that is not the release namespace. |
| `certManager.enabled` | A certificate for the metrics endpoint from cert-manager, which the `ServiceMonitor` verifies. Needs cert-manager. |

For a kube-prometheus-stack installed as release `monitoring` in namespace `monitoring`:

```sh
helm upgrade kubernetes-upgrade-operator oci://ghcr.io/ningendo7/charts/kubernetes-upgrade-operator \
  --version <version> --namespace kubernetes-upgrade-operator-system --reuse-values \
  --set prometheus.enabled=true --set prometheus.rules.enabled=true --set grafana.dashboard.enabled=true \
  --set prometheus.labels.release=monitoring \
  --set prometheus.serviceAccount.name=monitoring-kube-prometheus-prometheus \
  --set prometheus.serviceAccount.namespace=monitoring
```

Without `certManager.enabled`, the manager makes its own certificate when it starts. Nothing can verify it, so the `ServiceMonitor` skips verification, and Prometheus sends its ServiceAccount token to whatever answers at the metrics Service. Taking that token would need control of the Service's endpoints or of the node network. With `certManager.enabled`, a self-signed cert-manager Issuer issues the certificate into the Secret `metrics-server-cert`, the manager serves it and picks up its renewals without restarting, and the `ServiceMonitor` trusts only that certificate's CA. With `networkPolicy.enabled`, only namespaces labeled `metrics: enabled` reach the metrics port, so label Prometheus's namespace.

The `ServiceMonitor` sends the token from a file, `bearerTokenFile`, which a Prometheus that sets `arbitraryFSAccessThroughSMs.deny: true` refuses.

| Alert | Severity | Fires when |
|---|---|---|
| `KubernetesUpgradeFailed` | critical | An upgrade has been `Failed` for 2 minutes. It waits for a person; see [recovery.md](recovery.md). |
| `KubernetesUpgradeStalled` | warning | An upgrade has been in one phase for over 2 hours. Tune the threshold to how long your largest pool takes. |
| `UpgradeExecutorJobsFailing` | critical | Executor Jobs of one provider and kind have been failing for 10 minutes. |
| `EtcdQuorumCheckFailing` | critical | The etcd quorum check has failed for 10 minutes, so the control plane is not upgraded. |
| `UpgradeAdapterOperationsErroring` | warning | A provider's calls have been erroring for 15 minutes. |

The rules are [config/prometheus/alerts.yaml](../config/prometheus/alerts.yaml) and the dashboard [config/grafana/dashboard.json](../config/grafana/dashboard.json); the chart ships copies of both. Installed without Helm, uncomment `- ../prometheus` in `config/default/kustomization.yaml` for the `ServiceMonitor` and the rules, which then get the install's namespace and name prefix, and import the dashboard into Grafana. `make test-alerts` runs the rules' unit tests in [test/alerts](../test/alerts).

The manager logs one JSON object per line at info level, for a log pipeline to parse. `--zap-log-level=debug` adds the messages about each pass, such as why a group is waiting, and `--zap-devel` switches to console output at debug level, for reading in a terminal. In the chart, add either to `manager.args`.

## Executor Jobs

The operator checks and upgrades each node with a Job in `kubernetes-upgrade-operator-executor`. Its pod runs privileged on the node, so the namespace's admission policies refuse `kubectl exec`, `attach`, `port-forward` and `debug` on it, for everyone (see [SECURITY.md](../SECURITY.md)). Read what a Job did in its log: `kubectl -n kubernetes-upgrade-operator-executor logs job/<name>`. A failed Job and its log are kept until its upgrade is deleted.

For a shell on a node, use the node itself (SSH, or your provider's console). Deleting the pods policy's binding, the one `kubectl get validatingadmissionpolicybindings` lists with a name ending in `executor-pods-binding`, lifts the refusal until it is restored; `helm upgrade`, or applying `config/executor` again, restores it.

## Upgrading the operator

`helm upgrade` to another release of the operator can run at any time, including while an upgrade is under way. The manager's replicas are replaced one at a time, and the new leader carries on from the upgrade's status, which is kept in the upgrade's objects rather than in the manager. The chart updates the CRDs as well. An executor Job already running keeps the executor image and settings it started with, retries included; nodes that start after the operator is upgraded use the new release's executor. A node's Job does not start while another executor Job on that node has not finished, or a pod of one is still running there, so even a release that named its Jobs differently would wait for the earlier Job rather than start a second upgrade beside it.

## Uninstalling

The operator removes the finalizers on its upgrades, uncordons the nodes it cordoned and releases the upgrade lease. Uninstalled first, it can do none of this: the upgrades could not be deleted and their nodes would stay cordoned. Deleting the executor namespace kills any upgrade Job still running there, partway through kubeadm or a package install on its node. So remove it in this order:

1. Pause every upgrade still running: `kubectl patch kubernetesupgrade <name> --type=merge -p '{"spec":{"paused":true}}'`. No further node is cordoned or upgrade Job started.
2. Wait for the executor Jobs to finish: `kubectl -n kubernetes-upgrade-operator-executor get jobs` until none is still running.
3. Delete every `KubernetesUpgrade`, with its node groups: `kubectl delete kubernetesupgrades --all --cascade=foreground --wait`. The operator uncordons the groups' nodes and releases the lease, and the command returns once all are gone.
4. Uninstall: `helm uninstall kubernetes-upgrade-operator -n kubernetes-upgrade-operator-system`.

Before it deletes anything, `helm uninstall` runs a check, a `pre-delete` hook, that fails while any `KubernetesUpgrade` or `NodeGroupUpgrade` exists or an executor Job is still running. Helm then reports the hook failed and deletes nothing: the operator keeps running, and the release stays, with status `uninstalling`, until `helm uninstall` is run again once nothing is left. The check names what is left in its log: `kubectl -n kubernetes-upgrade-operator-system logs job/kubernetes-upgrade-operator-uninstall-check`. `helm uninstall --no-hooks` skips the check, for a cluster where it cannot run, such as one whose manager image can no longer be pulled.

The CRDs stay, so that uninstalling does not delete anything recorded in them. Delete them by hand once no upgrade is left: `kubectl delete crd kubernetesupgrades.upgrade.ningendo7.github.io nodegroupupgrades.upgrade.ningendo7.github.io`.

Installed without Helm, follow the same order, then delete what was applied. From a checkout, `make undeploy` and `make uninstall` run the same check against the current kubeconfig, `go run ./cmd --check-uninstall`, and delete nothing while it fails; `force=true` skips it. A cluster without the CRDs has no upgrade to leave behind, so there the check looks only for executor Jobs.

## kubeadm patches

kubeadm applies patches (`kubeadm init --patches`, or `patches.directory` in its configuration) only when it is given them. `kubeadm upgrade` writes each node's static Pod manifests and kubelet configuration again from the cluster configuration, so on a node upgraded without its patches, whatever they changed, such as etcd tuning or extra API server flags, is gone.

Set `KUBEADM_PATCHES_DIR` on the manager to the directory the patches are in on the nodes, for example with Helm:

```sh
helm upgrade kubernetes-upgrade-operator oci://ghcr.io/ningendo7/charts/kubernetes-upgrade-operator \
  --version <version> --namespace kubernetes-upgrade-operator-system --reuse-values \
  --set manager.envOverrides.KUBEADM_PATCHES_DIR=/etc/kubernetes/patches
```

The upgrade then passes it as `--patches` to `kubeadm upgrade apply` and `kubeadm upgrade node` on every node that has that directory, and to none on a node without it, which has no patches to keep. The value must be an absolute path; anything else stops the manager at startup.

Preflight refuses a node that has patches in `/etc/kubernetes/patches`, where the kubeadm docs put them, while `KUBEADM_PATCHES_DIR` is unset (`[ERROR KubeadmPatches]`). Only files kubeadm would apply count: those directly in the directory, named after a component it patches, ending in `.json` or `.yaml`. Patches kept elsewhere cannot be found this way, so set `KUBEADM_PATCHES_DIR` for them too. If the files there are not in use, naming `KubeadmPatches` in `KUBEADM_IGNORE_PREFLIGHT_ERRORS` turns the refusal into a warning.

## etcd snapshots

Before the first control-plane node of each hop changes, every control-plane node saves etcd from its own member to `/var/lib/kubernetes-upgrade-operator/etcd-snapshots/<upgrade>-<uid>-<hop target>.db`. `status.etcdSnapshots` lists each one with its node, path, hop target, etcd revision, size and time.

### Copy them off the nodes

The snapshots are only on the control-plane nodes, so a node that is lost takes its snapshot with it, and losing control-plane nodes is when a snapshot is needed most. Each node saves its own, so they last as long as one control-plane node does. To outlast all of them, copy the files to storage outside the cluster, for example with the nodes' backups or with `rsync` from each node. The operator does not copy them anywhere.

### Who can read them

A snapshot holds every Secret in the cluster, as etcd's data directory does. On the node it is readable by root only: etcd writes the file `0600`, and the directory is `0700`. The operator does not encrypt it, since the same disk already holds etcd's data directory and kubeadm's copies of it unencrypted. Secrets the API server encrypts at rest (an `EncryptionConfiguration`) stay encrypted in the snapshot. With a KMS provider their key is not on the node at all; with `aescbc` or `secretbox` it is in the configuration file on the control-plane nodes, beside the snapshot. Keep a copy taken off the node as you would the cluster's Secrets: encrypted where it is stored, and readable by few.

### How many are kept

Each node keeps every snapshot of the current upgrade, one per hop, and the newest two of earlier upgrades. Older ones are removed when the node takes its next snapshot, and not before; to remove them sooner, delete the files. Set `ETCD_SNAPSHOT_KEEP_OTHERS` on the manager to keep a different number of earlier upgrades' snapshots, for example with Helm:

```sh
helm upgrade kubernetes-upgrade-operator oci://ghcr.io/ningendo7/charts/kubernetes-upgrade-operator \
  --version <version> --namespace kubernetes-upgrade-operator-system --reuse-values \
  --set-string manager.envOverrides.ETCD_SNAPSHOT_KEEP_OTHERS=0
```

`0` keeps only the current upgrade's. Anything but a whole number of 0 or more stops the manager at startup. The current upgrade's snapshots are always kept: a problem found days after an upgrade is restored from them.

### Defragmenting etcd

A snapshot is as large as etcd's database file, and the copy `kubeadm upgrade` makes of etcd's data directory is larger still. The database file keeps the space of deleted data until etcd is defragmented, so after many deletions it can be several times the size in use, and an upgrade can be refused for lack of room that defragmenting would free. Compare the two on each member:

```sh
kubectl -n kube-system exec etcd-<node> -- etcdctl \
  --endpoints=https://127.0.0.1:2379 --cacert=/etc/kubernetes/pki/etcd/ca.crt \
  --cert=/etc/kubernetes/pki/etcd/healthcheck-client.crt --key=/etc/kubernetes/pki/etcd/healthcheck-client.key \
  endpoint status -w table
```

When `DB SIZE` is much larger than `IN USE`, run the same command with `defrag` in place of `endpoint status -w table`. A member stops serving reads and writes while it is defragmented, for seconds on a small database and longer on a large one, so do one member at a time, each through its own pod as above, never with `--cluster`, and at a quiet time. The operator never defragments etcd itself.
