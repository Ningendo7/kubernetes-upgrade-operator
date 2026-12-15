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
