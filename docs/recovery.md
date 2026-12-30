# Recovering from a failed upgrade

The operator never rolls an upgrade back and never resumes a failed one. A `KubernetesUpgrade` that failed stays `Failed`, and editing it changes nothing; deleting it and creating it again is how it is retried. This page covers finding what failed, retrying, restoring etcd from the snapshots the operator takes, and what to do when an upgrade is not failed but not moving either.

## Find what failed

```sh
kubectl get ku -o wide
kubectl get kubernetesupgrade <name> -o yaml
kubectl get ngu -o wide -l upgrade.ningendo7.github.io/kubernetesupgrade=<name>
```

`ku` and `ngu` are the short names of `kubernetesupgrades` and `nodegroupupgrades`. A list shows each upgrade's phase and the versions it goes from and to, and each group's role, phase and how many of its nodes are upgraded; `-o wide` adds the message, and for a group its provider and stage.

`status.message` says what failed. A failure before any node changed is also in a condition: `Preflight` names the node and kubeadm's `[ERROR ...]` line, `EtcdSnapshot` each node that could not save etcd. A failure after every node of a hop was upgraded is in `Postchecks`, with the check that did not pass. A failed `NodeGroupUpgrade` names the node in its `status.message`, and `status.nodeProgress[].error` holds each node's reason.

The upgrade Jobs run in `kubernetes-upgrade-operator-executor`, or the namespace set by `EXECUTOR_NAMESPACE`, labelled with their node:

```sh
kubectl -n kubernetes-upgrade-operator-executor get jobs -l upgrade.ningendo7.github.io/node=<node>
kubectl -n kubernetes-upgrade-operator-executor logs job/<job>
```

A failed upgrade, preflight or etcd snapshot Job is kept, with its pod and log, until its upgrade is deleted, so read its log before deleting the upgrade to retry. One that succeeded is deleted 10 minutes after it ends. The reason a Job failed is also in the node's `status.nodeProgress[].error`, as one line.

Before deleting anything, save the upgrade:

```sh
kubectl get kubernetesupgrade <name> -o yaml > upgrade-<name>.yaml
```

Its `status.etcdSnapshots` is the only list of the etcd snapshots it took, and it goes when the upgrade is deleted. The files stay on the nodes.

## Where the cluster was left

| Failed in | State of the cluster |
|---|---|
| `Discovering`, `Prechecks` | No node changed. Preflight may have pulled the target control-plane images, and etcd may have been saved. |
| `ControlPlaneUpgrade`, group stage `ControlPlaneComponents` | The control-plane nodes before the failed one run the new API server, controller manager, scheduler and, if its version changed, etcd. Every kubelet and every worker is unchanged. When `kubeadm upgrade` fails on a node it puts that node's static Pods back itself. |
| `ControlPlaneUpgrade`, group stage `Kubelet` | Every control-plane node runs the new components. The control-plane kubelets before the failed one are new; the workers are unchanged. |
| `WorkersUpgrade` | The control plane is upgraded. The workers before the failed batch are upgraded; the rest are unchanged. |
| `Postchecks` | Every node of the hop runs its target. What did not stay healthy, such as an API server at the old version or an add-on that did not roll out, is in the `Postchecks` condition. |

The control-plane group's stage is its `status.stage`. Each of these states is within the Kubernetes version skew policy, so the cluster keeps working, but finish the upgrade rather than leave it mixed.

A node that failed its check after the upgrade stays cordoned so it can be looked at. A node whose upgrade Job was still running when the upgrade failed stays cordoned until the Job ends.

## Retry

Fix what the failure names first: retrying unchanged meets the same failure. Then delete the upgrade, wait until its node groups are gone too, and create it again from the same manifest:

```sh
kubectl delete kubernetesupgrade <name>
kubectl wait --for=delete nodegroupupgrades -l upgrade.ningendo7.github.io/kubernetesupgrade=<name> --timeout=35m
kubectl apply -f <manifest>
```

Deleting it:

- Uncordons every node its groups cordoned. To keep a broken node out of service, remove the operator's mark from it first, and it stays cordoned: `kubectl annotate node <node> upgrade.ningendo7.github.io/cordoned-by-`.
- Deletes its finished Jobs and those on nodes that are down or gone, and stops its preflight Jobs. An upgrade Job still running on a Ready node is left to finish, since stopping `kubeadm` partway would leave the node worse off. Its node stays cordoned, and its group stays, until it ends, for at most 30 minutes; the new upgrade starts no batch while it runs.
- Releases the lease, so another upgrade may start.
- Removes `status.etcdSnapshots`, but not the snapshot files.

The new upgrade starts over and passes over what is done:

- Preflight runs again on every node still below the target.
- etcd is saved again, unless `spec.safety.skipEtcdSnapshot` is set. The failed upgrade's snapshots are then kept as an earlier upgrade's (see [operating.md](operating.md#how-many-are-kept)).
- A node whose kubelet is already at the target is not cordoned or drained again.
- On a control plane with any kubelet still below the target, every node goes through the components stage again, since a node's kubelet says nothing about its static Pods, and kubeadm leaves the components already at the target as they are. The first node runs `kubeadm upgrade apply` again, which kubeadm allows at the version the cluster already runs, and which writes the cluster configuration again. Then each node whose kubelet is still below the target has its kubelet upgraded.

An upgrade created again once every node runs the target finds nothing to do and completes without running the checks after a hop, so after a `Postchecks` failure, check the cluster yourself once the cause is dealt with. Ask each control-plane node's API server at its own address, since through a load balancer only one of them answers:

```sh
kubectl --server https://<node-address>:6443 get --raw /version
kubectl --server https://<node-address>:6443 get --raw /healthz/etcd
kubectl -n kube-system rollout status daemonset/kube-proxy
kubectl -n kube-system rollout status deployment/coredns
```

To go on without a group, for example a worker pool whose nodes need repair, set `skip: true` for it in `spec.groupOverrides` of the new upgrade. A worker group is never taken to a newer minor version than the control plane, so skipping the control plane holds the workers at its version.

## Restoring etcd from a snapshot

Restore etcd only when etcd itself has lost its data or, for good, its quorum: a majority of members gone or corrupt. A restore is not a way to undo an upgrade. It changes no binary on any node, and it sets everything in the cluster back to the moment of the snapshot: every Deployment, Secret and Lease, and every change since, is lost. A failed `kubeadm upgrade` on its own never needs one, since kubeadm puts back a node's etcd and static Pods when its upgrade fails.

These steps fit the [Kubernetes](https://kubernetes.io/docs/tasks/administer-cluster/configure-upgrade-etcd/#restoring-an-etcd-cluster) and [etcd](https://etcd.io/docs/v3.6/op-guide/recovery/) restore guides to a kubeadm cluster whose etcd runs on the control-plane nodes, and to this operator. Read those too. Practise the restore on a test cluster before you need it.

1. **Pick one snapshot.** Every member must be restored from the same file. Take the newest one from before the problem, from `status.etcdSnapshots` in the saved upgrade. Copy it to every control-plane node, for example to `/var/lib/etcd-restore/snapshot.db`, readable by root only.

2. **Get `etcdutl`.** Use the version of etcd that took the snapshot, or one of the same minor version. The etcd image has it at `/usr/local/bin/etcdutl`. On a containerd node, `ctr` runs it from the image already there:

   ```sh
   ETCD_IMAGE=$(awk '/image:/ {print $2}' /etc/kubernetes/manifests/etcd.yaml)
   etcdutl() {
     ctr -n k8s.io run --rm --mount type=bind,src=/var/lib,dst=/var/lib,options=rbind:rw \
       "$ETCD_IMAGE" etcd-restore /usr/local/bin/etcdutl "$@"
   }
   etcdutl snapshot status /var/lib/etcd-restore/snapshot.db -w table
   ```

   Otherwise take `etcdutl` from the etcd release of that version.

3. **Stop the operator.** The restored data holds this upgrade as it was when the snapshot was taken, in the middle of its run, and a running operator would carry on with it. Note the replica count, then scale to zero:

   ```sh
   kubectl -n kubernetes-upgrade-operator-system get deployment kubernetes-upgrade-operator-controller-manager -o jsonpath='{.spec.replicas}'
   kubectl -n kubernetes-upgrade-operator-system scale deployment kubernetes-upgrade-operator-controller-manager --replicas=0
   ```

4. **Stop every API server, then etcd.** On every control-plane node, move both manifests out of the kubelet's directory, and wait until neither container runs:

   ```sh
   mkdir -p /root/held-manifests
   mv /etc/kubernetes/manifests/kube-apiserver.yaml /etc/kubernetes/manifests/etcd.yaml /root/held-manifests/
   crictl ps --name 'kube-apiserver|etcd'
   ```

5. **Restore every member.** Each node's own values are in its held `etcd.yaml`: `--name`, `--initial-advertise-peer-urls` and `--data-dir` (`/var/lib/etcd` by default). Build `--initial-cluster` from every control-plane node's name and peer URL, and choose a new cluster token. Both are the same on every node. On each node, move the old data aside and restore into its data directory:

   ```sh
   mv /var/lib/etcd /var/lib/etcd.before-restore
   etcdutl snapshot restore /var/lib/etcd-restore/snapshot.db \
     --name <name> --initial-advertise-peer-urls <peer url> \
     --initial-cluster <name1>=<peer url1>,<name2>=<peer url2>,<name3>=<peer url3> \
     --initial-cluster-token <new token> \
     --bump-revision 1000000000 --mark-compacted \
     --data-dir /var/lib/etcd
   ```

   `--bump-revision` and `--mark-compacted` end every watch and make clients drop what they cached, so nothing in the cluster keeps acting on state from after the snapshot.

6. **Start etcd.** On every node, move `etcd.yaml` back into `/etc/kubernetes/manifests`. Once etcd runs on all of them, check the members:

   ```sh
   crictl exec "$(crictl ps -q --name '^etcd$')" etcdctl \
     --endpoints=https://127.0.0.1:2379 --cacert=/etc/kubernetes/pki/etcd/ca.crt \
     --cert=/etc/kubernetes/pki/etcd/healthcheck-client.crt --key=/etc/kubernetes/pki/etcd/healthcheck-client.key \
     member list -w table
   ```

7. **Start the API servers and restart the rest.** On every node, move `kube-apiserver.yaml` back. Delete every Job in the executor namespace: they belong to the upgrade the restore brought back, and none of them should run again. Then restart the controller manager and the scheduler, by moving their manifests out and back, and run `systemctl restart kubelet` on every node, workers included, so none of them acts on state they cached before the restore:

   ```sh
   kubectl -n kubernetes-upgrade-operator-executor delete jobs --all
   ```

8. **Remove the restored upgrade, then start the operator.** With the operator still stopped, mark the restored upgrade for deletion, then scale the operator back to its replica count. Its finalizer uncordons the nodes that upgrade had cordoned, and the deletion completes:

   ```sh
   kubectl delete kubernetesupgrade <name> --wait=false
   kubectl -n kubernetes-upgrade-operator-system scale deployment kubernetes-upgrade-operator-controller-manager --replicas=<count>
   ```

9. **Run the upgrade again.** The restored `kube-system/kubeadm-config` and kubelet configuration are from before the upgrade, while some nodes may already run newer components. [Retry](#retry) the upgrade, so `kubeadm upgrade` writes both again for the target version.

Once the cluster is healthy, remove `/var/lib/etcd.before-restore` and `/var/lib/etcd-restore` from each node.

## Going back to the earlier version

Not supported. kubeadm has no downgrade, and the operator never moves a node to an older version: a target below the cluster's version fails at discovery. The way out of a half-upgraded cluster is forward: fix the cause and [retry](#retry). Restoring etcd does not change any node's version.

## An upgrade that is not moving

An upgrade that waits has not failed, and its conditions say why. Check them on the `KubernetesUpgrade` and on its `NodeGroupUpgrade`s:

| Condition | Meaning | What to do |
|---|---|---|
| `Waiting` | Another upgrade holds the lease that lets one run at a time. | Nothing: it starts when that one ends. |
| `Paused` | `spec.paused` is set. | Set it to `false`. |
| `GroupPaused` | A group is paused, by `spec.groupOverrides[].pause`, or because its provider was only guessed (`HeuristicClassification`). | Unpause it, or confirm the guess with a `strategy` override for the group or the node's `upgrade.ningendo7.github.io/provider-override` annotation. |
| `DrainStuck` | Draining a node has been blocked past the drain timeout, usually by a PodDisruptionBudget or a Pod no controller manages. | See [operating.md](operating.md#keeping-the-api-and-workloads-available-during-an-upgrade). To force it through, set `spec.defaults.forceDrainAfterTimeout: true` on the running upgrade; it applies to the stuck drain at once. |
| `WaitingForControlPlane` | A worker group's next batch waits for a control-plane node to catch up. | Nothing, unless the control plane is stuck too. |
| `Postchecks` (`Unknown`) | After a hop, a check of the upgraded cluster has not passed (`Reason=Unhealthy`, with the check's reason), or has passed and must keep passing for a minute (`Holding`). | Act on the reason. The upgrade fails if the checks have not passed and held within 30 minutes. |
| `Halted` | No further batch starts; the reason says why. On a group: the upgrade or another group failed (`UpgradeFailed`), or the upgrade does not hold the lease (`LeaseNotHeld`). On the upgrade and its groups: the deadline has passed (`DeadlinePassed`), the time is outside the maintenance window (`OutsideMaintenanceWindow`, with when it next opens), or the window names an unknown time zone (`InvalidMaintenanceWindow`). See [operating.md](operating.md#maintenance-windows-and-a-deadline). | Act on the reason. Outside a window, nothing: it goes on when the window opens. Past the deadline, move or remove `spec.deadline`. |
| `SettingsRejected` | An edit to the running upgrade's settings is invalid, so no group got it; the groups keep the settings they had. | Fix the spec as the message says. |
| `Orphaned` | No `KubernetesUpgrade` owns the group, so nothing runs it. | Delete the group. |

A control-plane group whose health check does not pass, such as etcd quorum or an API server not yet serving the new version, shows the reason in its `status.message` while it waits, and fails once `controlPlaneHealthTimeoutSeconds` has passed.
