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
