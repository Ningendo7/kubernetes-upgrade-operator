/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider/kubeadm"
)

// CacheOptions keeps the manager's cache small enough that its memory does
// not grow with the cluster. The operator spends almost all its life idle,
// and a cached type costs memory and CPU for every object of that type and
// every change to one, whether or not an upgrade is running. Only Nodes
// (read on most reconciles) and the operator's own objects are cached
// cluster-wide; Jobs only in executorNamespace, the one place this
// operator creates them. See ClientOptions for the types read live.
//
// Managed fields are dropped from every cached object. A cached Node keeps
// of its status only what the operator reads: its conditions, addresses
// and nodeInfo. The rest, images, volumes, capacity and allocatable above
// all, is most of a Node's size, and a cache holds every Node in the
// cluster. Writes are unaffected: Node writes are patches, computed
// between two cached copies and sending only what changed, and none
// writes a Node's status. A cached executor Job keeps of its pod template
// only its node and its containers' names (see kubeadm.SlimJob).
func CacheOptions(executorNamespace string) cache.Options {
	return cache.Options{
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Node{}: {Transform: slimNode},
			&batchv1.Job{}: {
				Namespaces: map[string]cache.Config{executorNamespace: {}},
				Transform:  kubeadm.SlimJob,
			},
		},
	}
}

// ClientOptions makes the client read these types from the API server
// instead of a cache:
//   - Pods: caching them means holding every pod in the cluster and
//     processing every pod status change, to answer "which pods are on this
//     node" a few times per node per upgrade. The API server answers that
//     from its own watch cache by field selector (spec.nodeName).
//   - Leases: every node renews its own Lease every 10 seconds, so a Lease
//     cache churns constantly for the one Lease this operator reads.
//   - DaemonSets: read only when a pod of one is not ready after a node's
//     upgrade, and kube-proxy's after each hop.
//   - Deployments: only CoreDNS's is read, after each hop.
func ClientOptions() client.Options {
	return client.Options{Cache: &client.CacheOptions{
		DisableFor: []client.Object{
			&corev1.Pod{}, &coordinationv1.Lease{}, &appsv1.DaemonSet{}, &appsv1.Deployment{},
		},
	}}
}

func slimNode(obj any) (any, error) {
	if node, ok := obj.(*corev1.Node); ok {
		node.ManagedFields = nil
		node.Status = corev1.NodeStatus{
			Conditions: node.Status.Conditions,
			Addresses:  node.Status.Addresses,
			NodeInfo:   node.Status.NodeInfo,
		}
	}
	return obj, nil
}
