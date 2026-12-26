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
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
)

// reconcileDelete lets the group's adapter release what it left behind (see
// provider.Abandoner), uncordons every node this group cordoned, then lets
// the group be deleted. Nodes are found by their CordonedByAnnotation rather than
// from the group's status, so a node that has since left spec.nodes is
// still released, and a node someone else cordoned is not. A node whose
// upgrade the adapter left running stays cordoned, and the group with it,
// until that upgrade ends: workloads scheduled there now would be stopped
// again when its kubelet is replaced.
func (r *NodeGroupUpgradeReconciler) reconcileDelete(ctx context.Context,
	ng *upgradev1alpha1.NodeGroupUpgrade) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(ng, nodeGroupUpgradeFinalizer) {
		return ctrl.Result{}, nil
	}
	log := logf.FromContext(ctx)
	// Read from the cache without copying: it holds every Node in the
	// cluster, and groups are deleted several at a time. Only the few
	// Nodes this group cordoned are written, each from its own copy, as
	// the uncopied ones are the cache's own.
	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes, client.UnsafeDisableDeepCopy); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing nodes to uncordon: %w", err)
	}
	var running []string
	if adapter, ok := r.adapterFor(ng); ok {
		uc := provider.UpgradeContext{
			Client: r.Client, Log: log, Group: ng,
			TargetVersion: ng.Spec.TargetVersion, RestConfig: r.RestConfig, APIReader: r.APIReader,
		}
		var err error
		if running, err = provider.Abandon(ctx, adapter, uc); err != nil {
			return ctrl.Result{}, err
		}
	}
	owner := cordonOwner(ng)
	for i := range nodes.Items {
		cached := &nodes.Items[i]
		if cached.Annotations[k8sutil.CordonedByAnnotation] != owner || slices.Contains(running, cached.Name) {
			continue
		}
		node := cached.DeepCopy()
		if _, err := k8sutil.UncordonNode(ctx, r.Client, node, owner); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return ctrl.Result{}, err
		}
		log.Info("Uncordoned Node on deletion of its upgrade", "node", node.Name)
	}
	if len(running) > 0 {
		log.Info("Keeping Nodes cordoned until the upgrades left running on them end", "nodes", running)
		return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
	}
	patch := client.MergeFromWithOptions(ng.DeepCopy(), client.MergeFromWithOptimisticLock{})
	controllerutil.RemoveFinalizer(ng, nodeGroupUpgradeFinalizer)
	return ctrl.Result{}, r.Patch(ctx, ng, patch)
}

// cordonOwner is the value a group records in k8sutil.CordonedByAnnotation
// on the nodes it cordons.
func cordonOwner(ng *upgradev1alpha1.NodeGroupUpgrade) string {
	return ng.Name
}

// ensureFinalizer adds nodeGroupUpgradeFinalizer to ng; added reports
// that it did, which ends the pass: the patch starts the next one.
func (r *NodeGroupUpgradeReconciler) ensureFinalizer(ctx context.Context,
	ng *upgradev1alpha1.NodeGroupUpgrade) (added bool, err error) {
	if controllerutil.ContainsFinalizer(ng, nodeGroupUpgradeFinalizer) {
		return false, nil
	}
	// A merge patch replaces the whole finalizers list; the lock keeps
	// it from dropping a finalizer added since this copy was read.
	patch := client.MergeFromWithOptions(ng.DeepCopy(), client.MergeFromWithOptimisticLock{})
	controllerutil.AddFinalizer(ng, nodeGroupUpgradeFinalizer)
	return true, r.Patch(ctx, ng, patch)
}
