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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
// still released, and a node someone else cordoned is not.
func (r *NodeGroupUpgradeReconciler) reconcileDelete(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade) error {
	if !controllerutil.ContainsFinalizer(ng, nodeGroupUpgradeFinalizer) {
		return nil
	}
	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return fmt.Errorf("listing nodes to uncordon: %w", err)
	}
	if adapter, ok := r.adapterFor(ng); ok {
		uc := provider.UpgradeContext{
			Client: r.Client, Log: logf.FromContext(ctx), Group: ng,
			TargetVersion: ng.Spec.TargetVersion, RestConfig: r.RestConfig, APIReader: r.APIReader,
		}
		if err := provider.Abandon(ctx, adapter, uc); err != nil {
			return err
		}
	}
	owner := cordonOwner(ng)
	for i := range nodes.Items {
		node := &nodes.Items[i]
		if node.Annotations[k8sutil.CordonedByAnnotation] != owner {
			continue
		}
		if _, err := k8sutil.UncordonNode(ctx, r.Client, node, owner); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		logf.FromContext(ctx).Info("Uncordoned Node on deletion of its upgrade", "node", node.Name)
	}
	patch := client.MergeFromWithOptions(ng.DeepCopy(), client.MergeFromWithOptimisticLock{})
	controllerutil.RemoveFinalizer(ng, nodeGroupUpgradeFinalizer)
	return r.Patch(ctx, ng, patch)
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
