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

	logf "sigs.k8s.io/controller-runtime/pkg/log"

	ctrl "sigs.k8s.io/controller-runtime"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

func (r *NodeGroupUpgradeReconciler) reconcilePending(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade) (ctrl.Result, error) {
	// Picking a batch would otherwise fail on every pass, with nothing in
	// the group's status to say why.
	if ng.Spec.BatchSize == nil || *ng.Spec.BatchSize <= 0 {
		if err := upgrade.ValidateMaxUnavailable(ng.Spec.MaxUnavailable); err != nil {
			ng.Status.Phase = upgradev1alpha1.NGFailed
			ng.Status.Message = "spec: " + err.Error()
			return ctrl.Result{}, r.updateStatus(ctx, ng)
		}
	}
	// Staging upgrades components and kubelets on the same nodes in turn;
	// a Replace group swaps whole nodes and has no such split.
	var stage upgradev1alpha1.UpgradeStage
	if ng.Spec.Role == upgradev1alpha1.RoleControlPlane && ng.Spec.Strategy == upgradev1alpha1.StrategyInPlace {
		if adapter, ok := r.Adapters.Get(ng.Spec.Provider); ok && provider.StagesControlPlane(adapter) {
			stage = upgradev1alpha1.StageControlPlaneComponents
		}
	}
	// Nodes already at the target are marked finished here, before any
	// batch is picked: otherwise they are cordoned and drained, evicting
	// their workloads, only to be skipped once the upgrade step comes.
	progress, err := r.seedNodeProgress(ctx, ng.Spec.Nodes, ng.Spec.TargetVersion,
		stage == upgradev1alpha1.StageControlPlaneComponents)
	if err != nil {
		return ctrl.Result{}, err
	}
	ng.Status.TotalNodes = int32(len(progress))
	ng.Status.NodeProgress = progress
	ng.Status.UpgradedNodes = 0
	ng.Status.Stage = stage
	ng.Status.WaitingSince = nil
	ng.Status.Phase = upgradev1alpha1.NGDraining
	ng.Status.ObservedGeneration = ng.Generation
	return ctrl.Result{}, r.updateStatus(ctx, ng)
}

// needsReset reports whether a Complete child is stale relative to its own
// spec: seedNodeProgress sets every node's ToVersion uniformly from
// spec.targetVersion at the time a hop starts, so NodeProgress[0].ToVersion
// reflects whichever hop was last completed. A mismatch against the
// current spec.targetVersion means a new hop has begun.
func needsReset(ng *upgradev1alpha1.NodeGroupUpgrade) bool {
	if ng.Status.Phase != upgradev1alpha1.NGComplete {
		return false
	}
	if len(ng.Status.NodeProgress) == 0 {
		return false
	}
	return ng.Status.NodeProgress[0].ToVersion != ng.Spec.TargetVersion
}

// resetForNewHop clears the status of a group that completed an earlier
// hop, so it runs the hop its spec now targets; reset reports that it
// did. A multi-hop KubernetesUpgrade re-patches this same child's spec
// with each new hop's targetVersion, but Server-Side Apply never touches
// .status (a separate subresource) - so a child that completed a
// previous hop is still sitting in status.phase=Complete with that hop's
// stale NodeProgress.
func (r *NodeGroupUpgradeReconciler) resetForNewHop(ctx context.Context,
	ng *upgradev1alpha1.NodeGroupUpgrade) (reset bool, err error) {
	if !needsReset(ng) {
		return false, nil
	}
	logf.FromContext(ctx).Info("group previously completed a different target version, resetting for the new hop",
		"previousTarget", ng.Status.NodeProgress[0].ToVersion, "newTarget", ng.Spec.TargetVersion)
	ng.Status.Phase = ""
	ng.Status.Stage = ""
	ng.Status.WaitingSince = nil
	ng.Status.NodeProgress = nil
	ng.Status.UpgradedNodes = 0
	return true, r.updateStatus(ctx, ng)
}
