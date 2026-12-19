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
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
)

// reconcileWorkersUpgrade clears Hold on every worker group up front, so
// they proceed in parallel (not one at a time) - that's the whole point of
// giving each group its own NodeGroupUpgrade/controller.
func (r *KubernetesUpgradeReconciler) reconcileWorkersUpgrade(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	membershipChanged, failure, err := r.refreshMembership(ctx, ku)
	if err != nil || failure != "" {
		return r.failOnMembership(ctx, ku, failure, err)
	}

	var children upgradev1alpha1.NodeGroupUpgradeList
	if err := r.List(
		ctx,
		&children,
		client.InNamespace(ku.Namespace),
		client.MatchingLabels{parentLabelKey: ku.Name},
	); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing NodeGroupUpgrade children: %w", err)
	}

	var workers []*upgradev1alpha1.NodeGroupUpgrade
	for i := range children.Items {
		if children.Items[i].Spec.Role == upgradev1alpha1.RoleWorker {
			workers = append(workers, &children.Items[i])
		}
	}
	stuckChanged := mirrorDrainStuck(ku, workers...)
	all := make([]*upgradev1alpha1.NodeGroupUpgrade, 0, len(children.Items))
	for i := range children.Items {
		all = append(all, &children.Items[i])
	}
	pausedChanged := mirrorGroupPaused(ku, all...)

	// A group whose NodeGroupUpgrade was deleted by hand is upgraded once
	// it is recreated; finishing without it would leave its nodes behind.
	allComplete := true
	var recreatingChanged bool
	if missing := deletedChildren(ku, children.Items); len(missing) > 0 {
		allComplete = false
		recreatingChanged = setStatusMarker(&ku.Status.Conditions, &ku.Status.Message,
			groupRecreatingConditionType, "ChildDeleted", recreatingMessage(missing))
	} else {
		recreatingChanged = clearStatusMarker(&ku.Status.Conditions, &ku.Status.Message, groupRecreatingConditionType)
	}

	// The control-plane group is watched too: a control-plane node that
	// joins now reopens it, and the upgrade is not done until it is
	// Complete again. Its hold is cleared here as well, for when it was
	// deleted and recreated after the control-plane phase released it.
	for i := range children.Items {
		child := &children.Items[i]
		if err := clearHold(ctx, r.Client, child); err != nil {
			return ctrl.Result{}, fmt.Errorf("clearing hold on group %q: %w", child.Name, err)
		}

		switch {
		case childComplete(child):
			continue
		case child.Status.Phase == upgradev1alpha1.NGFailed && child.Spec.Role == upgradev1alpha1.RoleWorker:
			setKUPhase(ku, upgradev1alpha1.PhaseFailed)
			ku.Status.Message = fmt.Sprintf("Worker group %q failed: %s", child.Name, child.Status.Message)
			return ctrl.Result{}, r.updateStatus(ctx, ku)
		case child.Status.Phase == upgradev1alpha1.NGFailed:
			setKUPhase(ku, upgradev1alpha1.PhaseFailed)
			ku.Status.Message = fmt.Sprintf("control-plane upgrade failed: %s", child.Status.Message)
			return ctrl.Result{}, r.updateStatus(ctx, ku)
		default:
			allComplete = false
		}
	}

	if !allComplete {
		if stuckChanged || pausedChanged || membershipChanged || recreatingChanged {
			if err := r.updateStatus(ctx, ku); err != nil {
				return ctrl.Result{}, err
			}
		}
		log.V(1).Info("Waiting for worker NodeGroupUpgrades to complete")
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	setKUPhase(ku, upgradev1alpha1.PhasePostchecks)
	return ctrl.Result{}, r.updateStatus(ctx, ku)
}
