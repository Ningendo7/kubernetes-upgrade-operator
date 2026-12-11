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

	logf "sigs.k8s.io/controller-runtime/pkg/log"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
)

// parentOf returns the KubernetesUpgrade that created the group, or why
// the group has none. Everything that keeps an upgrade safe around its
// groups happens in that KubernetesUpgrade: preflight on every node, the
// lease that keeps two upgrades apart, control plane before workers, and
// the version-skew checks. A group made by hand, or left behind by its
// upgrade, would skip all of it, so it is not run.
//
// The parent label must name the owner too: the watch that wakes a group
// when its upgrade is paused or resumed, and the wait for the control
// plane, find the upgrade and its groups by that label.
func (r *NodeGroupUpgradeReconciler) parentOf(ctx context.Context,
	ng *upgradev1alpha1.NodeGroupUpgrade) (*upgradev1alpha1.KubernetesUpgrade, string, error) {
	ref := metav1.GetControllerOf(ng)
	if ref == nil || ref.Kind != "KubernetesUpgrade" || ref.APIVersion != upgradev1alpha1.GroupVersion.String() {
		return nil, "No KubernetesUpgrade owns this group, and a group runs only as part of one, " +
			"which does the preflight, ordering and version-skew checks first. " +
			"Delete it and create a KubernetesUpgrade instead", nil
	}
	if label := ng.Labels[parentLabelKey]; label != ref.Name {
		return nil, fmt.Sprintf("The group is owned by KubernetesUpgrade %s but its %s label says %q",
			ref.Name, parentLabelKey, label), nil
	}
	var ku upgradev1alpha1.KubernetesUpgrade
	if err := r.Get(ctx, client.ObjectKey{Name: ref.Name}, &ku); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Sprintf("KubernetesUpgrade %s, which owned this group, no longer exists. "+
				"Delete the group to uncordon its nodes", ref.Name), nil
		}
		return nil, "", fmt.Errorf("getting KubernetesUpgrade %q: %w", ref.Name, err)
	}
	if ku.UID != ref.UID {
		return nil, fmt.Sprintf("KubernetesUpgrade %s, which owned this group, was deleted and created again. "+
			"Delete the group to uncordon its nodes", ref.Name), nil
	}
	return &ku, "", nil
}

// setOrphanedCondition sets the Orphaned condition while the group has no
// KubernetesUpgrade, and removes it otherwise, so a group that has one
// carries no condition about it.
func setOrphanedCondition(ng *upgradev1alpha1.NodeGroupUpgrade, orphaned string) bool {
	if orphaned == "" {
		return meta.RemoveStatusCondition(&ng.Status.Conditions, orphanedConditionType)
	}
	return meta.SetStatusCondition(&ng.Status.Conditions, metav1.Condition{
		Type:    orphanedConditionType,
		Status:  metav1.ConditionTrue,
		Reason:  "NoKubernetesUpgrade",
		Message: orphaned,
	})
}

// A group runs on its own once its parent releases its hold, so pausing
// the upgrade has to stop the groups too: otherwise the next node is
// drained and upgraded after someone paused because something looked
// wrong. pausedParent is the paused parent's name, or empty.
func setNGPausedCondition(ng *upgradev1alpha1.NodeGroupUpgrade, pausedParent string) bool {
	status := metav1.ConditionFalse
	reason := "NotPaused"
	message := "reflects spec.paused"
	switch {
	case ng.Spec.Paused:
		status = metav1.ConditionTrue
		reason = "UserRequested"
		if explanation, ok := ng.Annotations[pausedReasonAnnotation]; ok {
			reason = "HeuristicClassification"
			message = explanation
		}
	case pausedParent != "":
		status = metav1.ConditionTrue
		reason = "UpgradePaused"
		message = fmt.Sprintf("KubernetesUpgrade %s is paused", pausedParent)
	}
	return meta.SetStatusCondition(&ng.Status.Conditions, metav1.Condition{
		Type:    pausedConditionType,
		Status:  status,
		Reason:  reason,
		Message: message,
	})
}

// mayRun reports whether ng may act this pass. It may not while no
// KubernetesUpgrade owns it (see parentOf), while it or its upgrade is
// paused, or while its upgrade holds it. It keeps the Orphaned and Paused
// conditions in step, writing them when they change.
func (r *NodeGroupUpgradeReconciler) mayRun(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade) (bool, error) {
	log := logf.FromContext(ctx)
	parent, orphaned, err := r.parentOf(ctx, ng)
	if err != nil {
		return false, err
	}
	if changed := setOrphanedCondition(ng, orphaned); changed {
		if err := r.updateStatus(ctx, ng); err != nil {
			return false, err
		}
	}
	if orphaned != "" {
		log.V(1).Info("group has no KubernetesUpgrade, skipping reconciliation")
		return false, nil
	}

	pausedParent := ""
	if parent.Spec.Paused {
		pausedParent = parent.Name
	}
	if changed := setNGPausedCondition(ng, pausedParent); changed {
		if err := r.updateStatus(ctx, ng); err != nil {
			return false, err
		}
	}
	if ng.Spec.Paused || pausedParent != "" {
		log.V(1).Info("group is paused, skipping reconciliation")
		// Time spent paused is a human's choice, not a sign of trouble, so
		// it must not count toward a precheck or verification timeout.
		if endWait(ng) {
			return false, r.updateStatus(ctx, ng)
		}
		return false, nil
	}
	if ng.Spec.Hold {
		log.V(1).Info("held by parent KubernetesUpgrade, waiting")
		return false, nil
	}
	return true, nil
}
