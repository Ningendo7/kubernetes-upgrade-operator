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

	logf "sigs.k8s.io/controller-runtime/pkg/log"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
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
		reason = pausedByUser
		if explanation, ok := ng.Annotations[pausedReasonAnnotation]; ok {
			reason = pausedForHeuristic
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
		log.V(1).Info("NodeGroupUpgrade has no KubernetesUpgrade, skipping reconciliation")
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
		log.V(1).Info("NodeGroupUpgrade paused, skipping reconciliation")
		// Time spent paused is a human's choice, not a sign of trouble, so
		// it must not count toward a precheck or verification timeout.
		if endWait(ng) {
			return false, r.updateStatus(ctx, ng)
		}
		return false, nil
	}
	if ng.Spec.Hold {
		log.V(1).Info("NodeGroupUpgrade held by its KubernetesUpgrade, waiting")
		return false, nil
	}
	return true, nil
}

// haltBeforeNextBatch reports whether ng must not start another batch,
// keeping its Halted condition in step, and when to look again:
//   - Its upgrade, or another of its groups, has failed (UpgradeFailed). A
//     failure the target version causes, such as a kubelet flag it
//     removed, would otherwise go on to every node of every other group
//     after the upgrade has already been declared failed.
//   - Its upgrade's deadline has passed, or the time is outside its
//     maintenance window (see upgrade.BatchHold).
//   - Its upgrade does not hold the upgrade lease (LeaseNotHeld), which is
//     what keeps two upgrades off the cluster at once. An upgrade that
//     lost it, for example while its reconciles kept failing, may find
//     another one running.
//
// A batch under way is left to finish either way, so its nodes are not
// left drained and cordoned partway.
func (r *NodeGroupUpgradeReconciler) haltBeforeNextBatch(ctx context.Context,
	ng *upgradev1alpha1.NodeGroupUpgrade) (bool, ctrl.Result, error) {
	parent, orphaned, err := r.parentOf(ctx, ng)
	if err != nil || orphaned != "" {
		return true, ctrl.Result{}, err
	}
	reason, why, err := r.whyHalt(ctx, ng, parent)
	if err != nil {
		return true, ctrl.Result{}, err
	}
	if reason == "" {
		if meta.RemoveStatusCondition(&ng.Status.Conditions, haltedConditionType) {
			return false, ctrl.Result{}, r.updateStatus(ctx, ng)
		}
		return false, ctrl.Result{}, nil
	}

	// A failure is final; a lease can be taken back; a window opens. A
	// deadline moves, or a window changes, only by an edit to the upgrade,
	// which wakes the group (see holdChanged).
	result := ctrl.Result{}
	switch reason {
	case "LeaseNotHeld":
		result.RequeueAfter = 30 * time.Second
	case upgrade.OutsideMaintenanceWindowReason:
		if _, _, next := upgrade.BatchHold(&parent.Spec, r.now()); !next.IsZero() {
			result.RequeueAfter = max(next.Sub(r.now()), time.Second)
		}
	}
	if meta.SetStatusCondition(&ng.Status.Conditions, metav1.Condition{
		Type:    haltedConditionType,
		Status:  metav1.ConditionTrue,
		Reason:  reason,
		Message: "No further batch starts, since " + why,
	}) {
		logf.FromContext(ctx).Info("Halted NodeGroupUpgrade before its next batch", "reason", why)
		return true, result, r.updateStatus(ctx, ng)
	}
	return true, result, nil
}

// whyHalt returns the reason and explanation for haltBeforeNextBatch, or
// "" when ng may start its next batch.
func (r *NodeGroupUpgradeReconciler) whyHalt(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade,
	parent *upgradev1alpha1.KubernetesUpgrade) (reason, why string, err error) {
	if parent.Status.Phase == upgradev1alpha1.PhaseFailed {
		return "UpgradeFailed", fmt.Sprintf("KubernetesUpgrade %s failed: %s", parent.Name, parent.Status.Message), nil
	}
	var siblings upgradev1alpha1.NodeGroupUpgradeList
	if err := r.List(ctx, &siblings, client.MatchingLabels{parentLabelKey: parent.Name}); err != nil {
		return "", "", fmt.Errorf("listing the groups of KubernetesUpgrade %q: %w", parent.Name, err)
	}
	for i := range siblings.Items {
		sibling := &siblings.Items[i]
		if sibling.Name != ng.Name && sibling.Status.Phase == upgradev1alpha1.NGFailed &&
			metav1.IsControlledBy(sibling, parent) {
			return "UpgradeFailed", fmt.Sprintf("group %s failed: %s", sibling.Name, sibling.Status.Message), nil
		}
	}
	if reason, why, _ := upgrade.BatchHold(&parent.Spec, r.now()); reason != "" {
		return reason, fmt.Sprintf("%s (KubernetesUpgrade %s)", why, parent.Name), nil
	}

	if r.LeaseNamespace == "" {
		return "", "", nil
	}
	var lease coordinationv1.Lease
	err = r.Get(ctx, client.ObjectKey{Namespace: r.LeaseNamespace, Name: UpgradeLeaseName}, &lease)
	if err != nil && !apierrors.IsNotFound(err) {
		return "", "", fmt.Errorf("reading the upgrade lease: %w", err)
	}
	if id := ptr.Deref(lease.Spec.HolderIdentity, ""); id != leaseHolderID(parent) {
		holder := "no KubernetesUpgrade"
		switch name := leaseHolderName(id); {
		case name == parent.Name:
			holder = "an earlier KubernetesUpgrade named " + name
		case name != "":
			holder = name
		}
		return "LeaseNotHeld", fmt.Sprintf("KubernetesUpgrade %s does not hold the upgrade lease (%s does), "+
			"and only the upgrade holding it may change nodes", parent.Name, holder), nil
	}
	return "", "", nil
}
