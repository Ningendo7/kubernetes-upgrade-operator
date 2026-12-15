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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
)

// updateStatus writes ku's status (see writeStatus) and records an event
// for each transition the write stored.
func (r *KubernetesUpgradeReconciler) updateStatus(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) error {
	return writeStatus(ctx, r.Client, ku, &ku.Status, func(previous upgradev1alpha1.KubernetesUpgradeStatus) {
		r.recordTransitions(ku, previous)
	})
}

// recordTransitions records an event for each transition between previous
// and ku's stored status, so a clean upgrade leaves a trail of what
// happened when, not only its failures.
func (r *KubernetesUpgradeReconciler) recordTransitions(
	ku *upgradev1alpha1.KubernetesUpgrade,
	previous upgradev1alpha1.KubernetesUpgradeStatus,
) {
	target := hopTarget(ku)
	if cond := meta.FindStatusCondition(ku.Status.Conditions, waitingConditionType); cond != nil &&
		cond.Status == metav1.ConditionTrue {
		// Again whenever the reason changes, such as from queued behind a
		// running upgrade to held back by one that failed.
		was := meta.FindStatusCondition(previous.Conditions, waitingConditionType)
		if was == nil || was.Status != metav1.ConditionTrue || was.Reason != cond.Reason {
			r.event(ku, corev1.EventTypeNormal, "Waiting", "Upgrade", "%s", cond.Message)
		}
	}
	if becameTrue(ku.Status.Conditions, previous.Conditions, drainStuckConditionType) {
		cond := meta.FindStatusCondition(ku.Status.Conditions, drainStuckConditionType)
		r.event(ku, corev1.EventTypeWarning, "DrainBlocked", "Drain", "%s", cond.Message)
	}
	if preflightPassed(ku.Status) && !preflightPassed(previous) {
		cond := meta.FindStatusCondition(ku.Status.Conditions, preflightConditionType)
		r.event(ku, corev1.EventTypeNormal, "PreflightPassed", "Preflight",
			"%s, for %s", cond.Message, target)
	}
	if becameTrue(ku.Status.Conditions, previous.Conditions, etcdSnapshotConditionType) {
		cond := meta.FindStatusCondition(ku.Status.Conditions, etcdSnapshotConditionType)
		r.event(ku, corev1.EventTypeNormal, "EtcdSnapshotTaken", "EtcdSnapshot", "%s, before %s", cond.Message, target)
	}
	if ku.Status.Phase == previous.Phase {
		return
	}
	switch ku.Status.Phase {
	case upgradev1alpha1.PhaseDiscovering:
		if n := len(ku.Status.StepPlan); n > 0 {
			r.event(ku, corev1.EventTypeNormal, "Discovering", "Upgrade",
				"Discovering node groups for step %d of %d, to %s", ku.Status.CurrentStepIndex+1, n, target)
			return
		}
		r.event(ku, corev1.EventTypeNormal, "Discovering", "Upgrade",
			"Discovering node groups for an upgrade to %s", ku.Spec.TargetVersion)
	case upgradev1alpha1.PhasePrechecks:
		r.event(ku, corev1.EventTypeNormal, "Prechecks", "Upgrade",
			"Discovered %d node groups; checking every node before upgrading to %s",
			len(ku.Status.DiscoveredGroups), target)
	case upgradev1alpha1.PhaseControlPlaneUpgrade:
		r.event(ku, corev1.EventTypeNormal, "ControlPlaneUpgrade", "Upgrade", "Upgrading the control plane to %s", target)
	case upgradev1alpha1.PhaseWorkersUpgrade:
		r.event(ku, corev1.EventTypeNormal, "WorkersUpgrade", "Upgrade", "Upgrading worker nodes to %s", target)
	case upgradev1alpha1.PhasePostchecks:
		r.event(ku, corev1.EventTypeNormal, "Postchecks", "Upgrade", "Checking cluster health at %s", target)
	case upgradev1alpha1.PhaseComplete:
		r.event(ku, corev1.EventTypeNormal, "UpgradeCompleted", "Upgrade", "%s", ku.Status.Message)
	case upgradev1alpha1.PhaseFailed:
		r.event(ku, corev1.EventTypeWarning, "UpgradeFailed", "Upgrade", "%s", ku.Status.Message)
	case upgradev1alpha1.PhasePaused:
		r.event(ku, corev1.EventTypeWarning, "UpgradePaused", "Upgrade", "%s", ku.Status.Message)
	default:
		// Pending is where an upgrade starts, never a transition.
	}
}

// hopTarget is the version the current step upgrades to, or the final
// target before the step plan is computed.
func hopTarget(ku *upgradev1alpha1.KubernetesUpgrade) string {
	if i := int(ku.Status.CurrentStepIndex); i < len(ku.Status.StepPlan) {
		return ku.Status.StepPlan[i].ToVersion
	}
	return ku.Spec.TargetVersion
}

func preflightPassed(status upgradev1alpha1.KubernetesUpgradeStatus) bool {
	return meta.IsStatusConditionTrue(status.Conditions, preflightConditionType)
}

// event records an Event on the upgrade. Tests may leave Recorder unset.
func (r *KubernetesUpgradeReconciler) event(ku *upgradev1alpha1.KubernetesUpgrade, eventType, reason, action,
	note string, args ...any) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(ku, nil, eventType, reason, action, note, args...)
}

// setWaitingCondition marks an upgrade that cannot start or continue yet,
// with reason and msg saying why, so kubectl shows why nothing is
// happening. A queued upgrade that has not started shows as Pending.
// Returns whether anything changed.
func setWaitingCondition(ku *upgradev1alpha1.KubernetesUpgrade, reason, msg string) bool {
	changed := setStatusMarker(&ku.Status.Conditions, &ku.Status.Message, waitingConditionType, reason, msg)
	if ku.Status.Phase == "" {
		ku.Status.Phase = upgradev1alpha1.PhasePending
		changed = true
	}
	return changed
}

// clearWaitingCondition removes the waiting marker once the upgrade holds
// the lease. A wait for a node to become Ready is left to the phase that
// set it: clearing it on every pass would restart its timeout.
func clearWaitingCondition(ku *upgradev1alpha1.KubernetesUpgrade) bool {
	if cond := meta.FindStatusCondition(ku.Status.Conditions, waitingConditionType); cond != nil &&
		cond.Reason == nodeNotReadyReason {
		return false
	}
	return clearStatusMarker(&ku.Status.Conditions, &ku.Status.Message, waitingConditionType)
}

// mirrorDrainStuck copies a blocked drain from one of children onto the
// upgrade, so the KubernetesUpgrade itself says why it is not moving
// rather than only its NodeGroupUpgrade, and removes it once no child is
// blocked. Returns whether anything changed.
func mirrorDrainStuck(ku *upgradev1alpha1.KubernetesUpgrade, children ...*upgradev1alpha1.NodeGroupUpgrade) bool {
	for _, child := range children {
		cond := meta.FindStatusCondition(child.Status.Conditions, drainStuckConditionType)
		if cond != nil && cond.Status == metav1.ConditionTrue {
			return setStatusMarker(&ku.Status.Conditions, &ku.Status.Message, drainStuckConditionType, cond.Reason,
				fmt.Sprintf("Group %q: %s", child.Name, cond.Message))
		}
	}
	return clearStatusMarker(&ku.Status.Conditions, &ku.Status.Message, drainStuckConditionType)
}

// setPausedCondition reflects spec.paused into a status condition without
// ever touching status.phase, so pausing/unpausing never loses track of
// which real phase to resume into.
func setPausedCondition(ku *upgradev1alpha1.KubernetesUpgrade) bool {
	status := metav1.ConditionFalse
	reason := "NotPaused"
	if ku.Spec.Paused {
		status = metav1.ConditionTrue
		reason = "UserRequested"
	}
	return meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
		Type:    pausedConditionType,
		Status:  status,
		Reason:  reason,
		Message: "Reflects spec.paused",
	})
}
