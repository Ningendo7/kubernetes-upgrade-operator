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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

// updateStatus writes ku's status (see writeStatus), records an event for
// each transition the write stored, and publishes the stored phase. Every
// write records the spec generation it was decided from, and the Ready,
// Reconciling and Stalled conditions for the status it writes.
func (r *KubernetesUpgradeReconciler) updateStatus(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) error {
	ku.Status.ObservedGeneration = ku.Generation
	s, reason, message := upgradeStanding(ku)
	setSummaryConditions(&ku.Status.Conditions, ku.Generation, s, reason, message)
	return writeStatus(ctx, r.Client, ku, &ku.Status, func(previous upgradev1alpha1.KubernetesUpgradeStatus) {
		r.recordTransitions(ku, previous)
		publishPhase(ku)
	})
}

// finishPass writes ku's status at the end of a pass that left its Ready,
// Reconciling and Stalled conditions out of date. Those record the spec
// generation they were decided from, so an edit always leaves them out of
// date: without this write, an edit to an upgrade that is waiting, paused
// or finished would never show as taken in, and tools that compare
// observedGeneration with generation would wait on it for ever.
func (r *KubernetesUpgradeReconciler) finishPass(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) error {
	conditions := slices.Clone(ku.Status.Conditions)
	s, reason, message := upgradeStanding(ku)
	if !setSummaryConditions(&conditions, ku.Generation, s, reason, message) {
		return nil
	}
	return client.IgnoreNotFound(r.updateStatus(ctx, ku))
}

// upgradeStanding says where ku stands, with the reason and message its
// Ready, Reconciling and Stalled conditions give. A failed upgrade, one in
// a phase this version does not know, one halted past its deadline or by
// a window it cannot use, and one waiting on a group whose provider was
// only guessed or cannot be upgraded, wait for a person; a paused one, or
// one waiting on a group someone paused, goes on once they unpause it.
func upgradeStanding(ku *upgradev1alpha1.KubernetesUpgrade) (standing, string, string) {
	switch ku.Status.Phase {
	case upgradev1alpha1.PhaseComplete:
		return standingDone, string(upgradev1alpha1.PhaseComplete), ku.Status.Message
	case upgradev1alpha1.PhaseFailed:
		return standingStalled, string(upgradev1alpha1.PhaseFailed), ku.Status.Message
	case "", upgradev1alpha1.PhasePending, upgradev1alpha1.PhaseDiscovering, upgradev1alpha1.PhasePrechecks,
		upgradev1alpha1.PhaseControlPlaneUpgrade, upgradev1alpha1.PhaseWorkersUpgrade, upgradev1alpha1.PhasePostchecks:
	default:
		return standingStalled, unknownPhaseReason, unknownPhaseMessage(string(ku.Status.Phase))
	}
	if ku.Spec.Paused {
		return standingHeld, pausedConditionType, "spec.paused is set"
	}
	if c, stalled := haltedForAPerson(ku.Status.Conditions); stalled {
		return standingStalled, c.Reason, c.Message
	}
	if c := meta.FindStatusCondition(ku.Status.Conditions, groupPausedConditionType); c != nil &&
		c.Status == metav1.ConditionTrue {
		if c.Reason == pausedByUser {
			return standingHeld, groupPausedConditionType, c.Message
		}
		return standingStalled, c.Reason, c.Message
	}
	reason := string(ku.Status.Phase)
	if reason == "" {
		reason = string(upgradev1alpha1.PhasePending)
	}
	return standingWorking, reason, ku.Status.Message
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
	if cond := meta.FindStatusCondition(ku.Status.Conditions, haltedConditionType); cond != nil {
		was := meta.FindStatusCondition(previous.Conditions, haltedConditionType)
		if was == nil || was.Reason != cond.Reason {
			r.event(ku, corev1.EventTypeNormal, "Halted", "Upgrade", "%s", cond.Message)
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

// markBatchHold keeps the upgrade's Halted condition in step with its
// deadline and maintenance window from its prechecks until its last node
// is upgraded, so the upgrade itself says why it is not moving; its groups
// hold their batches themselves (see the NodeGroupUpgrade's whyHalt), and
// the prechecks wait in reconcilePrechecks. In every other phase nothing
// is held, and the condition is removed. These phases poll every few
// seconds, so the condition follows the window as it opens and closes.
func (r *KubernetesUpgradeReconciler) markBatchHold(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) error {
	var reason, why string
	switch ku.Status.Phase {
	case upgradev1alpha1.PhasePrechecks, upgradev1alpha1.PhaseControlPlaneUpgrade,
		upgradev1alpha1.PhaseWorkersUpgrade:
		reason, why, _ = upgrade.BatchHold(&ku.Spec, r.now())
	default:
	}
	var changed bool
	if reason == "" {
		changed = clearStatusMarker(&ku.Status.Conditions, &ku.Status.Message, haltedConditionType)
	} else {
		// The message follows only a change of the condition, since this
		// runs before the markers the node phases keep, such as DrainStuck,
		// which a batch under way can raise while no further one starts;
		// each claiming the message on every pass would write the status
		// on every pass.
		msg := "No new batch of nodes starts, since " + why
		if cond := meta.FindStatusCondition(ku.Status.Conditions, haltedConditionType); cond == nil ||
			cond.Reason != reason || cond.Message != msg {
			changed = setStatusMarker(&ku.Status.Conditions, &ku.Status.Message, haltedConditionType, reason, msg)
		}
	}
	if !changed {
		return nil
	}
	return r.updateStatus(ctx, ku)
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

// mirrorGroupPaused sets GroupPaused on the upgrade, with the reason, while
// one of children it is waiting for is paused, and removes it once none
// is. Such a group stops the upgrade as surely as a failure does, but the
// upgrade stays in its phase, waiting, so without this it would say
// nothing about why it is not moving. A group paused because its upgrade
// is paused is left out: the upgrade's own Paused condition says that.
// Returns whether anything changed.
func mirrorGroupPaused(ku *upgradev1alpha1.KubernetesUpgrade, children ...*upgradev1alpha1.NodeGroupUpgrade) bool {
	for _, child := range children {
		if childComplete(child) {
			continue
		}
		reason, why := groupPausedReason(child)
		if reason != "" {
			return setStatusMarker(&ku.Status.Conditions, &ku.Status.Message, groupPausedConditionType, reason,
				fmt.Sprintf("Group %q is paused, and this upgrade cannot finish until it is resumed or skipped: %s",
					child.Name, why))
		}
	}
	return clearStatusMarker(&ku.Status.Conditions, &ku.Status.Message, groupPausedConditionType)
}

// groupPausedReason returns why child is paused on its own account, as a
// condition reason and a sentence, or "" when it is not.
func groupPausedReason(child *upgradev1alpha1.NodeGroupUpgrade) (string, string) {
	switch {
	case child.Status.Phase == upgradev1alpha1.NGPaused:
		return "ProviderNotImplemented", child.Status.Message
	case !child.Spec.Paused:
		return "", ""
	}
	if explanation, ok := child.Annotations[pausedReasonAnnotation]; ok {
		return pausedForHeuristic, explanation
	}
	return pausedByUser, fmt.Sprintf("spec.paused is set on NodeGroupUpgrade %s, by spec.groupOverrides[].pause or by hand",
		child.Name)
}

// setPausedCondition reflects spec.paused into a status condition without
// ever touching status.phase, so pausing/unpausing never loses track of
// which real phase to resume into.
func setPausedCondition(ku *upgradev1alpha1.KubernetesUpgrade) bool {
	status := metav1.ConditionFalse
	reason := "NotPaused"
	if ku.Spec.Paused {
		status = metav1.ConditionTrue
		reason = pausedByUser
	}
	return meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
		Type:    pausedConditionType,
		Status:  status,
		Reason:  reason,
		Message: "Reflects spec.paused",
	})
}
