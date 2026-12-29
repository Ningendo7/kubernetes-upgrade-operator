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

// event records an Event on the group. The events.k8s.io API rejects an
// Event without an action, so every call names what the controller was
// doing. Tests may leave Recorder unset.
func (r *NodeGroupUpgradeReconciler) event(ng *upgradev1alpha1.NodeGroupUpgrade, eventType, reason, action,
	note string, args ...any) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(ng, nil, eventType, reason, action, note, args...)
}

// updateStatus writes ng's status (see writeStatus) and records an event
// for each transition the write stored. Every write sets the Ready,
// Reconciling and Stalled conditions for the status it writes.
func (r *NodeGroupUpgradeReconciler) updateStatus(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade) error {
	s, reason, message := groupStanding(ng)
	setSummaryConditions(&ng.Status.Conditions, ng.Generation, s, reason, message)
	return writeStatus(ctx, r.Client, ng, &ng.Status, func(previous upgradev1alpha1.NodeGroupUpgradeStatus) {
		r.recordTransitions(ng, previous)
	})
}

// groupStanding says where ng stands, with the reason and message its
// Ready, Reconciling and Stalled conditions give. A failed group, one no
// upgrade owns, one whose provider was only guessed or cannot be upgraded,
// and one halted past its deadline or by a window it cannot use, wait for
// a person; one paused, by hand or with its upgrade, goes on once it is
// unpaused. It reads only status, so every write that changes what it
// says also sets the conditions.
func groupStanding(ng *upgradev1alpha1.NodeGroupUpgrade) (standing, string, string) {
	switch ng.Status.Phase {
	case upgradev1alpha1.NGComplete:
		return standingDone, string(upgradev1alpha1.NGComplete), ng.Status.Message
	case upgradev1alpha1.NGFailed:
		return standingStalled, string(upgradev1alpha1.NGFailed), ng.Status.Message
	case upgradev1alpha1.NGPaused:
		return standingStalled, "ProviderNotImplemented", ng.Status.Message
	case "", upgradev1alpha1.NGPending, upgradev1alpha1.NGDraining, upgradev1alpha1.NGUpgrading,
		upgradev1alpha1.NGVerifying:
	default:
		return standingStalled, unknownPhaseReason, unknownPhaseMessage(string(ng.Status.Phase))
	}
	if c := meta.FindStatusCondition(ng.Status.Conditions, orphanedConditionType); c != nil &&
		c.Status == metav1.ConditionTrue {
		return standingStalled, orphanedConditionType, c.Message
	}
	if c := meta.FindStatusCondition(ng.Status.Conditions, pausedConditionType); c != nil &&
		c.Status == metav1.ConditionTrue {
		if c.Reason == pausedForHeuristic {
			return standingStalled, c.Reason, c.Message
		}
		return standingHeld, pausedConditionType, c.Message
	}
	if c, stalled := haltedForAPerson(ng.Status.Conditions); stalled {
		return standingStalled, c.Reason, c.Message
	}
	reason := string(ng.Status.Phase)
	if reason == "" {
		reason = string(upgradev1alpha1.NGPending)
	}
	return standingWorking, reason, ng.Status.Message
}

// recordTransitions records an event for each transition between previous
// and ng's stored status: the group starting, each stage, each node's
// progress, and the outcome. A clean upgrade then leaves a trail of what
// happened when, not only its failures.
func (r *NodeGroupUpgradeReconciler) recordTransitions(
	ng *upgradev1alpha1.NodeGroupUpgrade,
	previous upgradev1alpha1.NodeGroupUpgradeStatus,
) {
	current := &ng.Status
	starting := previous.Phase == "" || previous.Phase == upgradev1alpha1.NGPending
	if starting && current.Phase == upgradev1alpha1.NGDraining {
		r.event(ng, corev1.EventTypeNormal, "UpgradeStarted", "Upgrade",
			"Upgrading %d nodes to %s", len(ng.Spec.Nodes), ng.Spec.TargetVersion)
	}
	if becameTrue(current.Conditions, previous.Conditions, drainStuckConditionType) {
		cond := meta.FindStatusCondition(current.Conditions, drainStuckConditionType)
		r.event(ng, corev1.EventTypeWarning, "DrainBlocked", "Drain", "%s", cond.Message)
	}
	if current.Stage != previous.Stage && current.Stage != "" {
		r.event(ng, corev1.EventTypeNormal, "StageStarted", "Upgrade", "Started stage %s", current.Stage)
	}
	for _, np := range current.NodeProgress {
		was := ""
		if i := findNodeProgress(previous.NodeProgress, np.Name); i != -1 {
			was = previous.NodeProgress[i].Phase
		}
		if np.Phase != was {
			r.recordNodeTransition(ng, np)
		}
	}
	if current.Phase == previous.Phase {
		return
	}
	switch current.Phase {
	case upgradev1alpha1.NGComplete:
		r.event(ng, corev1.EventTypeNormal, "UpgradeCompleted", "Upgrade",
			"Upgraded %d nodes to %s", len(current.NodeProgress), ng.Spec.TargetVersion)
	case upgradev1alpha1.NGFailed:
		r.event(ng, corev1.EventTypeWarning, "UpgradeFailed", "Upgrade", "%s", current.Message)
	case upgradev1alpha1.NGPaused:
		r.event(ng, corev1.EventTypeWarning, "UpgradePaused", "Upgrade", "%s", current.Message)
	default:
		// The phases between start and outcome repeat for every batch; the
		// node events above already say what each batch did.
	}
}

func (r *NodeGroupUpgradeReconciler) recordNodeTransition(ng *upgradev1alpha1.NodeGroupUpgrade, np upgradev1alpha1.NodeProgress) {
	stage := ""
	if ng.Status.Stage != "" {
		stage = fmt.Sprintf(" (stage %s)", ng.Status.Stage)
	}
	switch np.Phase {
	case progressDraining:
		r.event(ng, corev1.EventTypeNormal, "NodeDraining", "Drain", "Draining node %s%s", np.Name, stage)
	case progressUpgrading:
		r.event(ng, corev1.EventTypeNormal, "NodeUpgrading", "Upgrade", "Upgrading node %s to %s%s",
			np.Name, np.ToVersion, stage)
	case progressUpgraded:
		r.event(ng, corev1.EventTypeNormal, "NodeUpgraded", "Upgrade", "Upgraded node %s to %s%s",
			np.Name, np.ToVersion, stage)
	case progressReady:
		r.event(ng, corev1.EventTypeNormal, "NodeReady", "Verify", "Node %s is healthy at %s%s",
			np.Name, np.ToVersion, stage)
	case progressFailed:
		r.event(ng, corev1.EventTypeWarning, "NodeFailed", "Upgrade", "Node %s failed%s: %s", np.Name, stage, np.Error)
	default:
		// Queued and Drained are steps between these, and joining or
		// leaving the group has its own events (see SyncMembership).
	}
}
