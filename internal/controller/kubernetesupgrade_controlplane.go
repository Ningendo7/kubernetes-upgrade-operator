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
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

func (r *KubernetesUpgradeReconciler) reconcileControlPlaneUpgrade(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	if _, failure, err := r.refreshMembership(ctx, ku); err != nil || failure != "" {
		return r.failOnMembership(ctx, ku, failure, err)
	}

	var child upgradev1alpha1.NodeGroupUpgrade
	key := client.ObjectKey{
		Namespace: ku.Namespace,
		Name:      childName(ku.Name, upgrade.ControlPlaneGroupName),
	}
	if err := r.Get(ctx, key, &child); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("getting control-plane NodeGroupUpgrade: %w", err)
		}
		if nextPhaseAfterPrechecks(ku.Status.DiscoveredGroups) == upgradev1alpha1.PhaseControlPlaneUpgrade {
			// Deleted by hand: refreshMembership recreates it once its
			// nodes pass preflight. Moving on to the workers instead would
			// give them kubelets newer than the API servers not yet
			// upgraded.
			setStatusMarker(&ku.Status.Conditions, &ku.Status.Message, groupRecreatingConditionType, "ChildDeleted",
				recreatingMessage([]string{key.Name}))
			if err := r.updateStatus(ctx, ku); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
		log.Info("no control-plane NodeGroupUpgrade found, skipping to WorkersUpgrade")
		setKUPhase(ku, upgradev1alpha1.PhaseWorkersUpgrade)
		return ctrl.Result{}, r.updateStatus(ctx, ku)
	}
	clearStatusMarker(&ku.Status.Conditions, &ku.Status.Message, groupRecreatingConditionType)

	if err := clearHold(ctx, r.Client, &child); err != nil {
		return ctrl.Result{}, fmt.Errorf("clearing hold on control-plane group: %w", err)
	}

	ku.Status.ControlPlane = upgradev1alpha1.ControlPlaneUpgradeStatus{
		TotalNodes:    child.Status.TotalNodes,
		UpgradedNodes: child.Status.UpgradedNodes,
		CurrentNode:   currentlyUpgradingNode(child.Status.NodeProgress),
		Version:       ku.Status.StepPlan[ku.Status.CurrentStepIndex].ToVersion,
	}

	mirrorDrainStuck(ku, &child)
	mirrorGroupPaused(ku, &child)

	switch {
	case childComplete(&child):
		setKUPhase(ku, upgradev1alpha1.PhaseWorkersUpgrade)
		return ctrl.Result{}, r.updateStatus(ctx, ku)
	case child.Status.Phase == upgradev1alpha1.NGFailed:
		setKUPhase(ku, upgradev1alpha1.PhaseFailed)
		ku.Status.Message = fmt.Sprintf("control-plane upgrade failed: %s", child.Status.Message)
		return ctrl.Result{}, r.updateStatus(ctx, ku)
	default:
		if err := r.updateStatus(ctx, ku); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
}

// deletedChildren names the NodeGroupUpgrades of the upgrade's discovered
// groups that do not exist. Only deleting one by hand does that: a group
// whose nodes all leave keeps its NodeGroupUpgrade. refreshMembership
// recreates each once its nodes pass preflight, and until then the phase
// must wait for it rather than finish without it.
func deletedChildren(ku *upgradev1alpha1.KubernetesUpgrade, children []upgradev1alpha1.NodeGroupUpgrade) []string {
	var missing []string
	for _, d := range ku.Status.DiscoveredGroups {
		if d.ChildRefName == "" {
			continue
		}
		if !slices.ContainsFunc(children, func(c upgradev1alpha1.NodeGroupUpgrade) bool { return c.Name == d.ChildRefName }) {
			missing = append(missing, d.ChildRefName)
		}
	}
	return missing
}

func recreatingMessage(names []string) string {
	return fmt.Sprintf("NodeGroupUpgrade %s was deleted; it is recreated once its nodes pass preflight",
		strings.Join(names, ", "))
}

// failOnMembership returns err to be retried, or fails the upgrade with
// failure: a node that joined would refuse it, which is the same verdict
// a preflight failure gives at Prechecks.
func (r *KubernetesUpgradeReconciler) failOnMembership(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade,
	failure string, err error) (ctrl.Result, error) {
	if err != nil {
		return ctrl.Result{}, err
	}
	setKUPhase(ku, upgradev1alpha1.PhaseFailed)
	ku.Status.Message = failure
	return ctrl.Result{}, r.updateStatus(ctx, ku)
}

func currentlyUpgradingNode(progress []upgradev1alpha1.NodeProgress) string {
	for _, np := range progress {
		if np.CompletedAt == nil {
			return np.Name
		}
	}
	return ""
}

// clearHold clears spec.hold on a child NodeGroupUpgrade if currently set,
// allowing the NodeGroupUpgrade controller to begin/continue processing it.
// This is the mechanism the parent uses to sequence "control-plane
// completes before workers start."
func clearHold(ctx context.Context, c client.Client, child *upgradev1alpha1.NodeGroupUpgrade) error {
	if !child.Spec.Hold {
		return nil
	}
	patch := client.MergeFrom(child.DeepCopy())
	child.Spec.Hold = false
	return c.Patch(ctx, child, patch)
}
