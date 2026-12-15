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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

// reconcilePostchecks waits for the upgrade's nodes to be Ready and every
// group it upgrades to reach the hop's target before advancing. It does not require health to be sustained over a window, so
// a briefly flapping node could pass a single check.
func (r *KubernetesUpgradeReconciler) reconcilePostchecks(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	hopTarget := ku.Status.StepPlan[ku.Status.CurrentStepIndex].ToVersion
	if wait, err := r.waitForNodesReady(ctx, ku, "after upgrading to "+hopTarget); err != nil || wait {
		if err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: nodeReadyPollInterval}, nil
	}

	nodes, err := r.listNodesReadOnly(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}

	// A group given an intermediate, clamped target this pass (see
	// reconcileDiscovering/upgrade.NextGroupTarget - a group that started
	// more than one minor behind this hop's target) will have reported
	// NGComplete for THAT intermediate version, not this hop's actual
	// ToVersion. Don't advance past this hop until every discovered group
	// has genuinely caught all the way up to it - loop back to Discovering
	// instead, which will compute each lagging group's next waypoint.
	groups, err := upgrade.DiscoverGroups(nodes.Items, ku.Spec.Scope)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("discovering node groups: %w", err)
	}
	for _, group := range groups {
		// A skipped group stays at the old version on purpose; waiting for
		// it would send the upgrade back through every phase forever.
		if skipped(ku.Spec.GroupOverrides, group.Name) {
			continue
		}
		current, err := upgrade.GroupCurrentVersion(nodes.Items, group)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("determining current version for group %q: %w", group.Name, err)
		}
		// >= rather than strict equality: a group that already finished
		// an earlier hop (or the whole upgrade) on a prior pass can be
		// AHEAD of this hop's target, not just exactly at it - that
		// still counts as satisfied for this hop.
		cmp, err := k8sutil.CompareVersions(current, hopTarget)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("comparing versions for group %q: %w", group.Name, err)
		}
		if cmp < 0 {
			log.Info("group has not yet reached this hops target, continuing",
				"group", group.Name, "current", current, "target", hopTarget)
			setKUPhase(ku, upgradev1alpha1.PhaseDiscovering)
			return ctrl.Result{}, r.updateStatus(ctx, ku)
		}
	}

	now := metav1.Now()
	ku.Status.StepPlan[ku.Status.CurrentStepIndex].CompletedAt = &now

	if int(ku.Status.CurrentStepIndex)+1 < len(ku.Status.StepPlan) {
		ku.Status.CurrentStepIndex++
		setKUPhase(ku, upgradev1alpha1.PhaseDiscovering)
		return ctrl.Result{}, r.updateStatus(ctx, ku)
	}

	setKUPhase(ku, upgradev1alpha1.PhaseComplete)
	ku.Status.Message = fmt.Sprintf("upgraded to %s", ku.Spec.TargetVersion)
	return ctrl.Result{}, r.updateStatus(ctx, ku)
}
