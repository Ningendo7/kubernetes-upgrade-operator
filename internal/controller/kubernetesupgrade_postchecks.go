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

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

const (
	postchecksConditionType = "Postchecks"
	postcheckPollInterval   = 15 * time.Second
	// DefaultPostcheckHold is how long the checks after each hop must keep
	// passing before the upgrade moves on. Long enough for an API server,
	// etcd member or add-on pod that starts and then crashes to be seen
	// failing.
	DefaultPostcheckHold = time.Minute
	// postcheckTimeout bounds how long the checks after a hop may take to
	// pass and hold. The upgrade holds the lease all the while, so every
	// other upgrade waits with it.
	postcheckTimeout = 30 * time.Minute
)

// reconcilePostchecks waits for the upgrade's nodes to be Ready, every
// group it upgrades to reach the hop's target, and each group's provider
// checks (see provider.Postchecker) to pass and keep passing for
// PostcheckHold before advancing, so one passing look at a flapping
// cluster is not enough.
func (r *KubernetesUpgradeReconciler) reconcilePostchecks(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	hopTarget := ku.Status.StepPlan[ku.Status.CurrentStepIndex].ToVersion
	if wait, err := r.waitForNodesReady(ctx, ku, "after upgrading to "+hopTarget); err != nil || wait {
		r.waits.Clear(postcheckHoldKey(ku))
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
			log.Info("Node group not yet at the hop target, discovering again for the next hop",
				"group", group.Name, "current", current, "target", hopTarget)
			r.waits.Clear(postcheckHoldKey(ku))
			setKUPhase(ku, upgradev1alpha1.PhaseDiscovering)
			return ctrl.Result{}, r.updateStatus(ctx, ku)
		}
	}

	passed, err := r.postchecksPassed(ctx, ku, hopTarget)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !passed {
		return ctrl.Result{RequeueAfter: postcheckPollInterval}, nil
	}
	if ku.Status.Phase == upgradev1alpha1.PhaseFailed {
		return ctrl.Result{}, nil
	}
	r.waits.Clear(postcheckHoldKey(ku))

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

// postchecksPassed reports whether this hop's provider checks have passed
// and kept passing, without a break, for PostcheckHold. The Postchecks
// condition says what they are waiting for. Checks that have not passed
// and held within postcheckTimeout mark the upgrade Failed, written here;
// passed is then true so the caller stops waiting, and sees the Failed
// phase.
func (r *KubernetesUpgradeReconciler) postchecksPassed(ctx context.Context,
	ku *upgradev1alpha1.KubernetesUpgrade, hopTarget string) (bool, error) {
	cond := meta.FindStatusCondition(ku.Status.Conditions, postchecksConditionType)
	if cond == nil {
		// Marks when this hop's checks started, for postcheckTimeout. Every
		// outcome below writes status, so it is stored with the first one.
		meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
			Type:    postchecksConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  checkRunningReason,
			Message: "Checking the cluster at " + hopTarget,
		})
		cond = meta.FindStatusCondition(ku.Status.Conditions, postchecksConditionType)
	}
	waiting := func(reason, msg string) (bool, error) {
		if meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
			Type: postchecksConditionType, Status: metav1.ConditionUnknown, Reason: reason, Message: msg,
		}) {
			logf.FromContext(ctx).Info("Waiting for Postchecks", "reason", reason, "message", msg)
			return false, r.updateStatus(ctx, ku)
		}
		return false, nil
	}

	healthy, why, err := r.postcheckGroups(ctx, ku, hopTarget)
	if err != nil {
		return false, err
	}
	holdKey := postcheckHoldKey(ku)
	if !healthy {
		r.waits.Clear(holdKey)
		if r.waits.Since("postchecks/"+string(ku.UID), cond.LastTransitionTime.Time, r.now()) > postcheckTimeout {
			msg := fmt.Sprintf("the cluster was not healthy at %s within %s: %s", hopTarget, postcheckTimeout, why)
			meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
				Type: postchecksConditionType, Status: metav1.ConditionFalse, Reason: checkFailedReason, Message: msg,
			})
			setKUPhase(ku, upgradev1alpha1.PhaseFailed)
			ku.Status.Message = msg
			return true, r.updateStatus(ctx, ku)
		}
		return waiting("Unhealthy", why)
	}
	if r.waits.SeenFor(holdKey, r.now()) < r.PostcheckHold {
		return waiting("Holding", fmt.Sprintf(
			"The cluster is healthy at %s, and must stay healthy for %s", hopTarget, r.PostcheckHold))
	}
	meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
		Type:    postchecksConditionType,
		Status:  metav1.ConditionTrue,
		Reason:  checkPassedReason,
		Message: fmt.Sprintf("The cluster stayed healthy at %s for %s", hopTarget, r.PostcheckHold),
	})
	return true, nil
}

// postcheckHoldKey names the wait for this upgrade's checks to hold.
func postcheckHoldKey(ku *upgradev1alpha1.KubernetesUpgrade) string {
	return "postcheck-hold/" + string(ku.UID)
}

// postcheckGroups runs each discovered group's provider checks at
// hopTarget, and says which group has not passed and why.
func (r *KubernetesUpgradeReconciler) postcheckGroups(ctx context.Context,
	ku *upgradev1alpha1.KubernetesUpgrade, hopTarget string) (healthy bool, why string, err error) {
	if r.Adapters == nil {
		return true, "", nil
	}
	for _, g := range ku.Status.DiscoveredGroups {
		adapter, ok := r.Adapters.Get(g.Provider)
		if !ok {
			continue
		}
		var child upgradev1alpha1.NodeGroupUpgrade
		if err := r.Get(ctx, client.ObjectKey{Namespace: ku.Namespace, Name: g.ChildRefName}, &child); err != nil {
			return false, "", fmt.Errorf("getting NodeGroupUpgrade %s: %w", g.ChildRefName, err)
		}
		healthy, reason, err := provider.Postcheck(ctx, adapter, provider.UpgradeContext{
			Client:        r.Client,
			Log:           logf.FromContext(ctx).WithValues("nodeGroup", child.Name),
			Group:         &child,
			TargetVersion: hopTarget,
			RestConfig:    r.RestConfig,
			APIReader:     r.APIReader,
		})
		if err != nil {
			return false, "", fmt.Errorf("postchecks of group %q: %w", g.Name, err)
		}
		if !healthy {
			return false, fmt.Sprintf("group %q: %s", g.Name, reason), nil
		}
	}
	return true, "", nil
}
