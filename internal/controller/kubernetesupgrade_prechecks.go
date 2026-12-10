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
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	obs "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/observability"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
)

const (
	upgradeLeaseName = "kubernetes-upgrade-operator-active-upgrade"
	leaseDuration    = 5 * time.Minute
)

func (r *KubernetesUpgradeReconciler) reconcilePrechecks(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	notReady, reason, err := r.notReadyNodeOfUpgrade(ctx, ku)
	if err != nil {
		return ctrl.Result{}, err
	}
	if notReady != "" {
		msg := fmt.Sprintf("waiting for node %s to become Ready before upgrading: %s", notReady, reason)
		if setStatusMarker(&ku.Status.Conditions, &ku.Status.Message, waitingConditionType, "NodeNotReady", msg) {
			log.Info("Waiting for Node to become Ready before proceeding", "node", notReady, "reason", reason)
			if err := r.updateStatus(ctx, ku); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
	}
	if clearStatusMarker(&ku.Status.Conditions, &ku.Status.Message, waitingConditionType) {
		if err := r.updateStatus(ctx, ku); err != nil {
			return ctrl.Result{}, err
		}
	}

	passed, err := r.preflightGroups(ctx, ku)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !passed {
		return ctrl.Result{RequeueAfter: preflightPollInterval}, nil
	}
	if ku.Status.Phase == upgradev1alpha1.PhaseFailed {
		return ctrl.Result{}, nil
	}

	setKUPhase(ku, nextPhaseAfterPrechecks(ku.Status.DiscoveredGroups))
	if err := r.updateStatus(ctx, ku); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// notReadyNodeOfUpgrade returns the first node this upgrade will act on
// that is not Ready, and why, or "". Only the nodes of its groups count: a
// node it leaves alone, outside its scope or in a skipped group, could
// otherwise hold it here for as long as that node stays down.
func (r *KubernetesUpgradeReconciler) notReadyNodeOfUpgrade(ctx context.Context,
	ku *upgradev1alpha1.KubernetesUpgrade) (name, reason string, err error) {
	var names []string
	for _, g := range ku.Status.DiscoveredGroups {
		var child upgradev1alpha1.NodeGroupUpgrade
		if err := r.Get(ctx, client.ObjectKey{Namespace: ku.Namespace, Name: g.ChildRefName}, &child); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return "", "", fmt.Errorf("getting NodeGroupUpgrade %q: %w", g.ChildRefName, err)
		}
		names = append(names, child.Spec.Nodes...)
	}
	slices.Sort(names)
	for _, n := range slices.Compact(names) {
		node, err := k8sutil.GetNode(ctx, r.Client, n)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return "", "", err
		}
		if !k8sutil.IsNodeReady(node) {
			return n, k8sutil.NodeNotReadyReason(node), nil
		}
	}
	return "", "", nil
}

const (
	preflightConditionType = "Preflight"
	preflightPollInterval  = 10 * time.Second
	// preflightTimeout bounds the wait for every group's preflight. It is
	// longer than a kubeadm preflight Job can run (two pods of 10 minutes),
	// so a Job that fails reports its own reason first, and reaching this
	// means checks that could not even start, such as a Job pod that never
	// schedules.
	preflightTimeout = 25 * time.Minute
)

// preflightGroups runs each discovered group's adapter preflight (see
// provider.Preflighter) while every child is still held, so a node that
// would refuse this hop stops the upgrade before any node is touched. It
// returns passed once every group has passed. A failure, or a wait longer
// than preflightTimeout, marks the upgrade Failed, written here; passed is
// then true so the caller stops waiting, and sees the Failed phase.
func (r *KubernetesUpgradeReconciler) preflightGroups(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) (bool, error) {
	if r.Adapters == nil {
		return true, nil
	}
	cond := meta.FindStatusCondition(ku.Status.Conditions, preflightConditionType)
	if cond == nil {
		// Marks when this hop's preflight started, for preflightTimeout.
		meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
			Type:    preflightConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Running",
			Message: "Running preflight checks on every node",
		})
		return false, r.updateStatus(ctx, ku)
	}
	if cond.Status == metav1.ConditionTrue {
		return true, nil
	}

	var waitingOn []string
	checked := false
	for _, g := range ku.Status.DiscoveredGroups {
		done, failure, needed, err := r.preflightGroup(ctx, ku, g)
		if err != nil {
			return false, fmt.Errorf("preflight of group %q: %w", g.Name, err)
		}
		checked = checked || needed
		if failure != "" {
			return true, r.failPreflight(ctx, ku, fmt.Sprintf("preflight failed for group %q: %s", g.Name, failure))
		}
		if !done {
			waitingOn = append(waitingOn, g.Name)
		}
	}
	if len(waitingOn) > 0 {
		if r.waits.Since("preflight/"+string(ku.UID), cond.LastTransitionTime.Time, r.now()) > preflightTimeout {
			return true, r.failPreflight(ctx, ku, fmt.Sprintf(
				"preflight did not finish within %s for groups %v", preflightTimeout, waitingOn))
		}
		logf.FromContext(ctx).Info("Waiting for preflight checks", "groups", waitingOn)
		return false, nil
	}

	passed := metav1.Condition{
		Type:    preflightConditionType,
		Status:  metav1.ConditionTrue,
		Reason:  "Passed",
		Message: "Every node passed its preflight checks",
	}
	if !checked {
		passed.Reason = "NothingToCheck"
		passed.Message = "No node needed preflight checks: every node is already at or past its group's target"
	}
	meta.SetStatusCondition(&ku.Status.Conditions, passed)
	return true, nil
}

// preflightGroup runs the preflight of one discovered group's child.
// needed reports whether the group has any node left to upgrade; a group
// without one is not checked at all.
func (r *KubernetesUpgradeReconciler) preflightGroup(
	ctx context.Context,
	ku *upgradev1alpha1.KubernetesUpgrade,
	g upgradev1alpha1.DiscoveredGroupStatus,
) (done bool, failure string, needed bool, err error) {
	adapter, ok := r.Adapters.Get(g.Provider)
	if !ok {
		// The child fails on its own with a clearer message when it runs.
		return true, "", false, nil
	}
	var child upgradev1alpha1.NodeGroupUpgrade
	if err := r.Get(ctx, client.ObjectKey{Namespace: ku.Namespace, Name: g.ChildRefName}, &child); err != nil {
		return false, "", false, fmt.Errorf("getting NodeGroupUpgrade %s: %w", g.ChildRefName, err)
	}
	needed, err = r.anyNodeBelow(ctx, child.Spec.Nodes, child.Spec.TargetVersion)
	if err != nil || !needed {
		return !needed, "", needed, err
	}
	done, failure, err = provider.Preflight(ctx, adapter, provider.UpgradeContext{
		Client:        r.Client,
		Log:           logf.FromContext(ctx).WithValues("nodeGroup", child.Name),
		Group:         &child,
		TargetVersion: child.Spec.TargetVersion,
		APIReader:     r.APIReader,
	})
	return done, failure, true, err
}

// anyNodeBelow reports whether any existing node in names runs a kubelet
// older than target. A version that cannot be compared counts as older,
// so the node is checked rather than silently passed over.
func (r *KubernetesUpgradeReconciler) anyNodeBelow(ctx context.Context, names []string, target string) (bool, error) {
	for _, name := range names {
		var node corev1.Node
		if err := r.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return false, fmt.Errorf("getting node %q: %w", name, err)
		}
		cmp, err := k8sutil.CompareVersions(node.Status.NodeInfo.KubeletVersion, target)
		if err != nil || cmp < 0 {
			return true, nil //nolint:nilerr // an unreadable version means the node gets checked, not an error
		}
	}
	return false, nil
}

func (r *KubernetesUpgradeReconciler) failPreflight(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade, msg string) error {
	meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
		Type:    preflightConditionType,
		Status:  metav1.ConditionFalse,
		Reason:  "Failed",
		Message: msg,
	})
	setKUPhase(ku, upgradev1alpha1.PhaseFailed)
	ku.Status.Message = msg
	return r.updateStatus(ctx, ku)
}

// nextPhaseAfterPrechecks skips ControlPlaneUpgrade entirely when this
// step has no control-plane group - e.g. a pure EKS/LKE cluster, where
// control-plane nodes aren't visible Node objects at all.
func nextPhaseAfterPrechecks(groups []upgradev1alpha1.DiscoveredGroupStatus) upgradev1alpha1.KubernetesUpgradePhase {
	for _, g := range groups {
		if g.Role == upgradev1alpha1.RoleControlPlane {
			return upgradev1alpha1.PhaseControlPlaneUpgrade
		}
	}
	return upgradev1alpha1.PhaseWorkersUpgrade
}

// acquireLease implements mutual exclusion via a coordination.k8s.io Lease
// in the operator's own namespace (not the KubernetesUpgrade's namespace),
// so upgrades in different namespaces still contend for the same Lease -
// enforcing only one active KubernetesUpgrade cluster-wide at a time. A
// lease not renewed within leaseDuration is treated as abandoned (e.g. its
// holder crashed) and can be reclaimed by another KubernetesUpgrade.
func (r *KubernetesUpgradeReconciler) acquireLease(ctx context.Context, holderID string) (bool, error) {
	now := metav1.NewMicroTime(r.now())

	var lease coordinationv1.Lease
	err := r.Get(ctx, client.ObjectKey{Namespace: r.OperatorNamespace, Name: upgradeLeaseName}, &lease)
	if apierrors.IsNotFound(err) {
		lease = coordinationv1.Lease{
			Name:      upgradeLeaseName,
			Namespace: r.OperatorNamespace,
			Spec: coordinationv1.LeaseSpec{
				HolderIdentity: &holderID,
				RenewTime:      &now,
			},
		}
		if createErr := r.Create(ctx, &lease); createErr != nil {
			if apierrors.IsAlreadyExists(createErr) {
				return false, nil // lost the race to create it
			}
			return false, createErr
		}
		obs.UpgradeLeaseAcquiredTimestampSeconds.SetToCurrentTime()
		return true, nil
	}
	if err != nil {
		return false, err
	}

	held := lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity != ""
	isUs := held && *lease.Spec.HolderIdentity == holderID
	// Stale only once this process has itself seen the lease go unrenewed
	// for leaseDuration: by the renew time alone, a clock running ahead of
	// the one that renewed it would hand an active upgrade's lease to a
	// queued one, and both would run.
	stale := lease.Spec.RenewTime == nil ||
		r.waits.Since("lease/"+ptr.Deref(lease.Spec.HolderIdentity, ""), lease.Spec.RenewTime.Time, now.Time) > leaseDuration

	if held && !isUs && !stale {
		return false, nil // actively held by someone else
	}

	// isUs -> this is a renewal; anything else is a fresh acquire (of a
	// stale or unheld lease), which is the only case the metric should
	// move on, so "how long has this been held" stays meaningful.
	freshAcquire := !isUs

	lease.Spec.HolderIdentity = &holderID
	lease.Spec.RenewTime = &now
	if updateErr := r.Update(ctx, &lease); updateErr != nil {
		if apierrors.IsConflict(updateErr) {
			return false, nil // lost a race to claim/renew; try again next reconcile
		}
		return false, updateErr
	}
	if freshAcquire {
		obs.UpgradeLeaseAcquiredTimestampSeconds.SetToCurrentTime()
	}
	return true, nil
}

// leaseHolder names the upgrade holding the mutual-exclusion lease, or ""
// when that cannot be read; it only feeds a status message.
func (r *KubernetesUpgradeReconciler) leaseHolder(ctx context.Context) string {
	var lease coordinationv1.Lease
	if err := r.Get(ctx, client.ObjectKey{Namespace: r.OperatorNamespace, Name: upgradeLeaseName}, &lease); err != nil {
		return ""
	}
	return ptr.Deref(lease.Spec.HolderIdentity, "")
}

// releaseLease is called when a KubernetesUpgrade reaches a terminal
// phase, so the next upgrade doesn't have to wait out leaseDuration.
func (r *KubernetesUpgradeReconciler) releaseLease(ctx context.Context, holderID string) error {
	var lease coordinationv1.Lease
	err := r.Get(ctx, client.ObjectKey{Namespace: r.OperatorNamespace, Name: upgradeLeaseName}, &lease)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}

	if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != holderID {
		return nil // not ours to release
	}
	return r.Delete(ctx, &lease)
}
