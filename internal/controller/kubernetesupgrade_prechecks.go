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
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

const (
	// UpgradeLeaseName names the Lease that lets one upgrade run at a time.
	UpgradeLeaseName = "kubernetes-upgrade-operator-active-upgrade"
	leaseDuration    = 5 * time.Minute
)

func (r *KubernetesUpgradeReconciler) reconcilePrechecks(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) (ctrl.Result, error) {
	// The checks and the etcd snapshot wait with the first batch, so they
	// describe the cluster as it is when nodes start to change, and the
	// snapshot is the latest restore point. The wait stays short enough to
	// keep renewing the upgrade lease (see markBatchHold for the condition).
	if reason, _, next := upgrade.BatchHold(&ku.Spec, r.now()); reason != "" {
		wait := 30 * time.Second
		if !next.IsZero() {
			wait = min(wait, max(next.Sub(r.now()), time.Second))
		}
		return ctrl.Result{RequeueAfter: wait}, nil
	}
	if wait, err := r.waitForNodesReady(ctx, ku, "before upgrading"); err != nil || wait {
		if err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: nodeReadyPollInterval}, nil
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

	next := nextPhaseAfterPrechecks(ku.Status.DiscoveredGroups)
	if next == upgradev1alpha1.PhaseControlPlaneUpgrade {
		saved, err := r.snapshotEtcd(ctx, ku)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !saved {
			return ctrl.Result{RequeueAfter: etcdSnapshotPollInterval}, nil
		}
		if ku.Status.Phase == upgradev1alpha1.PhaseFailed {
			return ctrl.Result{}, nil
		}
	}

	setKUPhase(ku, next)
	if err := r.updateStatus(ctx, ku); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

const (
	nodeNotReadyReason    = "NodeNotReady"
	nodeReadyPollInterval = 15 * time.Second
	// nodeNotReadyTimeout bounds how long an upgrade waits for one of its
	// nodes to become Ready, before it starts and after each hop. A node
	// down that long needs a human, and the upgrade holds the lease all
	// the while, so every other upgrade would wait with it.
	nodeNotReadyTimeout = 30 * time.Minute
)

// waitForNodesReady reports whether the upgrade must wait because one of
// its nodes is not Ready, keeping the Waiting marker in step and saying
// what the wait is for (before). A wait longer than nodeNotReadyTimeout
// fails the upgrade, naming the node. Both are written here.
func (r *KubernetesUpgradeReconciler) waitForNodesReady(ctx context.Context,
	ku *upgradev1alpha1.KubernetesUpgrade, before string) (bool, error) {
	notReady, reason, err := r.notReadyNodeOfUpgrade(ctx, ku)
	if err != nil {
		return true, err
	}
	if notReady == "" {
		if clearStatusMarker(&ku.Status.Conditions, &ku.Status.Message, waitingConditionType) {
			return false, r.updateStatus(ctx, ku)
		}
		return false, nil
	}

	cond := meta.FindStatusCondition(ku.Status.Conditions, waitingConditionType)
	if cond != nil && cond.Reason == nodeNotReadyReason &&
		r.waits.Since("node-ready/"+string(ku.UID), cond.LastTransitionTime.Time, r.now()) > nodeNotReadyTimeout {
		clearStatusMarker(&ku.Status.Conditions, &ku.Status.Message, waitingConditionType)
		setKUPhase(ku, upgradev1alpha1.PhaseFailed)
		ku.Status.Message = fmt.Sprintf("node %s was not Ready for more than %s %s: %s",
			notReady, nodeNotReadyTimeout, before, reason)
		return true, r.updateStatus(ctx, ku)
	}

	msg := fmt.Sprintf("waiting for node %s to become Ready %s: %s", notReady, before, reason)
	if setStatusMarker(&ku.Status.Conditions, &ku.Status.Message, waitingConditionType, nodeNotReadyReason, msg) {
		logf.FromContext(ctx).Info("Waiting for Node to become Ready", "node", notReady, "reason", reason, "before", before)
		return true, r.updateStatus(ctx, ku)
	}
	return true, nil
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

// Reasons shared by the Preflight, EtcdSnapshot and Postchecks conditions.
const (
	checkRunningReason = "Running"
	checkPassedReason  = "Passed"
	checkFailedReason  = "Failed"
)

const (
	preflightConditionType = "Preflight"
	preflightPollInterval  = 10 * time.Second
	// preflightTimeout bounds the wait for every group's preflight. It is
	// longer than a kubeadm preflight Job can run (two pods of 16 minutes),
	// so a Job that fails reports its own reason first, and reaching this
	// means checks that could not even start, such as a Job pod that never
	// schedules.
	preflightTimeout = 35 * time.Minute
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
			Reason:  checkRunningReason,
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
		Reason:  checkPassedReason,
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
		Reason:  checkFailedReason,
		Message: msg,
	})
	setKUPhase(ku, upgradev1alpha1.PhaseFailed)
	ku.Status.Message = msg
	return r.updateStatus(ctx, ku)
}

const (
	etcdSnapshotConditionType = "EtcdSnapshot"
	etcdSnapshotPollInterval  = 10 * time.Second
	// etcdSnapshotTimeout bounds the wait for every control-plane node's
	// snapshot. It is longer than a kubeadm snapshot Job can run (two pods
	// of 15 minutes), so a Job that fails reports its own reason first.
	etcdSnapshotTimeout = 35 * time.Minute
)

// snapshotEtcd saves etcd before this hop changes the first control-plane
// node (see provider.EtcdSnapshotter), after preflight, so a hop that
// cannot start takes no snapshot. It returns saved once there is nothing
// left to wait for; a snapshot that cannot be taken marks the upgrade
// Failed, written here, before any node has changed. It runs once per hop:
// discovery clears the condition that records it.
func (r *KubernetesUpgradeReconciler) snapshotEtcd(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) (
	saved bool, err error) {
	cond := meta.FindStatusCondition(ku.Status.Conditions, etcdSnapshotConditionType)
	if r.Adapters == nil || (cond != nil && cond.Status != metav1.ConditionUnknown) {
		return true, nil
	}
	notTaken := func(reason, msg string) (bool, error) {
		meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
			Type: etcdSnapshotConditionType, Status: metav1.ConditionFalse, Reason: reason, Message: msg,
		})
		return true, nil
	}

	i := slices.IndexFunc(ku.Status.DiscoveredGroups, func(g upgradev1alpha1.DiscoveredGroupStatus) bool {
		return g.Role == upgradev1alpha1.RoleControlPlane
	})
	if i == -1 {
		return true, nil
	}
	g := ku.Status.DiscoveredGroups[i]
	adapter, ok := r.Adapters.Get(g.Provider)
	if !ok {
		return true, nil
	}
	var child upgradev1alpha1.NodeGroupUpgrade
	if err := r.Get(ctx, client.ObjectKey{Name: g.ChildRefName}, &child); err != nil {
		return false, fmt.Errorf("getting NodeGroupUpgrade %s: %w", g.ChildRefName, err)
	}
	// A hop resumed after its control plane was upgraded has nothing left
	// that a snapshot taken now would protect.
	needed, err := r.anyNodeBelow(ctx, child.Spec.Nodes, child.Spec.TargetVersion)
	if err != nil {
		return false, err
	}
	if !needed {
		return notTaken("NothingToUpgrade", "No control-plane node is left to upgrade in this hop")
	}
	if ku.Spec.Safety != nil && ku.Spec.Safety.SkipEtcdSnapshot {
		return notTaken("Skipped", "spec.safety.skipEtcdSnapshot is set")
	}
	done, snapshots, failure, err := provider.SnapshotEtcd(ctx, adapter, provider.UpgradeContext{
		Client:        r.Client,
		Log:           logf.FromContext(ctx).WithValues("nodeGroup", child.Name),
		Group:         &child,
		TargetVersion: child.Spec.TargetVersion,
		RestConfig:    r.RestConfig,
		APIReader:     r.APIReader,
	}, etcdSnapshotName(ku))
	switch {
	case err != nil:
		return false, fmt.Errorf("etcd snapshot of group %q: %w", g.Name, err)
	case failure != "":
		return true, r.failEtcdSnapshot(ctx, ku, failure)
	case !done && cond == nil:
		// Marks when this hop's snapshot started, for etcdSnapshotTimeout.
		meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
			Type:    etcdSnapshotConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  checkRunningReason,
			Message: "Saving etcd on each control-plane node",
		})
		return false, r.updateStatus(ctx, ku)
	case !done:
		if r.waits.Since("etcd-snapshot/"+string(ku.UID), cond.LastTransitionTime.Time, r.now()) > etcdSnapshotTimeout {
			return true, r.failEtcdSnapshot(ctx, ku, fmt.Sprintf("the snapshots did not finish within %s",
				etcdSnapshotTimeout))
		}
		logf.FromContext(ctx).Info("Waiting for etcd snapshots", "group", g.Name)
		return false, nil
	case len(snapshots) == 0:
		return notTaken("NothingToSave", "The control-plane nodes run no etcd member of their own to save")
	}
	where := make([]string, 0, len(snapshots))
	for _, s := range snapshots {
		where = append(where, s.Node+":"+s.Path)
	}
	ku.Status.EtcdSnapshots = latestSnapshots(append(ku.Status.EtcdSnapshots, snapshots...))
	meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
		Type:    etcdSnapshotConditionType,
		Status:  metav1.ConditionTrue,
		Reason:  "Taken",
		Message: "Saved etcd to " + strings.Join(where, ", "),
	})
	return true, nil
}

// etcdSnapshotName names the snapshots of ku: the same on every hop, and
// different from any other upgrade's, including one of the same name
// created again.
func etcdSnapshotName(ku *upgradev1alpha1.KubernetesUpgrade) string {
	name := ku.Name
	if len(name) > 100 {
		name = name[:100]
	}
	uid := string(ku.UID)
	if len(uid) > 8 {
		uid = uid[:8]
	}
	return name + "-" + uid
}

// latestSnapshots keeps the last MaxEtcdSnapshots of snapshots, the most
// recent, which are the ones to restore from after a later hop.
func latestSnapshots(snapshots []upgradev1alpha1.EtcdSnapshot) []upgradev1alpha1.EtcdSnapshot {
	if extra := len(snapshots) - upgradev1alpha1.MaxEtcdSnapshots; extra > 0 {
		return snapshots[extra:]
	}
	return snapshots
}

func (r *KubernetesUpgradeReconciler) failEtcdSnapshot(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade,
	failure string) error {
	msg := "could not save etcd before upgrading the control plane, so no node was changed: " + failure +
		". If etcd is backed up another way, spec.safety.skipEtcdSnapshot skips the snapshot"
	meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
		Type:    etcdSnapshotConditionType,
		Status:  metav1.ConditionFalse,
		Reason:  checkFailedReason,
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

// leaseHolderID is the identity an upgrade holds the lease under. It
// carries the UID so that an upgrade created again under the name of one
// deleted while holding the lease waits it out like any other upgrade,
// rather than taking it as its own while that one's work may be under way.
func leaseHolderID(ku *upgradev1alpha1.KubernetesUpgrade) string {
	return ku.Name + "/" + string(ku.UID)
}

// leaseHolderName is the upgrade name in a lease holder identity, for
// messages and metrics.
func leaseHolderName(holder string) string {
	name, _, _ := strings.Cut(holder, "/")
	return name
}

// acquireLease implements mutual exclusion via a coordination.k8s.io Lease
// in LeaseNamespace, held under leaseHolderID,
// enforcing only one active KubernetesUpgrade cluster-wide at a time. A
// lease not renewed within leaseDuration is treated as abandoned (e.g. its
// holder crashed) and can be reclaimed by another KubernetesUpgrade.
func (r *KubernetesUpgradeReconciler) acquireLease(ctx context.Context, holderID string) (bool, error) {
	now := metav1.NewMicroTime(r.now())

	var lease coordinationv1.Lease
	err := r.Get(ctx, client.ObjectKey{Namespace: r.LeaseNamespace, Name: UpgradeLeaseName}, &lease)
	if apierrors.IsNotFound(err) {
		lease = coordinationv1.Lease{
			Name:      UpgradeLeaseName,
			Namespace: r.LeaseNamespace,
			Spec: coordinationv1.LeaseSpec{
				HolderIdentity: &holderID,
				AcquireTime:    &now,
				RenewTime:      &now,
			},
		}
		if createErr := r.Create(ctx, &lease); createErr != nil {
			if apierrors.IsAlreadyExists(createErr) {
				return false, nil // lost the race to create it
			}
			return false, createErr
		}
		publishLease(&lease)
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
		publishLease(&lease)
		return false, nil // actively held by someone else
	}

	// A renewal keeps the time the lease was acquired, so the metric says
	// how long this upgrade has held it; taking it over starts again.
	if !isUs || lease.Spec.AcquireTime == nil {
		lease.Spec.AcquireTime = &now
	}
	lease.Spec.HolderIdentity = &holderID
	lease.Spec.RenewTime = &now
	if updateErr := r.Update(ctx, &lease); updateErr != nil {
		if apierrors.IsConflict(updateErr) {
			return false, nil // lost a race to claim/renew; try again next reconcile
		}
		return false, updateErr
	}
	publishLease(&lease)
	return true, nil
}

// holdLeaseForBatchesUnderWay keeps the lease of an upgrade that stopped
// while one of its groups still has a batch under way (see
// haltBeforeNextBatch), and reports whether it did. Another upgrade must
// not start on the cluster until those nodes are done.
func (r *KubernetesUpgradeReconciler) holdLeaseForBatchesUnderWay(ctx context.Context,
	ku *upgradev1alpha1.KubernetesUpgrade, holderID string) (bool, error) {
	if ku.Status.Phase == upgradev1alpha1.PhaseComplete {
		return false, nil
	}
	var children upgradev1alpha1.NodeGroupUpgradeList
	if err := r.List(ctx, &children, client.MatchingLabels{parentLabelKey: ku.Name}); err != nil {
		return false, fmt.Errorf("listing NodeGroupUpgrade children: %w", err)
	}
	for i := range children.Items {
		child := &children.Items[i]
		if !metav1.IsControlledBy(child, ku) {
			continue
		}
		finished := child.Status.Phase == upgradev1alpha1.NGComplete || child.Status.Phase == upgradev1alpha1.NGFailed
		if !finished && len(activeBatch(child.Status.NodeProgress)) > 0 {
			if _, err := r.acquireLease(ctx, holderID); err != nil {
				return false, fmt.Errorf("holding upgrade lease: %w", err)
			}
			return true, nil
		}
	}
	return false, nil
}

// leaseHolder is the identity holding the mutual-exclusion lease, or ""
// when that cannot be read; it only feeds a status message.
func (r *KubernetesUpgradeReconciler) leaseHolder(ctx context.Context) string {
	var lease coordinationv1.Lease
	if err := r.Get(ctx, client.ObjectKey{Namespace: r.LeaseNamespace, Name: UpgradeLeaseName}, &lease); err != nil {
		return ""
	}
	return ptr.Deref(lease.Spec.HolderIdentity, "")
}

// releaseLease is called when a KubernetesUpgrade reaches a terminal
// phase, so the next upgrade doesn't have to wait out leaseDuration. The
// etcd quorum readings were taken for the holder, so they go with the
// lease rather than stay exported, and alerted on, with nothing checking.
func (r *KubernetesUpgradeReconciler) releaseLease(ctx context.Context, holderID string) error {
	var lease coordinationv1.Lease
	err := r.Get(ctx, client.ObjectKey{Namespace: r.LeaseNamespace, Name: UpgradeLeaseName}, &lease)
	if apierrors.IsNotFound(err) {
		obs.ClearUpgradeLease()
		return nil
	}
	if err != nil {
		return err
	}

	if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != holderID {
		return nil // not ours to release
	}
	if err := r.Delete(ctx, &lease); err != nil {
		return err
	}
	obs.ClearUpgradeLease()
	obs.ClearEtcdQuorum()
	return nil
}
