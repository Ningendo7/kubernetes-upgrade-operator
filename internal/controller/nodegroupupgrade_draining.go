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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	obs "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/observability"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

func (r *NodeGroupUpgradeReconciler) reconcileDraining(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade) (ctrl.Result, error) {
	active := activeBatch(ng.Status.NodeProgress)
	if len(active) == 0 {
		if reopenForComponents(ng) {
			logf.FromContext(ctx).Info("Control-plane node joined during the kubelet stage, upgrading its components first")
			return ctrl.Result{}, r.updateStatus(ctx, ng)
		}
		next, err := r.pickNextBatch(ctx, ng)
		if err != nil {
			return ctrl.Result{}, err
		}
		if len(next) > 0 {
			if start, result, err := r.mayStartBatch(ctx, ng); err != nil || !start {
				return result, err
			}
		}
		if len(next) == 0 {
			if ng.Status.Stage == upgradev1alpha1.StageControlPlaneComponents {
				startKubeletStage(ng)
				logf.FromContext(ctx).Info("Upgraded control-plane components on every node, starting kubelet stage")
				return ctrl.Result{}, r.updateStatus(ctx, ng)
			}
			ng.Status.Phase = upgradev1alpha1.NGComplete
			return ctrl.Result{}, r.updateStatus(ctx, ng)
		}
		// The components stage cordons nothing, and Upgrading runs the
		// precheck before dispatching anyway.
		if ng.Status.Stage != upgradev1alpha1.StageControlPlaneComponents {
			if passed, res, err := r.precheckNextBatch(ctx, ng, next); !passed {
				return res, err
			}
		}

		phase := progressDraining
		if ng.Status.Stage == upgradev1alpha1.StageControlPlaneComponents {
			phase = progressQueued
		}
		now := metav1.Now()
		for _, name := range next {
			idx := findNodeProgress(ng.Status.NodeProgress, name)
			if idx == -1 {
				continue
			}
			ng.Status.NodeProgress[idx].StartedAt = &now
			ng.Status.NodeProgress[idx].Phase = phase
			if node, err := k8sutil.GetNode(ctx, r.Client, name); err == nil {
				ng.Status.NodeProgress[idx].FromVersion = node.Status.NodeInfo.KubeletVersion
			}
		}
		active = next
		if err := r.updateStatus(ctx, ng); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Upgrading control-plane components only replaces static pods, which
	// draining would not move anyway; workloads keep running. Nodes are
	// drained once, before their kubelet is upgraded.
	if ng.Status.Stage == upgradev1alpha1.StageControlPlaneComponents {
		ng.Status.Phase = upgradev1alpha1.NGUpgrading
		return ctrl.Result{}, r.updateStatus(ctx, ng)
	}

	drainOpts := k8sutil.DrainOptions{
		GracePeriodSeconds: toInt64Ptr(ng.Spec.Drain.GracePeriodSeconds),
		IgnoreDaemonSets:   ptr.Deref(ng.Spec.Drain.IgnoreDaemonSets, true),
		DeleteEmptyDirData: ptr.Deref(ng.Spec.Drain.DeleteEmptyDirData, true),
		EvictUnmanagedPods: ng.Spec.Drain.EvictUnmanagedPods,
	}
	if r.SelfPod.Name != "" {
		drainOpts.ExemptPods = []types.NamespacedName{r.SelfPod}
	}

	allDrained := true
	for _, name := range active {
		if err := k8sutil.Cordon(ctx, r.Client, name, cordonOwner(ng)); err != nil {
			return ctrl.Result{}, fmt.Errorf("cordoning node %q: %w", name, err)
		}

		result, err := k8sutil.DrainNode(ctx, r.Client, name, drainOpts)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("draining node %q: %w", name, err)
		}

		for range result.Blocked() {
			obs.DrainBlockedTotal.WithLabelValues(ng.Labels[groupLabelKey], string(ng.Spec.Provider)).Inc()
		}

		if result.Remaining() == 0 {
			if idx := findNodeProgress(ng.Status.NodeProgress, name); idx != -1 {
				ng.Status.NodeProgress[idx].Phase = progressDrained
			}
			continue
		}

		allDrained = false
		if err := r.handleStuckDrain(ctx, ng, name, result); err != nil {
			return ctrl.Result{}, err
		}
	}

	if !allDrained {
		if err := r.updateStatus(ctx, ng); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: pollAfter(batchStartedAt(ng, active))}, nil
	}

	clearStatusMarker(&ng.Status.Conditions, &ng.Status.Message, drainStuckConditionType)
	ng.Status.Phase = upgradev1alpha1.NGUpgrading
	return ctrl.Result{}, r.updateStatus(ctx, ng)
}

// describeBlocked names the pods holding up a drain and why, up to a few,
// so the status says what to fix.
func describeBlocked(blocked []k8sutil.PodStatus) string {
	const shown = 3
	parts := make([]string, 0, shown+1)
	for i, b := range blocked {
		if i == shown {
			parts = append(parts, fmt.Sprintf("%d more", len(blocked)-shown))
			break
		}
		parts = append(parts, fmt.Sprintf("pod %s/%s (%s)", b.Namespace, b.Name, b.Reason))
	}
	return strings.Join(parts, ", ")
}

// describeTerminating names the pods a drain still waits on to finish
// terminating, up to a few.
func describeTerminating(result k8sutil.DrainResult) string {
	const shown = 3
	var parts []string
	for _, p := range result.Pods {
		if p.State != k8sutil.PodDrainEvicting {
			continue
		}
		if len(parts) == shown {
			parts = append(parts, "more")
			break
		}
		parts = append(parts, fmt.Sprintf("pod %s/%s", p.Namespace, p.Name))
	}
	if len(parts) == 0 {
		return "pods"
	}
	return strings.Join(parts, ", ")
}

// handleStuckDrain reports (via a condition) or, if the caller has opted
// into spec.drain.force and the timeout has elapsed, resolves a drain
// that's blocked on one or more pods (typically a PodDisruptionBudget).
func (r *NodeGroupUpgradeReconciler) handleStuckDrain(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade, nodeName string, result k8sutil.DrainResult) error {
	log := logf.FromContext(ctx)

	idx := findNodeProgress(ng.Status.NodeProgress, nodeName)
	if idx == -1 || ng.Status.NodeProgress[idx].StartedAt == nil {
		return nil
	}

	timeout := 10 * time.Minute
	if ng.Spec.Drain.TimeoutSeconds != nil {
		timeout = time.Duration(*ng.Spec.Drain.TimeoutSeconds) * time.Second
	}
	// Measured by this process's own clock as well: forcing pods past a
	// PodDisruptionBudget the moment a stamp merely reads old would defeat
	// the timeout.
	elapsed := r.waits.Since("drain/"+string(ng.UID)+"/"+nodeName,
		ng.Status.NodeProgress[idx].StartedAt.Time, r.now())
	if elapsed < timeout {
		return nil
	}

	if !ng.Spec.Drain.Force {
		blockers := describeBlocked(result.Blocked())
		if len(result.Blocked()) == 0 {
			blockers = describeTerminating(result) + " still terminating"
		}
		setStatusMarker(&ng.Status.Conditions, &ng.Status.Message, drainStuckConditionType, "TimeoutExceeded",
			fmt.Sprintf("Draining node %q has been blocked for over %s by %s. It is retried every 15s; "+
				"to let it through, relax what blocks it (usually a PodDisruptionBudget), or set "+
				"spec.defaults.forceDrainAfterTimeout on the KubernetesUpgrade to delete the pods a "+
				"PodDisruptionBudget blocks",
				nodeName, timeout, blockers))
		return nil
	}

	var forced, heldBack []k8sutil.PodStatus
	for _, b := range result.Blocked() {
		if b.ByPolicy {
			heldBack = append(heldBack, b)
		} else {
			forced = append(forced, b)
		}
	}
	if len(forced) > 0 {
		log.Info("Force-deleting the pods blocking a drain past its timeout", "node", nodeName, "pods", forced)
	}
	for _, b := range forced {
		pod := corev1.Pod{
			Namespace: b.Namespace,
			Name:      b.Name,
		}
		if err := r.Delete(ctx, &pod); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("force-deleting pod %s/%s: %w", b.Namespace, b.Name, err)
		}
	}
	switch {
	case len(heldBack) > 0:
		setStatusMarker(&ng.Status.Conditions, &ng.Status.Message, drainStuckConditionType, "HeldByPolicy",
			fmt.Sprintf("Draining node %q has been blocked for over %s by %s. forceDrainAfterTimeout does not "+
				"delete pods the drain policy holds back; it is retried every 15s until they are gone",
				nodeName, timeout, describeBlocked(heldBack)))
	case len(forced) == 0:
		// Nothing left to force: every pod still on the node is
		// terminating. One that never finishes would otherwise hold the
		// drain forever with nothing in status to say so.
		setStatusMarker(&ng.Status.Conditions, &ng.Status.Message, drainStuckConditionType, "PodsTerminating",
			fmt.Sprintf("Draining node %q has waited over %s for %s to finish terminating. A pod held by a "+
				"finalizer, or on a node whose kubelet no longer answers, never does: remove the finalizer, or, "+
				"once the node is known to be down, delete the pod with --grace-period=0 --force",
				nodeName, timeout, describeTerminating(result)))
	}
	return nil
}

// startKubeletStage moves a control-plane group from the components stage
// to the kubelet stage, so every node is batched again from the start.
// Nodes Pending found needing no work in this pass stay finished: a node
// already at the target has nothing to upgrade in either stage, and
// batching it again would drain it for nothing.
func startKubeletStage(ng *upgradev1alpha1.NodeGroupUpgrade) {
	ng.Status.Stage = upgradev1alpha1.StageKubelet
	ng.Status.UpgradedNodes = 0
	for i := range ng.Status.NodeProgress {
		switch ng.Status.NodeProgress[i].Phase {
		case progressAlreadyAtTarget, progressDeferred:
			continue
		}
		ng.Status.NodeProgress[i].Phase = ""
		ng.Status.NodeProgress[i].StartedAt = nil
		ng.Status.NodeProgress[i].CompletedAt = nil
	}
}

// mayStartBatch reports whether ng may start its next batch now: not while
// it is halted (see haltBeforeNextBatch), nor while a worker group waits
// for the control plane (see waitForControlPlane). It writes whatever
// status that changes, and says when to look again.
func (r *NodeGroupUpgradeReconciler) mayStartBatch(ctx context.Context,
	ng *upgradev1alpha1.NodeGroupUpgrade) (bool, ctrl.Result, error) {
	if halted, result, err := r.haltBeforeNextBatch(ctx, ng); err != nil || halted {
		return false, result, err
	}
	wait, changed, err := r.waitForControlPlane(ctx, ng)
	if err != nil || !wait {
		return !wait, ctrl.Result{}, err
	}
	if changed {
		if err := r.updateStatus(ctx, ng); err != nil {
			return false, ctrl.Result{}, err
		}
	}
	return false, ctrl.Result{RequeueAfter: 15 * time.Second}, nil
}

func activeBatch(progress []upgradev1alpha1.NodeProgress) []string {
	var active []string
	for _, np := range progress {
		if np.StartedAt != nil && np.CompletedAt == nil {
			active = append(active, np.Name)
		}
	}
	return active
}

func findNodeProgress(progress []upgradev1alpha1.NodeProgress, name string) int {
	for i, np := range progress {
		if np.Name == name {
			return i
		}
	}
	return -1
}

// batchStartedAt is when the earliest of the named nodes started, or nil if
// none has.
func batchStartedAt(ng *upgradev1alpha1.NodeGroupUpgrade, names []string) *metav1.Time {
	var earliest *metav1.Time
	for _, name := range names {
		idx := findNodeProgress(ng.Status.NodeProgress, name)
		if idx == -1 {
			continue
		}
		if at := ng.Status.NodeProgress[idx].StartedAt; at != nil && (earliest == nil || at.Before(earliest)) {
			earliest = at
		}
	}
	return earliest
}

// nextBatchFor picks the next nodes to start from status.nodeProgress,
// which syncMembership keeps to the group's existing members, in spec
// order. spec.nodes can still name a node that has since been deleted.
// A node awaiting its components stage is never started in the kubelet
// stage; reopenForComponents takes it first.
func nextBatchFor(ng *upgradev1alpha1.NodeGroupUpgrade) ([]string, error) {
	names := make([]string, 0, len(ng.Status.NodeProgress))
	done := map[string]bool{}
	inProgress := map[string]bool{}
	for _, np := range ng.Status.NodeProgress {
		names = append(names, np.Name)
		switch {
		case np.CompletedAt != nil:
			done[np.Name] = true
		case np.StartedAt != nil:
			inProgress[np.Name] = true
		case np.Phase == progressAwaitingComponents:
			done[np.Name] = true
		}
	}
	return upgrade.NextBatch(names, done, inProgress, ng.Spec.BatchSize, ng.Spec.MaxUnavailable)
}

// pickNextBatch returns the next batch, first marking any picked node
// that already runs the target as AlreadyAtTarget so it is never cordoned
// or drained. Such a node is one that joined at the target, or a
// control-plane node coming round again in a kubelet stage that followed
// a components stage for a node that joined late (see
// reopenForComponents). The components stage is left alone: there a
// node's kubelet says nothing about its static pods, which Verify checks.
func (r *NodeGroupUpgradeReconciler) pickNextBatch(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade) ([]string, error) {
	for {
		next, err := nextBatchFor(ng)
		if err != nil || len(next) == 0 || ng.Status.Stage == upgradev1alpha1.StageControlPlaneComponents {
			return next, err
		}
		remaining := make([]string, 0, len(next))
		now := metav1.Now()
		for _, name := range next {
			node, err := k8sutil.GetNode(ctx, r.Client, name)
			if err != nil {
				return nil, err
			}
			cmp, err := k8sutil.CompareVersions(node.Status.NodeInfo.KubeletVersion, ng.Spec.TargetVersion)
			if err != nil || cmp < 0 {
				remaining = append(remaining, name)
				continue
			}
			idx := findNodeProgress(ng.Status.NodeProgress, name)
			ng.Status.NodeProgress[idx].Phase = progressAlreadyAtTarget
			ng.Status.NodeProgress[idx].StartedAt, ng.Status.NodeProgress[idx].CompletedAt = &now, &now
			logf.FromContext(ctx).Info("Skipped Node already at or past the target version",
				"node", name, "current", node.Status.NodeInfo.KubeletVersion, "target", ng.Spec.TargetVersion)
		}
		if len(remaining) > 0 {
			return remaining, nil
		}
	}
}

func toInt64Ptr(v *int32) *int64 {
	if v == nil {
		return nil
	}
	i := int64(*v)
	return &i
}
