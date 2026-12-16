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
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	obs "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/observability"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
)

func (r *NodeGroupUpgradeReconciler) reconcileUpgrading(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	active := activeBatch(ng.Status.NodeProgress)
	if len(active) == 0 {
		ng.Status.Phase = upgradev1alpha1.NGDraining
		return ctrl.Result{}, r.updateStatus(ctx, ng)
	}

	adapter, ok := r.Adapters.Get(ng.Spec.Provider)
	if !ok {
		ng.Status.Phase = upgradev1alpha1.NGFailed
		ng.Status.Message = fmt.Sprintf("no adapter registered for provider %q", ng.Spec.Provider)
		return ctrl.Result{}, r.updateStatus(ctx, ng)
	}

	uc := r.upgradeContext(ctx, ng)

	batch, err := r.activeBatchNodes(ctx, ng, active)
	if err != nil {
		return ctrl.Result{}, err
	}

	batch, statusChanged := skipNodesAtTarget(ctx, ng, batch)
	if statusChanged {
		if err := r.updateStatus(ctx, ng); err != nil {
			return ctrl.Result{}, err
		}
	}

	if needsBegin(ng.Status.NodeProgress, active) {
		// The batch passed Precheck before it was cordoned (see
		// precheckNextBatch), but a drain can take a long time, so health
		// is checked again right before anything runs on the nodes.
		//
		// Precheck gates STARTING a batch only. Once a batch is dispatched
		// it must not run again: upgrading a control-plane node restarts
		// etcd and the API server, so Precheck legitimately reports
		// unhealthy (or errors) mid-upgrade. Re-running it then would block
		// polling, launch extra etcdctl Jobs onto the node being upgraded,
		// and could fail the group while its upgrade is still running on
		// the host. Post-batch health is Verify's job.
		if r.recentPrecheck(ng, active) {
			log.Info("Dispatching batch on the precheck that passed before it was cordoned", "nodes", active)
		} else if passed, res, err := r.precheckGate(ctx, ng, adapter, uc, active); !passed {
			return res, err
		}

		// The batch is recorded as upgrading before it is started. Recorded
		// after, a write that fails (a conflict, the operator restarting)
		// would leave the next pass taking the batch for one not yet
		// started and running Precheck while its upgrade runs. Recorded
		// first, a failed write means nothing was started, and if the
		// operator stops before BeginBatch has run, PollBatch starts the
		// batch's missing work. Only the nodes passed to BeginBatch are
		// marked, so a node skipped above keeps its "Upgraded" phase.
		for _, node := range batch {
			if idx := findNodeProgress(ng.Status.NodeProgress, node.Name); idx != -1 {
				ng.Status.NodeProgress[idx].Phase = progressUpgrading
			}
		}
		if err := r.updateStatus(ctx, ng); err != nil {
			return ctrl.Result{}, err
		}
		if err := adapter.BeginBatch(ctx, uc, batch); err != nil {
			return r.handleAdapterError(ctx, ng, "BeginBatch", err)
		}
	}

	// A PollBatch error means progress could not be read, not that the
	// upgrade failed (adapters report that as NodePhaseFailed). Upgrading
	// a control-plane node restarts API servers, so reads can fail for a
	// while; retry with backoff instead of failing a running upgrade.
	results, err := adapter.PollBatch(ctx, uc, batch)
	if errors.Is(err, provider.ErrNotImplemented) {
		return r.handleAdapterError(ctx, ng, "PollBatch", err)
	}
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("polling batch progress: %w", err)
	}

	allUpgraded, failed := recordPollResults(ng, results)
	if failed {
		return ctrl.Result{}, r.updateStatus(ctx, ng)
	}
	if !allUpgraded {
		// A node that dies mid-upgrade leaves its executor pod reported as
		// running and its Job active indefinitely: nothing on the node is
		// left to finish or fail it. Bound how long an in-place batch node
		// may stay NotReady, as Verifying does, so the group fails with the
		// reason instead of waiting forever. A kubelet restart or a quick
		// reboot fits well inside the limit.
		if notReady := notReadyNodes(ng, batch); len(notReady) > 0 {
			limit := nodeReadyTimeout(ng)
			expired, _, waited := r.trackWait(ng, limit)
			if expired {
				ng.Status.Phase = upgradev1alpha1.NGFailed
				ng.Status.Message = fmt.Sprintf("nodes %v stayed NotReady for %s (limit %s) while being upgraded; the node may be down",
					notReady, waited.Round(time.Second), limit)
				log.Info("Node stayed NotReady during its upgrade, failing group", "nodes", notReady, "waited", waited)
				r.event(ng, corev1.EventTypeWarning, "NodeNotReadyDuringUpgrade", "Upgrade", "%s", ng.Status.Message)
				return ctrl.Result{}, r.updateStatus(ctx, ng)
			}
			log.Info("Node NotReady during its upgrade, waiting", "nodes", notReady, "waited", waited.Round(time.Second), "limit", limit)
		} else {
			endWait(ng)
		}
		if err := r.updateStatus(ctx, ng); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
	}

	ng.Status.Phase = upgradev1alpha1.NGVerifying
	now := metav1.Now()
	ng.Status.WaitingSince = &now // bounds verification by spec.nodeReadyTimeoutSeconds
	return ctrl.Result{}, r.updateStatus(ctx, ng)
}

// skipNodesAtTarget marks batch nodes already at or past the group's
// target as Upgraded and returns the rest, reporting whether it changed
// status. A node can get there before its batch starts: the group's target
// comes from its oldest member (see upgrade.GroupCurrentVersion), or a
// recreated KubernetesUpgrade is revisiting a node it already finished.
// Dispatching a Job anyway would install an older version over a newer
// one. NextGroupTarget guards against that for whole groups, but a group
// has one target for every member, so each node needs its own guard. In a
// components stage only a kubelet past the target is skipped, as in
// newNodeProgress: one at the target says nothing about the node's static
// pods.
func skipNodesAtTarget(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade,
	batch []corev1.Node) ([]corev1.Node, bool) {
	remaining := make([]corev1.Node, 0, len(batch))
	changed := false
	for _, node := range batch {
		idx := findNodeProgress(ng.Status.NodeProgress, node.Name)
		if idx == -1 {
			remaining = append(remaining, node)
			continue
		}
		// An unparsable version is not skipped: the normal dispatch path
		// surfaces a clearer error for it.
		cmp, err := k8sutil.CompareVersions(node.Status.NodeInfo.KubeletVersion, ng.Spec.TargetVersion)
		if err != nil || cmp < 0 || (cmp == 0 && ng.Status.Stage == upgradev1alpha1.StageControlPlaneComponents) {
			remaining = append(remaining, node)
			continue
		}
		logf.FromContext(ctx).Info("Skipped Node already at or past the target version",
			"node", node.Name, "current", node.Status.NodeInfo.KubeletVersion, "target", ng.Spec.TargetVersion)
		ng.Status.NodeProgress[idx].Phase = progressUpgraded
		changed = true
	}
	return remaining, changed
}

func (r *NodeGroupUpgradeReconciler) upgradeContext(ctx context.Context, group *upgradev1alpha1.NodeGroupUpgrade) provider.UpgradeContext {
	return provider.UpgradeContext{
		Client:        r.Client,
		Log:           logf.FromContext(ctx),
		Group:         group,
		TargetVersion: group.Spec.TargetVersion,
		RestConfig:    r.RestConfig,
		APIReader:     r.APIReader,
	}
}

// precheckNextBatch runs the provider's precheck before any node of the
// next batch is cordoned or drained, so a cluster not healthy enough to
// upgrade is left as it was, not with drained nodes waiting on it, and a
// precheck that never passes fails the group with nothing cordoned.
// Precheck must see the batch as started, since the etcd quorum check asks
// whether the cluster can lose exactly these nodes, but nothing may be
// recorded as started until it passes, so it is shown a copy of the group.
func (r *NodeGroupUpgradeReconciler) precheckNextBatch(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade,
	next []string) (passed bool, res ctrl.Result, err error) {
	adapter, ok := r.adapterFor(ng)
	if !ok {
		ng.Status.Phase = upgradev1alpha1.NGFailed
		ng.Status.Message = fmt.Sprintf("no adapter registered for provider %q", ng.Spec.Provider)
		return false, ctrl.Result{}, r.updateStatus(ctx, ng)
	}
	probe := ng.DeepCopy()
	now := metav1.Now()
	for _, name := range next {
		if idx := findNodeProgress(probe.Status.NodeProgress, name); idx != -1 {
			probe.Status.NodeProgress[idx].StartedAt = &now
		}
	}
	passed, res, err = r.precheckGate(ctx, ng, adapter, r.upgradeContext(ctx, probe), nil)
	if passed {
		r.prechecks.Store(ng.UID, precheckPass{batch: slices.Sorted(slices.Values(next)), at: time.Now()})
	}
	return passed, res, err
}

// precheckReuseWindow is how long a precheck that passed just before a
// batch was cordoned still counts when the batch is dispatched. The check
// before dispatch is there for drains that take minutes, during which
// health can change; a batch drained sooner is dispatched on the first
// result instead of waiting for another round of etcd health Jobs. The
// result is kept in memory only, so after a restart the check runs again.
const precheckReuseWindow = 30 * time.Second

// precheckPass records which batch passed the precheck, and when.
type precheckPass struct {
	batch []string // sorted
	at    time.Time
}

// recentPrecheck reports whether this exact batch passed the precheck
// within precheckReuseWindow. A pass counts once: it is cleared either way.
func (r *NodeGroupUpgradeReconciler) recentPrecheck(ng *upgradev1alpha1.NodeGroupUpgrade, batch []string) bool {
	v, ok := r.prechecks.LoadAndDelete(ng.UID)
	if !ok {
		return false
	}
	pass, ok := v.(precheckPass)
	return ok && time.Since(pass.at) <= precheckReuseWindow && slices.Equal(pass.batch, slices.Sorted(slices.Values(batch)))
}

// precheckGate runs the provider's precheck and reports whether the batch
// may start; when it returns false the caller returns res and err. While
// the precheck does not pass the group waits, up to
// spec.controlPlaneHealthTimeoutSeconds, and then fails with the reason.
// A Precheck error counts as not passing rather than failing the group
// outright: the checks talk to API servers and etcd over the network, and
// a blip (a load balancer health check flapping, a leader election) must
// not end an upgrade. On a timeout the nodes in cordoned that this group
// cordoned are uncordoned, since nothing has run on them yet and a failed
// group would otherwise leave them unschedulable until it is deleted.
func (r *NodeGroupUpgradeReconciler) precheckGate(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade,
	adapter provider.Adapter, uc provider.UpgradeContext, cordoned []string) (passed bool, res ctrl.Result, err error) {
	log := logf.FromContext(ctx)
	ready, reason, err := adapter.Precheck(ctx, uc)
	if errors.Is(err, provider.ErrNotImplemented) {
		res, err = r.handleAdapterError(ctx, ng, "Precheck", err)
		return false, res, err
	}
	if err != nil {
		reason = err.Error()
	}
	if err == nil && ready {
		endWait(ng)
		return true, ctrl.Result{}, nil
	}

	limit := controlPlaneHealthTimeout(ng)
	expired, started, waited := r.trackWait(ng, limit)
	if !expired {
		log.Info("Adapter precheck not ready, waiting", "reason", reason, "waited", waited.Round(time.Second), "limit", limit)
		if started {
			if err := r.updateStatus(ctx, ng); err != nil {
				return false, ctrl.Result{}, err
			}
		}
		return false, ctrl.Result{RequeueAfter: 15 * time.Second}, nil
	}

	released, err := r.releaseCordons(ctx, ng, cordoned)
	if err != nil {
		return false, ctrl.Result{}, err
	}
	ng.Status.Phase = upgradev1alpha1.NGFailed
	ng.Status.Message = fmt.Sprintf("precheck still not passing after %s (limit %s), not starting the next batch: %s",
		waited.Round(time.Second), limit, reason)
	if len(released) > 0 {
		ng.Status.Message += fmt.Sprintf("; uncordoned %v, which were drained but not upgraded", released)
	}
	log.Info("Precheck timed out, failing group", "waited", waited, "reason", reason, "uncordoned", released)
	return false, ctrl.Result{}, r.updateStatus(ctx, ng)
}

// releaseCordons uncordons the named nodes that this group cordoned and
// returns their names. A node someone else cordoned stays cordoned.
func (r *NodeGroupUpgradeReconciler) releaseCordons(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade,
	names []string) ([]string, error) {
	owner := cordonOwner(ng)
	var released []string
	for _, name := range names {
		var node corev1.Node
		if err := r.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return released, fmt.Errorf("getting node %q: %w", name, err)
		}
		if node.Annotations[k8sutil.CordonedByAnnotation] != owner {
			continue
		}
		if _, err := k8sutil.UncordonNode(ctx, r.Client, &node, owner); err != nil {
			return released, fmt.Errorf("uncordoning node %q: %w", name, err)
		}
		released = append(released, name)
	}
	return released, nil
}

// recordPollResults copies the provider's per-node results into status.
// It reports whether every node has finished, and whether one failed, in
// which case the group is marked Failed and the caller should stop.
func recordPollResults(ng *upgradev1alpha1.NodeGroupUpgrade, results []provider.NodeResult) (allUpgraded, failed bool) {
	allUpgraded = true
	for _, res := range results {
		idx := findNodeProgress(ng.Status.NodeProgress, res.NodeName)
		if idx == -1 {
			continue
		}
		np := &ng.Status.NodeProgress[idx]
		wasTerminal := np.Phase == progressUpgraded || np.Phase == progressFailed
		switch res.Phase {
		case provider.NodePhaseUpgraded:
			np.Phase = progressUpgraded
			if !wasTerminal {
				obs.ExecutorJobTotal.WithLabelValues(string(ng.Spec.Provider), "upgrade", "succeeded").Inc()
			}
		case provider.NodePhaseFailed:
			msg := "upgrade failed"
			if res.Error != nil {
				msg = res.Error.Error()
			}
			np.Phase = progressFailed
			np.Error = msg
			if !wasTerminal {
				obs.ExecutorJobTotal.WithLabelValues(string(ng.Spec.Provider), "upgrade", "failed").Inc()
			}
			ng.Status.Phase = upgradev1alpha1.NGFailed
			ng.Status.Message = fmt.Sprintf("node %q failed to upgrade: %s", res.NodeName, msg)
			return false, true
		default:
			allUpgraded = false
		}
	}
	return allUpgraded, false
}

// handleAdapterError distinguishes "this provider isn't implemented yet"
// (pauses - a config/deployment issue retrying won't fix) from a genuine
// runtime failure (fails immediately).
func (r *NodeGroupUpgradeReconciler) handleAdapterError(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade, step string, err error) (ctrl.Result, error) {
	if errors.Is(err, provider.ErrNotImplemented) {
		ng.Status.Phase = upgradev1alpha1.NGPaused
		ng.Status.Message = fmt.Sprintf("%s: provider %q is not yet implemented", step, ng.Spec.Provider)
		r.event(ng, corev1.EventTypeWarning, "ProviderNotImplemented", step, "%s", ng.Status.Message)
		return ctrl.Result{}, r.updateStatus(ctx, ng)
	}
	ng.Status.Phase = upgradev1alpha1.NGFailed
	ng.Status.Message = fmt.Sprintf("%s: %v", step, err)
	return ctrl.Result{}, r.updateStatus(ctx, ng)
}

// notReadyNodes names the batch nodes still being upgraded in place that
// are not Ready. Replace deletes nodes by design, so it is not checked.
func notReadyNodes(ng *upgradev1alpha1.NodeGroupUpgrade, batch []corev1.Node) []string {
	if ng.Spec.Strategy != upgradev1alpha1.StrategyInPlace {
		return nil
	}
	var names []string
	for i := range batch {
		idx := findNodeProgress(ng.Status.NodeProgress, batch[i].Name)
		if idx == -1 || ng.Status.NodeProgress[idx].Phase == progressUpgraded {
			continue
		}
		if !k8sutil.IsNodeReady(&batch[i]) {
			names = append(names, batch[i].Name)
		}
	}
	return names
}

func needsBegin(progress []upgradev1alpha1.NodeProgress, active []string) bool {
	for _, name := range active {
		idx := findNodeProgress(progress, name)
		if idx != -1 && progress[idx].Phase != progressUpgrading && progress[idx].Phase != progressUpgraded {
			return true
		}
	}
	return false
}

// activeBatchNodes reads the batch's nodes. Under Replace, deleting the node
// is the upgrade, so a node that is gone is passed on by name alone for
// PollBatch to report as replaced; otherwise syncMembership drops a deleted
// node before this runs, and NotFound here is a race that the next pass
// resolves.
func (r *NodeGroupUpgradeReconciler) activeBatchNodes(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade,
	names []string) ([]corev1.Node, error) {
	replace := ng.Spec.Strategy == upgradev1alpha1.StrategyReplace
	nodes := make([]corev1.Node, 0, len(names))
	for _, name := range names {
		var node corev1.Node
		if err := r.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			if replace && apierrors.IsNotFound(err) {
				nodes = append(nodes, corev1.Node{Name: name})
				continue
			}
			return nil, fmt.Errorf("getting node %q: %w", name, err)
		}
		nodes = append(nodes, node)
	}
	return nodes, nil
}
