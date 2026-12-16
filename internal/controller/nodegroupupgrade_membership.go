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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
)

// NodeProgress phases for nodes that need no work in the current pass.
const (
	// progressAlreadyAtTarget: the node already runs this pass's target
	// (or newer), so it is never cordoned or drained.
	progressAlreadyAtTarget = "AlreadyAtTarget"
	// progressDeferred: the node is more than one minor behind this pass's
	// target. Taking it straight there would skip a minor version, so it
	// is left for a later pass, which gives its group a one-minor waypoint
	// (see upgrade.NextGroupTarget).
	progressDeferred = "Deferred"
	// progressAwaitingComponents: a control-plane node that joined during
	// the kubelet stage, waiting for a components stage of its own.
	progressAwaitingComponents = "AwaitingComponents"
)

// newNodeProgress builds the progress entry for one node, deciding up front
// whether this pass has any work to do on it. In a components stage
// (components true) a node's kubelet says nothing about its static pods,
// which may still be older after a kubelet upgraded out of band or an
// earlier upgrade that stopped partway, so only a kubelet past the target
// marks the node done. kubeadm upgrade leaves components already at the
// target as they are.
func newNodeProgress(node *corev1.Node, targetVersion string, now metav1.Time,
	components bool) (upgradev1alpha1.NodeProgress, error) {
	np := upgradev1alpha1.NodeProgress{
		Name:        node.Name,
		FromVersion: node.Status.NodeInfo.KubeletVersion,
		ToVersion:   targetVersion,
	}
	if node.Status.NodeInfo.KubeletVersion == "" {
		return np, nil // unknown yet; the normal path will surface it
	}
	cmp, err := k8sutil.CompareVersions(node.Status.NodeInfo.KubeletVersion, targetVersion)
	if err != nil {
		return np, fmt.Errorf("comparing version of node %q: %w", node.Name, err)
	}
	if cmp > 0 || (cmp == 0 && !components) {
		np.Phase = progressAlreadyAtTarget
		np.StartedAt, np.CompletedAt = &now, &now
		return np, nil
	}
	behind, err := k8sutil.MinorDiff(node.Status.NodeInfo.KubeletVersion, targetVersion)
	if err != nil {
		return np, fmt.Errorf("comparing version of node %q: %w", node.Name, err)
	}
	if behind > 1 {
		np.Phase = progressDeferred
		np.StartedAt, np.CompletedAt = &now, &now
	}
	return np, nil
}

// seedNodeProgress builds the progress list for a pass from the group's
// member nodes, for a components stage when components is true (see
// newNodeProgress). When no node's kubelet is below the target, the
// components stage already ran, since it always comes before the
// kubelets, so every node is taken as done as for any other group. Nodes
// that no longer exist are left out.
func (r *NodeGroupUpgradeReconciler) seedNodeProgress(ctx context.Context, names []string, targetVersion string,
	components bool) ([]upgradev1alpha1.NodeProgress, error) {
	nodes := make([]corev1.Node, 0, len(names))
	anyBelow := false
	for _, name := range names {
		var node corev1.Node
		if err := r.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return nil, fmt.Errorf("getting node %q: %w", name, err)
		}
		nodes = append(nodes, node)
		if cmp, err := k8sutil.CompareVersions(node.Status.NodeInfo.KubeletVersion, targetVersion); err != nil || cmp < 0 {
			anyBelow = true
		}
	}
	now := metav1.Now()
	progress := make([]upgradev1alpha1.NodeProgress, 0, len(nodes))
	for i := range nodes {
		np, err := newNodeProgress(&nodes[i], targetVersion, now, components && anyBelow)
		if err != nil {
			return nil, err
		}
		progress = append(progress, np)
	}
	return progress, nil
}

// handedToAdapter reports whether a node's upgrade has been handed to its
// adapter and not yet verified, so it may be running on the host.
func handedToAdapter(np upgradev1alpha1.NodeProgress) bool {
	return np.Phase == progressUpgrading || np.Phase == progressUpgraded
}

// tracksMembership reports whether a group has a progress list that must
// follow changes to its membership: anywhere from its first batch through
// Complete. Pending seeds the list from scratch; Failed and Paused wait for
// a human.
func tracksMembership(ng *upgradev1alpha1.NodeGroupUpgrade) bool {
	switch ng.Status.Phase {
	case upgradev1alpha1.NGDraining, upgradev1alpha1.NGUpgrading,
		upgradev1alpha1.NGVerifying, upgradev1alpha1.NGComplete:
		return true
	default:
		return false
	}
}

// syncMembership reconciles status.nodeProgress with spec.nodes, which the
// parent KubernetesUpgrade keeps in step with the cluster for the whole
// upgrade. Nodes can join or leave a group at any point; without this, a
// joined node is never upgraded (and the parent loops forever waiting for
// it), and a removed node can wedge its batch.
//
//   - A joined node gets a progress entry. If it needs work, a Complete
//     group reopens so its next batch picks the node up.
//   - A removed node's entry is dropped. If it was mid-batch it is
//     uncordoned (if it still exists) so it is not left unschedulable.
//     Once its adapter has it, though, its upgrade may be running on the
//     host, so the entry is kept until the batch ends and the node is
//     verified and uncordoned as usual. Under Replace, deleting the node
//     is how the upgrade happens, so an in-flight entry is kept for
//     PollBatch to see the deletion.
//   - An unfinished node that no longer exists is dropped too, even before
//     spec.nodes catches up, so its batch does not error on it forever.
//   - A control-plane node that joins once the components stage is over
//     would otherwise only get its kubelet upgraded, leaving its API
//     server, controller-manager and scheduler behind. It is marked
//     AwaitingComponents so the group runs a components stage for it (see
//     reopenForComponents).
func (r *NodeGroupUpgradeReconciler) syncMembership(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade) (bool, error) {
	log := logf.FromContext(ctx)
	inSpec := make(map[string]bool, len(ng.Spec.Nodes))
	for _, n := range ng.Spec.Nodes {
		inSpec[n] = true
	}
	replace := ng.Spec.Strategy == upgradev1alpha1.StrategyReplace

	changed := false
	kept := make([]upgradev1alpha1.NodeProgress, 0, len(ng.Status.NodeProgress))
	for _, np := range ng.Status.NodeProgress {
		inFlight := np.StartedAt != nil && np.CompletedAt == nil
		if inFlight && replace {
			kept = append(kept, np)
			continue
		}

		exists := true
		if np.CompletedAt == nil || !inSpec[np.Name] {
			var node corev1.Node
			err := r.Get(ctx, client.ObjectKey{Name: np.Name}, &node)
			switch {
			case apierrors.IsNotFound(err):
				exists = false
			case err != nil:
				return false, fmt.Errorf("getting node %q: %w", np.Name, err)
			}
		}
		if inSpec[np.Name] && exists {
			kept = append(kept, np)
			continue
		}
		// Its upgrade is already running on the host. Dropping it now
		// would uncordon a node about to have its kubelet replaced, and
		// leave the upgrade unverified; it stays until its batch ends.
		if inFlight && exists && handedToAdapter(np) {
			kept = append(kept, np)
			continue
		}

		changed = true
		if err := r.dropNode(ctx, ng, np.Name, inFlight, exists); err != nil {
			return false, err
		}
	}

	tracked := make(map[string]bool, len(kept))
	for _, np := range kept {
		tracked[np.Name] = true
	}
	now := metav1.Now()
	for _, name := range ng.Spec.Nodes {
		if tracked[name] {
			continue
		}
		var node corev1.Node
		if err := r.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				continue // spec.nodes will drop it on the parent's next refresh
			}
			return false, fmt.Errorf("getting node %q: %w", name, err)
		}
		np, err := newNodeProgress(&node, ng.Spec.TargetVersion, now,
			ng.Status.Stage == upgradev1alpha1.StageControlPlaneComponents)
		if err != nil {
			return false, err
		}
		if np.CompletedAt == nil && ng.Status.Stage == upgradev1alpha1.StageKubelet {
			np.Phase = progressAwaitingComponents
		}
		changed = true
		log.Info("Node joined the group during the upgrade", "node", name,
			"version", node.Status.NodeInfo.KubeletVersion, "disposition", dispositionOf(np))
		r.event(ng, corev1.EventTypeNormal, "NodeJoinedGroup", "SyncMembership",
			"Node %s (%s) joined the group during the upgrade: %s", name, node.Status.NodeInfo.KubeletVersion, dispositionOf(np))
		kept = append(kept, np)
	}

	if !changed {
		return false, nil
	}
	ng.Status.NodeProgress = kept
	ng.Status.TotalNodes = int32(len(kept))
	ng.Status.UpgradedNodes = 0
	pending := false
	for _, np := range kept {
		if np.Phase == progressReady {
			ng.Status.UpgradedNodes++
		}
		if np.CompletedAt == nil {
			pending = true
		}
	}
	if pending && ng.Status.Phase == upgradev1alpha1.NGComplete {
		ng.Status.Phase = upgradev1alpha1.NGDraining
	}
	return true, nil
}

// dropNode records a node leaving the group's pass. One that was mid-batch
// and still exists is uncordoned, so it is not left unschedulable.
func (r *NodeGroupUpgradeReconciler) dropNode(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade, name string, inFlight, exists bool) error {
	logf.FromContext(ctx).Info("Node left the group, dropping it from this pass", "node", name, "inFlight", inFlight, "exists", exists)
	if inFlight && exists {
		if _, err := k8sutil.Uncordon(ctx, r.Client, name, cordonOwner(ng)); err != nil {
			return fmt.Errorf("uncordoning node %q that left the group: %w", name, err)
		}
	}
	how := "left the group"
	if !exists {
		how = "was deleted"
	}
	r.event(ng, corev1.EventTypeNormal, "NodeLeftGroup", "SyncMembership",
		"Node %s %s during the upgrade and was dropped from it", name, how)
	return nil
}

func dispositionOf(np upgradev1alpha1.NodeProgress) string {
	switch np.Phase {
	case progressAlreadyAtTarget:
		return "already at the target version, nothing to do"
	case progressDeferred:
		return "more than one minor behind the target, deferred to a waypoint pass"
	case progressAwaitingComponents:
		return "queued for upgrade, control-plane components first, then the kubelet"
	default:
		return "queued for upgrade"
	}
}

// parentHasControlPlaneGroup reports whether the upgrade named parent
// discovered a control-plane group.
func parentHasControlPlaneGroup(ctx context.Context, c client.Client, namespace, parent string) (bool, error) {
	var ku upgradev1alpha1.KubernetesUpgrade
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: parent}, &ku); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("getting KubernetesUpgrade %q: %w", parent, err)
	}
	return nextPhaseAfterPrechecks(ku.Status.DiscoveredGroups) == upgradev1alpha1.PhaseControlPlaneUpgrade, nil
}

// controlPlaneBehind returns a reason when any control-plane node is older
// than targetVersion. Workers must never run a newer kubelet than the
// control plane they talk to, which a control-plane node that joined (or
// was restored) mid-upgrade at an older version would otherwise allow.
// Managed control planes have no Node objects, so impose nothing here.
func (r *NodeGroupUpgradeReconciler) controlPlaneBehind(ctx context.Context, targetVersion string) (string, error) {
	cpNodes, err := k8sutil.ListControlPlaneNodes(ctx, r.Client)
	if err != nil {
		return "", err
	}
	// A stable order keeps the reason, and so the status, from flapping
	// between nodes when more than one is behind.
	slices.SortFunc(cpNodes, func(a, b corev1.Node) int { return strings.Compare(a.Name, b.Name) })
	for i := range cpNodes {
		v := cpNodes[i].Status.NodeInfo.KubeletVersion
		if v == "" {
			continue
		}
		cmp, err := k8sutil.CompareVersions(v, targetVersion)
		if err != nil {
			return "", fmt.Errorf("comparing version of control-plane node %q: %w", cpNodes[i].Name, err)
		}
		if cmp < 0 {
			return fmt.Sprintf("waiting for control-plane node %s (%s) to reach %s before upgrading more workers",
				cpNodes[i].Name, v, targetVersion), nil
		}
	}
	return "", nil
}

// observeSpec brings the progress list in line with the group's current
// membership and records the spec generation it has now acted on. The
// parent trusts a Complete phase only once that generation matches (see
// childComplete): right after it adds a node to spec.nodes the phase is
// still the old one. It reports whether status changed.
func (r *NodeGroupUpgradeReconciler) observeSpec(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade) (bool, error) {
	if !tracksMembership(ng) {
		return false, nil
	}
	changed, err := r.syncMembership(ctx, ng)
	if err != nil {
		return false, err
	}
	if ng.Status.ObservedGeneration != ng.Generation {
		ng.Status.ObservedGeneration = ng.Generation
		changed = true
	}
	return changed, nil
}

// reopenForComponents goes back to a components stage, between batches,
// for control-plane nodes that joined during the kubelet stage. A joined
// node's old API server sits behind the load balancer with the others, so
// every further kubelet upgraded before it catches up could reach an API
// server older than itself; its components go first. Every other node has
// already run the components stage, so it is marked done for this one and
// only the joined nodes run it. The kubelet stage that follows covers
// everyone again, passing over nodes already at the target without
// draining them (see pickNextBatch). It reports whether it changed the
// stage.
func reopenForComponents(ng *upgradev1alpha1.NodeGroupUpgrade) bool {
	if ng.Status.Stage != upgradev1alpha1.StageKubelet ||
		!slices.ContainsFunc(ng.Status.NodeProgress, func(np upgradev1alpha1.NodeProgress) bool {
			return np.Phase == progressAwaitingComponents && np.StartedAt == nil
		}) {
		return false
	}
	now := metav1.Now()
	for i := range ng.Status.NodeProgress {
		np := &ng.Status.NodeProgress[i]
		switch {
		case np.Phase == progressAwaitingComponents:
			np.Phase = ""
		case np.CompletedAt == nil:
			np.Phase = progressReady
			np.StartedAt, np.CompletedAt = &now, &now
		}
	}
	ng.Status.Stage = upgradev1alpha1.StageControlPlaneComponents
	return true
}

// waitForControlPlane holds a worker group's next batch while a
// control-plane node is behind the group's target, which happens when one
// joins or is restored at an older version after its own group finished.
// It applies only when this upgrade has a control-plane group of its own:
// a control plane left out by scope or a skip override is not this
// upgrade's to bring along, and holding workers for it would never end.
// It reports whether the batch must wait, and whether status changed.
func (r *NodeGroupUpgradeReconciler) waitForControlPlane(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade) (wait, changed bool, err error) {
	if ng.Spec.Role != upgradev1alpha1.RoleWorker {
		return false, false, nil
	}
	reason := ""
	if parent := ng.Labels[parentLabelKey]; parent != "" {
		var siblings upgradev1alpha1.NodeGroupUpgradeList
		if err := r.List(ctx, &siblings, client.InNamespace(ng.Namespace),
			client.MatchingLabels{parentLabelKey: parent}); err != nil {
			return false, false, fmt.Errorf("listing sibling NodeGroupUpgrades: %w", err)
		}
		hasControlPlane := slices.ContainsFunc(siblings.Items, func(s upgradev1alpha1.NodeGroupUpgrade) bool {
			return s.Spec.Role == upgradev1alpha1.RoleControlPlane
		})
		if !hasControlPlane {
			// A control-plane group deleted by hand is missing until the
			// upgrade recreates it, and its nodes are no less behind
			// meanwhile, so the upgrade's own record of its groups counts
			// too.
			if hasControlPlane, err = parentHasControlPlaneGroup(ctx, r.Client, ng.Namespace, parent); err != nil {
				return false, false, err
			}
		}
		if hasControlPlane {
			if reason, err = r.controlPlaneBehind(ctx, ng.Spec.TargetVersion); err != nil {
				return false, false, err
			}
		}
	}
	if reason == "" {
		return false, clearStatusMarker(&ng.Status.Conditions, &ng.Status.Message, waitingForControlPlaneConditionType), nil
	}
	changed = setStatusMarker(&ng.Status.Conditions, &ng.Status.Message,
		waitingForControlPlaneConditionType, "ControlPlaneBehind", reason)
	if changed {
		logf.FromContext(ctx).Info("Holding next worker batch for the control plane", "reason", reason)
	}
	return true, changed, nil
}
