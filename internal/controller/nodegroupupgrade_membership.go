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
)

// newNodeProgress builds the progress entry for one node, deciding up front
// whether this pass has any work to do on it.
func newNodeProgress(node *corev1.Node, targetVersion string, now metav1.Time) (upgradev1alpha1.NodeProgress, error) {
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
	if cmp >= 0 {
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
// member nodes. Nodes that no longer exist are left out.
func (r *NodeGroupUpgradeReconciler) seedNodeProgress(ctx context.Context, names []string, targetVersion string) ([]upgradev1alpha1.NodeProgress, error) {
	now := metav1.Now()
	progress := make([]upgradev1alpha1.NodeProgress, 0, len(names))
	for _, name := range names {
		var node corev1.Node
		if err := r.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return nil, fmt.Errorf("getting node %q: %w", name, err)
		}
		np, err := newNodeProgress(&node, targetVersion, now)
		if err != nil {
			return nil, err
		}
		progress = append(progress, np)
	}
	return progress, nil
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
//     Under Replace, deleting the node is how the upgrade happens, so an
//     in-flight entry is kept for PollBatch to see the deletion.
//   - An in-flight node that no longer exists is dropped too, even before
//     spec.nodes catches up, so its batch does not error on it forever.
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
		if inFlight || !inSpec[np.Name] {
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

		changed = true
		log.Info("Node left the group, dropping it from this pass", "node", np.Name, "inFlight", inFlight, "exists", exists)
		if inFlight && exists {
			if _, err := k8sutil.Uncordon(ctx, r.Client, np.Name, cordonOwner(ng)); err != nil {
				return false, fmt.Errorf("uncordoning node %q that left the group: %w", np.Name, err)
			}
		}
		r.event(ng, corev1.EventTypeNormal, "NodeLeftGroup", "SyncMembership",
			"Node %s left the group during the upgrade and was dropped from it", np.Name)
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
		np, err := newNodeProgress(&node, ng.Spec.TargetVersion, now)
		if err != nil {
			return false, err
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

func dispositionOf(np upgradev1alpha1.NodeProgress) string {
	switch np.Phase {
	case progressAlreadyAtTarget:
		return "already at the target version, nothing to do"
	case progressDeferred:
		return "more than one minor behind the target, deferred to a waypoint pass"
	default:
		return "queued for upgrade"
	}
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
