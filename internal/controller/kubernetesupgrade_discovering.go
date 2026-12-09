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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

const (
	fieldOwner             = "kubernetesupgrade-controller"
	parentLabelKey         = "upgrade.k8s-upgrade-operator/kubernetesupgrade"
	groupLabelKey          = "upgrade.k8s-upgrade-operator/node-group"
	pausedReasonAnnotation = "upgrade.k8s-upgrade-operator/paused-reason"
)

func (r *KubernetesUpgradeReconciler) reconcileDiscovering(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	nodes, err := r.listNodesReadOnly(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}

	groups, err := upgrade.DiscoverGroups(nodes.Items, ku.Spec.Scope)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("discovering node groups: %w", err)
	}

	if ku.Status.StartingVersion == "" || len(ku.Status.StepPlan) == 0 {
		// The step plan must be computed from the fleets actual oldest
		// version, not the apiservers own - a group that started behind
		// the rest of the cluster is exactly the case that must not be
		// missed here (see OldestVersionAcrossGroups). If no group can
		// report a version at all (e.g. scope matches no real nodes),
		// fall back to the apiservers version so a scoped-to-nothing
		// KubernetesUpgrade stays a safe, harmless no-op.
		startingVersion, err := upgrade.OldestVersionAcrossGroups(nodes.Items, groups)
		if err != nil {
			serverVersion, svErr := r.DiscoveryClient.ServerVersion()
			if svErr != nil {
				return ctrl.Result{}, fmt.Errorf("getting apiserver version: %w", svErr)
			}
			startingVersion = serverVersion.GitVersion
		}

		steps, err := upgrade.ComputeStepPlan(startingVersion, ku.Spec.TargetVersion)
		if err != nil {
			setKUPhase(ku, upgradev1alpha1.PhaseFailed)
			ku.Status.Message = err.Error()
			return ctrl.Result{}, r.updateStatus(ctx, ku)
		}

		ku.Status.StartingVersion = startingVersion
		ku.Status.StepPlan = steps
		ku.Status.CurrentStepIndex = 0

		if len(steps) == 0 {
			setKUPhase(ku, upgradev1alpha1.PhaseComplete)
			ku.Status.Message = "cluster is already at the target version"
			return ctrl.Result{}, r.updateStatus(ctx, ku)
		}

		if err := r.updateStatus(ctx, ku); err != nil {
			return ctrl.Result{}, err
		}
	}

	hopTarget := ku.Status.StepPlan[ku.Status.CurrentStepIndex].ToVersion

	discovered := make([]upgradev1alpha1.DiscoveredGroupStatus, 0, len(groups))
	genericReplaceActive := false
	genericReplaceRejected := false

	for _, group := range groups {
		override := findOverride(ku.Spec.GroupOverrides, group.Name)
		if override != nil && override.Skip != nil && *override.Skip {
			continue
		}

		targetVersion, err := groupTarget(nodes.Items, group, hopTarget)
		if err != nil {
			return ctrl.Result{}, err
		}

		child := buildDesiredChild(ku, group, targetVersion, override, ku.Spec.Defaults)

		if group.Provider == upgradev1alpha1.ProviderGeneric {
			requestedReplace := override != nil && override.Strategy != nil && *override.Strategy == upgradev1alpha1.StrategyReplace
			switch {
			case requestedReplace && child.Spec.Strategy == upgradev1alpha1.StrategyReplace:
				genericReplaceActive = true
			case requestedReplace:
				genericReplaceRejected = true

			}
		}
		if err := controllerutil.SetControllerReference(ku, child, r.Scheme); err != nil {
			return ctrl.Result{}, fmt.Errorf("setting controller reference for group %q: %w", group.Name, err)
		}

		if err := r.applyChild(ctx, child); err != nil {
			return ctrl.Result{}, fmt.Errorf("applying NodeGroupUpgrade for group %q: %w", group.Name, err)
		}

		discovered = append(discovered, discoveredStatus(group, child))
	}

	switch {
	case genericReplaceRejected:
		meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
			Type:   "GenericReplaceRisk",
			Status: metav1.ConditionFalse,
			Reason: "NotAcknowledged",
			Message: "one or more Generic-provider groups requested strategy=Replace without " +
				"groupOverrides[].acknowledgeReplaceRisk=true; falling back to InPlace for those groups.",
		})
	case genericReplaceActive:
		meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
			Type:   "GenericReplaceRisk",
			Status: metav1.ConditionTrue,
			Reason: "AcknowledgedAndActive",
			Message: "one or more Generic-provider groups are using strategy=Replace with " +
				"acknowledgeReplaceRisk=true. The operator cannot verify a deleted node is actually recreated.",
		})
	}

	if err := r.pruneOrphanedChildren(ctx, ku, groups); err != nil {
		return ctrl.Result{}, err
	}

	ku.Status.DiscoveredGroups = discovered
	// Each hop's preflight checks that hop's target, so one passed for the
	// previous hop does not carry over.
	meta.RemoveStatusCondition(&ku.Status.Conditions, preflightConditionType)
	setKUPhase(ku, upgradev1alpha1.PhasePrechecks)
	if err := r.updateStatus(ctx, ku); err != nil {
		return ctrl.Result{}, err
	}

	log.Info("discovery complete", "groups", len(discovered))
	return ctrl.Result{}, nil
}

// groupTarget is the version a group is taken to this pass. hopTarget
// assumes every group started from the same version the apiserver
// reported - not true for a group that started behind the rest of the
// cluster, or is resuming a partially-completed upgrade. Clamp per-group
// so nobody ever gets asked to skip a minor version, even if that means
// this group needs extra passes to catch all the way up to hopTarget.
func groupTarget(nodes []corev1.Node, group upgrade.DiscoveredGroup, hopTarget string) (string, error) {
	groupCurrent, err := upgrade.GroupCurrentVersion(nodes, group)
	if err != nil {
		return "", fmt.Errorf("determining current version for group %q: %w", group.Name, err)
	}
	target, err := upgrade.NextGroupTarget(groupCurrent, hopTarget)
	if err != nil {
		return "", fmt.Errorf("computing next target for group %q: %w", group.Name, err)
	}
	return target, nil
}

func discoveredStatus(group upgrade.DiscoveredGroup, child *upgradev1alpha1.NodeGroupUpgrade) upgradev1alpha1.DiscoveredGroupStatus {
	return upgradev1alpha1.DiscoveredGroupStatus{
		Name:         group.Name,
		Provider:     group.Provider,
		Strategy:     child.Spec.Strategy,
		Role:         group.Role,
		Phase:        string(child.Status.Phase),
		NodeCount:    int32(len(group.Nodes)),
		ChildRefName: child.Name,
		Heuristic:    group.Heuristic,
	}
}

// refreshMembership keeps every group's spec.nodes in step with the
// cluster while nodes are being upgraded, not only at discovery, so a node
// that joins or leaves later is picked up or dropped by its group (see the
// NodeGroupUpgrade's syncMembership). Only spec.nodes is patched: applying
// the whole desired child would put back the hold this phase cleared. A
// node that forms a group of its own gets a new child, held like every
// child until the phase for its role releases it. A joined node below its
// group's target is added only once it has passed the same preflight as
// the nodes checked at Prechecks (see preflightJoined); failure names one
// that would refuse the upgrade. changed reports whether
// status.discoveredGroups changed.
func (r *KubernetesUpgradeReconciler) refreshMembership(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) (changed bool, failure string, err error) {
	log := logf.FromContext(ctx)

	nodes, err := r.listNodesReadOnly(ctx)
	if err != nil {
		return false, "", err
	}
	groups, err := upgrade.DiscoverGroups(nodes.Items, ku.Spec.Scope)
	if err != nil {
		return false, "", fmt.Errorf("discovering node groups: %w", err)
	}
	var children upgradev1alpha1.NodeGroupUpgradeList
	if err := r.List(ctx, &children, client.InNamespace(ku.Namespace),
		client.MatchingLabels{parentLabelKey: ku.Name}); err != nil {
		return false, "", fmt.Errorf("listing NodeGroupUpgrade children: %w", err)
	}
	byGroup := make(map[string]*upgradev1alpha1.NodeGroupUpgrade, len(children.Items))
	for i := range children.Items {
		byGroup[children.Items[i].Labels[groupLabelKey]] = &children.Items[i]
	}

	hopTarget := ku.Status.StepPlan[ku.Status.CurrentStepIndex].ToVersion
	changed = false
	for _, group := range groups {
		override := findOverride(ku.Spec.GroupOverrides, group.Name)
		if override != nil && override.Skip != nil && *override.Skip {
			continue
		}

		if child, ok := byGroup[truncateLabelValue(group.Name)]; ok {
			joined := slices.DeleteFunc(slices.Clone(group.Nodes), func(n string) bool { return slices.Contains(child.Spec.Nodes, n) })
			checking, failure, err := r.preflightJoined(ctx, child, joined)
			if err != nil || failure != "" {
				return changed, failure, err
			}
			members := slices.DeleteFunc(slices.Clone(group.Nodes), func(n string) bool { return slices.Contains(checking, n) })
			if slices.Equal(child.Spec.Nodes, members) {
				continue
			}
			patch := client.MergeFrom(child.DeepCopy())
			child.Spec.Nodes = members
			if err := r.Patch(ctx, child, patch); err != nil {
				return changed, "", fmt.Errorf("updating nodes of NodeGroupUpgrade %q: %w", child.Name, err)
			}
			log.Info("Updated NodeGroupUpgrade members", "name", child.Name, "nodes", members)
			for i := range ku.Status.DiscoveredGroups {
				if ku.Status.DiscoveredGroups[i].Name == group.Name {
					ku.Status.DiscoveredGroups[i].NodeCount = int32(len(members))
					changed = true
				}
			}
			continue
		}

		targetVersion, err := groupTarget(nodes.Items, group, hopTarget)
		if err != nil {
			return changed, "", err
		}
		child := buildDesiredChild(ku, group, targetVersion, override, ku.Spec.Defaults)
		checking, failure, err := r.preflightJoined(ctx, child, group.Nodes)
		if err != nil || failure != "" || len(checking) > 0 {
			return changed, failure, err
		}
		if err := controllerutil.SetControllerReference(ku, child, r.Scheme); err != nil {
			return changed, "", fmt.Errorf("setting controller reference for group %q: %w", group.Name, err)
		}
		if err := r.applyChild(ctx, child); err != nil {
			return changed, "", fmt.Errorf("applying NodeGroupUpgrade for group %q: %w", group.Name, err)
		}
		log.Info("Created NodeGroupUpgrade for a group that appeared during the upgrade",
			"name", child.Name, "nodes", group.Nodes, "targetVersion", targetVersion)
		r.event(ku, corev1.EventTypeNormal, "GroupDiscovered", "RefreshMembership",
			"Node group %s (%d nodes) appeared during the upgrade and was added to it", group.Name, len(group.Nodes))
		ku.Status.DiscoveredGroups = append(ku.Status.DiscoveredGroups, discoveredStatus(group, child))
		changed = true
	}
	return changed, "", nil
}

// preflightJoined runs the group's provider preflight on the nodes of
// joined that are below the group's target. Prechecks only checked the
// nodes known then, so a node that joins later would otherwise be upgraded
// unchecked. It returns the nodes whose checks are still running, which
// are kept out of the group until they pass, and a failure naming any node
// that would refuse the upgrade.
func (r *KubernetesUpgradeReconciler) preflightJoined(ctx context.Context, group *upgradev1alpha1.NodeGroupUpgrade,
	joined []string) (checking []string, failure string, err error) {
	if r.Adapters == nil || len(joined) == 0 {
		return nil, "", nil
	}
	adapter, ok := r.Adapters.Get(group.Spec.Provider)
	if !ok {
		return nil, "", nil
	}
	var below []string
	for _, name := range joined {
		behind, err := r.anyNodeBelow(ctx, []string{name}, group.Spec.TargetVersion)
		if err != nil {
			return nil, "", err
		}
		if behind {
			below = append(below, name)
		}
	}
	if len(below) == 0 {
		return nil, "", nil
	}
	done, failure, err := provider.Preflight(ctx, adapter, provider.UpgradeContext{
		Client:         r.Client,
		Log:            logf.FromContext(ctx).WithValues("nodeGroup", group.Name),
		Group:          group,
		TargetVersion:  group.Spec.TargetVersion,
		APIReader:      r.APIReader,
		PreflightNodes: below,
	})
	switch {
	case err != nil:
		return nil, "", err
	case failure != "":
		return nil, fmt.Sprintf("a node that joined group %q during the upgrade would refuse it: %s", group.Name, failure), nil
	case !done:
		logf.FromContext(ctx).Info("Running preflight checks on nodes that joined", "name", group.Name, "nodes", below)
		return below, "", nil
	}
	return nil, "", nil
}

// childComplete reports whether a child has finished what its current spec
// asks for. The phase alone can be stale: right after refreshMembership
// adds a node, the child still shows Complete until it has seen the change.
func childComplete(child *upgradev1alpha1.NodeGroupUpgrade) bool {
	return child.Status.Phase == upgradev1alpha1.NGComplete &&
		child.Status.ObservedGeneration == child.Generation
}

func findOverride(overrides []upgradev1alpha1.NodeGroupOverride, groupName string) *upgradev1alpha1.NodeGroupOverride {
	for i := range overrides {
		if overrides[i].GroupName == groupName {
			return &overrides[i]
		}
	}
	return nil
}

// applyChild server-side applies the desired child and reads the result
// back into it, so the caller sees the child's current status. The typed
// object always serializes creationTimestamp and an empty status; neither
// is something this controller sets, so they are left out of the apply
// rather than claimed.
func (r *KubernetesUpgradeReconciler) applyChild(ctx context.Context, child *upgradev1alpha1.NodeGroupUpgrade) error {
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(child)
	if err != nil {
		return err
	}
	u := &unstructured.Unstructured{Object: content}
	unstructured.RemoveNestedField(u.Object, "metadata", "creationTimestamp")
	unstructured.RemoveNestedField(u.Object, "status")
	if err := r.Apply(ctx, client.ApplyConfigurationFromUnstructured(u),
		client.FieldOwner(fieldOwner), client.ForceOwnership); err != nil {
		return err
	}
	applied := &upgradev1alpha1.NodeGroupUpgrade{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, applied); err != nil {
		return err
	}
	*child = *applied
	return nil
}

func buildDesiredChild(
	ku *upgradev1alpha1.KubernetesUpgrade,
	group upgrade.DiscoveredGroup,
	targetVersion string,
	override *upgradev1alpha1.NodeGroupOverride,
	defaults *upgradev1alpha1.UpgradeDefaults,
) *upgradev1alpha1.NodeGroupUpgrade {
	spec := upgradev1alpha1.NodeGroupUpgradeSpec{
		TargetVersion: targetVersion,
		Role:          group.Role,
		Provider:      group.Provider,
		Strategy:      upgrade.ResolveStrategy(group, override),
		ProviderRef:   group.ProviderRef,
		Nodes:         group.Nodes,
		Hold:          true,
	}

	switch {
	case group.Role == upgradev1alpha1.RoleControlPlane:
		batchSize := int32(1) // hard-pinned, never user-configurable
		spec.BatchSize = &batchSize
	case override != nil && override.BatchSize != nil:
		spec.BatchSize = override.BatchSize
	case override != nil && override.MaxUnavailable != nil:
		spec.MaxUnavailable = override.MaxUnavailable
	case defaults != nil && defaults.BatchSize != nil:
		spec.BatchSize = defaults.BatchSize
	case defaults != nil:
		spec.MaxUnavailable = defaults.MaxUnavailable
	}

	if ku.Spec.Safety != nil {
		spec.ControlPlaneHealthTimeoutSeconds = ku.Spec.Safety.ControlPlaneHealthTimeoutSeconds
	}
	if defaults != nil {
		spec.NodeReadyTimeoutSeconds = defaults.NodeReadyTimeoutSeconds
		spec.Drain.TimeoutSeconds = defaults.DrainTimeoutSeconds
		if defaults.ForceDrainAfterTimeout != nil {
			spec.Drain.Force = *defaults.ForceDrainAfterTimeout
		}
	}

	// A heuristically-classified group (see pkg/upgrade.DiscoverGroups) got
	// its provider guessed with low confidence - e.g. a bare AWS
	// providerID could be a real self-managed ASG, or just a plain EC2
	// instance manually kubeadm-joined. Since the resolved Strategy could
	// be wrong AND destructive (Replace), such a group fails closed:
	// paused by default until a human either fixes the classification
	// (the provider-override annotation) or explicitly confirms intent by
	// setting groupOverrides[].strategy for this specific group. Any other
	// override field (batchSize, pause, etc.) does NOT count as
	// confirmation - it doesn't mean anyone actually looked at the
	// provider guess.
	explicitlyConfirmed := override != nil && override.Strategy != nil
	forcePause := group.Heuristic && !explicitlyConfirmed

	switch {
	case forcePause:
		spec.Paused = true
	case override != nil && override.Pause != nil:
		spec.Paused = *override.Pause
	}

	child := &upgradev1alpha1.NodeGroupUpgrade{
		Name:      childName(ku.Name, group.Name),
		Namespace: ku.Namespace,
		Labels: map[string]string{
			parentLabelKey: ku.Name,
			groupLabelKey:  truncateLabelValue(group.Name),
		},
		Spec: spec,
	}

	if forcePause {
		child.Annotations = map[string]string{
			pausedReasonAnnotation: "heuristic classification: this group's provider was guessed with low confidence " +
				"(see status.discoveredGroups[].heuristic on the parent KubernetesUpgrade). Confirm intent via " +
				"spec.groupOverrides[].strategy for this group, or resolve the ambiguity directly with the " +
				"upgrade.k8s-upgrade-operator/provider-override annotation on the affected nodes.",
		}
	}
	child.TypeMeta = metav1.TypeMeta{
		APIVersion: upgradev1alpha1.GroupVersion.String(),
		Kind:       "NodeGroupUpgrade",
	}
	return child
}

func (r *KubernetesUpgradeReconciler) pruneOrphanedChildren(
	ctx context.Context,
	ku *upgradev1alpha1.KubernetesUpgrade,
	groups []upgrade.DiscoveredGroup,
) error {
	var children upgradev1alpha1.NodeGroupUpgradeList
	if err := r.List(
		ctx,
		&children,
		client.InNamespace(ku.Namespace),
		client.MatchingLabels{parentLabelKey: ku.Name}); err != nil {
		return fmt.Errorf("listing existing NodeGroupUpgrade children: %w", err)
	}

	existing := make([]upgrade.ExistingChild, 0, len(children.Items))
	byGroupName := make(map[string]upgradev1alpha1.NodeGroupUpgrade, len(children.Items))
	for _, c := range children.Items {
		groupName := c.Labels[groupLabelKey]
		existing = append(existing, upgrade.ExistingChild{
			Name:  groupName,
			Phase: c.Status.Phase,
		})
		byGroupName[groupName] = c
	}

	for _, name := range upgrade.PruneCandidates(groups, existing) {
		child, ok := byGroupName[name]
		if !ok {
			continue
		}
		if err := r.Delete(ctx, &child); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("pruning NodeGroupUpgrade %q: %w", child.Name, err)
		}
	}
	return nil
}

// childName produces a valid (lowercase) Kubernetes object name. This is a
// best-effort pass, not a full RFC1123 sanitizer - a pathological group
// name could still produce an invalid name, which will surface as a clear
// API error rather than silently misbehaving.
func childName(parentName, groupName string) string {
	return strings.ToLower(fmt.Sprintf("%s-%s", parentName, groupName))
}

// truncateLabelValue guards against a group name exceeding the
// 63-character Kubernetes label-value limit. Unlike childName, this
// preserves original casing, since label values (unlike object names)
// allow it - and preserving it here is what keeps pruneOrphanedChildren's
// identity matching exact.
func truncateLabelValue(s string) string {
	if len(s) > 63 {
		return s[:63]
	}
	return s
}

// listNodesReadOnly lists every Node from the cache without copying each
// one, as a List otherwise does. The parent reconciles on every change to
// one of its children, and copying every Node each time allocates in
// proportion to the cluster (about 3 MB per 1,000 Nodes). Callers must not
// modify what it returns: the Nodes are the cache's own.
func (r *KubernetesUpgradeReconciler) listNodesReadOnly(ctx context.Context) (corev1.NodeList, error) {
	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes, client.UnsafeDisableDeepCopy); err != nil {
		return corev1.NodeList{}, fmt.Errorf("listing nodes: %w", err)
	}
	return nodes, nil
}
