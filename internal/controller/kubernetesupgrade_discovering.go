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
	"hash/fnv"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

const (
	fieldOwner             = "kubernetesupgrade-controller"
	parentLabelKey         = "upgrade.ningendo7.github.io/kubernetesupgrade"
	groupLabelKey          = "upgrade.ningendo7.github.io/node-group"
	pausedReasonAnnotation = "upgrade.ningendo7.github.io/paused-reason"
)

func (r *KubernetesUpgradeReconciler) reconcileDiscovering(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	nodes, err := r.listNodesReadOnly(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}

	groups, err := r.discoverGroups(ctx, ku, nodes.Items)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("discovering node groups: %w", err)
	}
	excluded, err := upgrade.ExcludedNodes(nodes.Items, ku.Spec.Scope)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("discovering node groups: %w", err)
	}
	ku.Status.ExcludedNodes = excluded
	if msg := r.cannotStart(ku, groups); msg != "" {
		setKUPhase(ku, upgradev1alpha1.PhaseFailed)
		ku.Status.Message = msg
		return ctrl.Result{}, r.updateStatus(ctx, ku)
	}

	if ku.Status.StartingVersion == "" || len(ku.Status.StepPlan) == 0 {
		// The step plan must be computed from the fleets actual oldest
		// version, not the apiservers own - a group that started behind
		// the rest of the cluster is exactly the case that must not be
		// missed here (see OldestVersionAcrossGroups). If no node reports
		// a version yet, fall back to the apiservers.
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

	msg, err := workersPastControlPlane(nodes.Items, groups, ku.Spec.GroupOverrides, hopTarget)
	if err != nil {
		return ctrl.Result{}, err
	}
	if msg == "" {
		msg, err = workersLeftTooFarBehind(nodes.Items, groups, ku.Spec.GroupOverrides, ku.Spec.TargetVersion)
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	if msg != "" {
		setKUPhase(ku, upgradev1alpha1.PhaseFailed)
		ku.Status.Message = msg
		return ctrl.Result{}, r.updateStatus(ctx, ku)
	}

	discovered := make([]upgradev1alpha1.DiscoveredGroupStatus, 0, len(groups))

	for _, group := range groups {
		if skipped(ku.Spec.GroupOverrides, group.Name) {
			continue
		}
		override := findOverride(ku.Spec.GroupOverrides, group.Name)

		targetVersion, err := groupTarget(nodes.Items, group, hopTarget)
		if err != nil {
			return ctrl.Result{}, err
		}

		child := buildDesiredChild(ku, group, targetVersion, override, ku.Spec.Defaults)
		if err := controllerutil.SetControllerReference(ku, child, r.Scheme); err != nil {
			return ctrl.Result{}, fmt.Errorf("setting controller reference for group %q: %w", group.Name, err)
		}

		if err := r.applyChild(ctx, child); err != nil {
			return ctrl.Result{}, fmt.Errorf("applying NodeGroupUpgrade for group %q: %w", group.Name, err)
		}

		discovered = append(discovered, discoveredStatus(group, child))
	}

	if err := r.pruneOrphanedChildren(ctx, ku, groups); err != nil {
		return ctrl.Result{}, err
	}

	ku.Status.DiscoveredGroups = discovered
	// Each hop's preflight and postchecks check that hop's target, and each
	// hop saves etcd before its own control-plane changes, so none of them
	// carries over from the previous hop.
	meta.RemoveStatusCondition(&ku.Status.Conditions, preflightConditionType)
	meta.RemoveStatusCondition(&ku.Status.Conditions, etcdSnapshotConditionType)
	meta.RemoveStatusCondition(&ku.Status.Conditions, postchecksConditionType)
	setKUPhase(ku, upgradev1alpha1.PhasePrechecks)
	if err := r.updateStatus(ctx, ku); err != nil {
		return ctrl.Result{}, err
	}

	log.Info("Discovered node groups", "groups", len(discovered))
	return ctrl.Result{}, nil
}

// cannotStart returns why ku cannot be acted on at all, or "": a spec its
// schema could not refuse when it was written (see invalidSpec), nothing
// to upgrade (see nothingToUpgrade), or a strategy override a group's
// provider cannot carry out (see unsupportedStrategy).
func (r *KubernetesUpgradeReconciler) cannotStart(ku *upgradev1alpha1.KubernetesUpgrade, groups []upgrade.DiscoveredGroup) string {
	if msg := invalidSpec(ku); msg != "" {
		return msg
	}
	if msg := nothingToUpgrade(ku, groups); msg != "" {
		return msg
	}
	nodeLimit := upgradev1alpha1.MaxGroupNodes
	if ku.Status.CurrentStepIndex > 0 {
		nodeLimit = upgradev1alpha1.MaxGroupNodesDuringUpgrade
	}
	if msg := oversized(ku, groups, nodeLimit); msg != "" {
		return msg
	}
	for _, group := range groups {
		if skipped(ku.Spec.GroupOverrides, group.Name) {
			continue
		}
		if msg := r.noAdapter(group); msg != "" {
			return msg
		}
		override := findOverride(ku.Spec.GroupOverrides, group.Name)
		if msg := r.unsupportedStrategy(group, override); msg != "" {
			return msg
		}
	}
	return ""
}

// oversized returns why the upgrade cannot go on with groups, or "": more
// groups than status.discoveredGroups holds, or a group of more than
// nodeLimit nodes. An upgrade starts with groups of up to MaxGroupNodes;
// once under way, at a later hop or as nodes join, they may grow to
// MaxGroupNodesDuringUpgrade.
func oversized(ku *upgradev1alpha1.KubernetesUpgrade, groups []upgrade.DiscoveredGroup, nodeLimit int) string {
	split := "Upgrade it in parts: run one upgrade after another, each with a spec.scope.nodeSelector " +
		"that picks some of its nodes"
	count := 0
	for _, group := range groups {
		if skipped(ku.Spec.GroupOverrides, group.Name) {
			continue
		}
		count++
		if len(group.Nodes) > nodeLimit {
			return fmt.Sprintf("node group %q has %d nodes, more than the %d one upgrade can hold. %s",
				group.Name, len(group.Nodes), nodeLimit, split)
		}
	}
	if count > upgradev1alpha1.MaxNodeGroups {
		return fmt.Sprintf("the upgrade covers %d node groups, more than the %d one upgrade can hold. "+
			"Leave some out with spec.groupOverrides (skip: true), or %s",
			count, upgradev1alpha1.MaxNodeGroups, strings.ToLower(split[:1])+split[1:])
	}
	return ""
}

// noAdapter returns why group cannot be upgraded when no adapter for its
// provider is registered, or "". The manager registers only the providers
// it can upgrade; a group of any other would otherwise be cordoned and
// drained before failing, or wait forever.
func (r *KubernetesUpgradeReconciler) noAdapter(group upgrade.DiscoveredGroup) string {
	if r.Adapters == nil {
		return ""
	}
	if _, ok := r.Adapters.Get(group.Provider); ok {
		return ""
	}
	msg := fmt.Sprintf("node group %q is %s, which this operator cannot upgrade yet. Leave it out with "+
		"spec.groupOverrides (skip: true) or spec.scope.nodeSelector", group.Name, group.Provider)
	if group.Provider == upgradev1alpha1.ProviderAWSAutoScalingGroup {
		msg += fmt.Sprintf(". If kubeadm set up its nodes, annotate each with %s=%s",
			upgrade.ProviderOverrideAnnotation, upgradev1alpha1.ProviderKubeadm)
	}
	return msg
}

// unsupportedStrategy returns why group cannot be upgraded with the
// strategy its override asks for, or "". Falling back to another strategy
// instead would upgrade the group in a way nobody chose.
func (r *KubernetesUpgradeReconciler) unsupportedStrategy(group upgrade.DiscoveredGroup,
	override *upgradev1alpha1.NodeGroupOverride) string {
	if override == nil || override.Strategy == nil {
		return ""
	}
	requested := *override.Strategy
	if group.Role == upgradev1alpha1.RoleControlPlane {
		if requested != upgradev1alpha1.StrategyInPlace {
			return fmt.Sprintf("spec.groupOverrides[%s]: strategy %s is not allowed for the control plane, "+
				"which is always upgraded InPlace", override.GroupName, requested)
		}
		return ""
	}
	if r.Adapters == nil {
		return ""
	}
	adapter, ok := r.Adapters.Get(group.Provider)
	if !ok || adapter.SupportsStrategy(requested) {
		return ""
	}
	return fmt.Sprintf("spec.groupOverrides[%s]: strategy %s is not supported for %s groups",
		override.GroupName, requested, group.Provider)
}

// nothingToUpgrade returns why ku has no node group to upgrade, or "".
// Every phase would pass trivially and the upgrade end Complete, "upgraded
// to" a version no node runs, so a mistyped selector or override would
// look like a finished upgrade.
func nothingToUpgrade(ku *upgradev1alpha1.KubernetesUpgrade, groups []upgrade.DiscoveredGroup) string {
	if len(groups) == 0 {
		if ku.Spec.Scope != nil && ku.Spec.Scope.NodeSelector != nil {
			return "spec.scope.nodeSelector matches no nodes, so there is nothing to upgrade"
		}
		return "the cluster has no nodes to upgrade"
	}
	for _, g := range groups {
		if !skipped(ku.Spec.GroupOverrides, g.Name) {
			return ""
		}
	}
	return "every node group is skipped by spec.groupOverrides, so there is nothing to upgrade"
}

// invalidSpec returns why ku's spec cannot be acted on, for what its
// schema cannot check when it is written (see
// upgrade.ValidateMaxUnavailable and upgrade.ValidateMaintenanceWindow),
// or "".
func invalidSpec(ku *upgradev1alpha1.KubernetesUpgrade) string {
	if ku.Spec.Defaults != nil {
		if err := upgrade.ValidateMaxUnavailable(ku.Spec.Defaults.MaxUnavailable); err != nil {
			return "spec.defaults: " + err.Error()
		}
	}
	for _, o := range ku.Spec.GroupOverrides {
		if err := upgrade.ValidateMaxUnavailable(o.MaxUnavailable); err != nil {
			return fmt.Sprintf("spec.groupOverrides[%s]: %v", o.GroupName, err)
		}
	}
	if err := upgrade.ValidateMaintenanceWindow(ku.Spec.MaintenanceWindow); err != nil {
		return "spec.maintenanceWindow: " + err.Error()
	}
	return ""
}

// workersPastControlPlane returns why this pass must not go ahead when it
// would take a worker group to a newer minor version than a control-plane
// node the upgrade leaves out, by scope or a skip override, or "". A
// kubelet must never be newer than the API server it talks to, and an
// upgrade without the control plane cannot bring it along. With the
// control plane included, it goes first and workers wait for it (see the
// NodeGroupUpgrade's waitForControlPlane). A managed control plane has no
// Node objects, and its provider refuses a node group newer than the
// cluster.
func workersPastControlPlane(nodes []corev1.Node, groups []upgrade.DiscoveredGroup,
	overrides []upgradev1alpha1.NodeGroupOverride, hopTarget string) (string, error) {
	var workers []upgrade.DiscoveredGroup
	for _, g := range groups {
		if skipped(overrides, g.Name) {
			continue
		}
		if g.Role == upgradev1alpha1.RoleControlPlane {
			return "", nil
		}
		workers = append(workers, g)
	}
	if len(workers) == 0 {
		return "", nil
	}

	var oldest *corev1.Node
	var oldestMinor uint64
	for i := range nodes {
		n := &nodes[i]
		_, cp := n.Labels[k8sutil.ControlPlaneLabelKey]
		_, legacy := n.Labels[k8sutil.LegacyControlPlaneLabelKey]
		if !cp && !legacy || n.Status.NodeInfo.KubeletVersion == "" {
			continue
		}
		v, err := k8sutil.ParseVersion(n.Status.NodeInfo.KubeletVersion)
		if err != nil {
			return "", fmt.Errorf("parsing version of control-plane node %q: %w", n.Name, err)
		}
		if oldest == nil || v.Minor() < oldestMinor {
			oldest, oldestMinor = n, v.Minor()
		}
	}
	if oldest == nil {
		return "", nil
	}

	for _, g := range workers {
		target, err := groupTarget(nodes, g, hopTarget)
		if err != nil {
			return "", err
		}
		tv, err := k8sutil.ParseVersion(target)
		if err != nil {
			return "", fmt.Errorf("parsing target of group %q: %w", g.Name, err)
		}
		if tv.Minor() > oldestMinor {
			return fmt.Sprintf("worker group %q would be upgraded to %s, past control-plane node %s (%s), "+
				"which this upgrade leaves out by its scope or a skip override; a kubelet must not be newer than "+
				"the control plane, so upgrade the control plane first or include it",
				g.Name, target, oldest.Name, oldest.Status.NodeInfo.KubeletVersion), nil
		}
	}
	return "", nil
}

// workersLeftTooFarBehind returns why the upgrade must not start when
// taking the control plane to target would leave a worker it does not
// upgrade further behind than a kubelet may be, or "". Such a worker is
// one discovery excluded (see upgrade.Exclusion), or one the upgrade leaves
// out by its scope or a skip override; it keeps its version while the API
// server moves on. Checked against the final target, so the upgrade fails
// before its first hop touches any node. An upgrade that leaves the control
// plane out does not move the API server, and a virtual kubelet reports
// whatever version its provider chooses, so neither is checked.
func workersLeftTooFarBehind(nodes []corev1.Node, groups []upgrade.DiscoveredGroup,
	overrides []upgradev1alpha1.NodeGroupOverride, target string) (string, error) {
	upgraded := map[string]bool{}
	controlPlane := false
	for _, g := range groups {
		if skipped(overrides, g.Name) {
			continue
		}
		controlPlane = controlPlane || g.Role == upgradev1alpha1.RoleControlPlane
		for _, name := range g.Nodes {
			upgraded[name] = true
		}
	}
	if !controlPlane {
		return "", nil
	}
	tv, err := k8sutil.ParseVersion(target)
	if err != nil {
		return "", fmt.Errorf("parsing target %q: %w", target, err)
	}
	skew := maxKubeletSkew(tv.Minor())

	for i := range nodes {
		n := &nodes[i]
		_, cp := n.Labels[k8sutil.ControlPlaneLabelKey]
		_, legacy := n.Labels[k8sutil.LegacyControlPlaneLabelKey]
		reason := upgrade.Exclusion(n)
		if upgraded[n.Name] || cp || legacy || reason == upgradev1alpha1.ExclusionVirtualKubelet ||
			n.Status.NodeInfo.KubeletVersion == "" {
			continue
		}
		v, err := k8sutil.ParseVersion(n.Status.NodeInfo.KubeletVersion)
		if err != nil {
			return "", fmt.Errorf("parsing version of node %q: %w", n.Name, err)
		}
		if v.Major() != tv.Major() || tv.Minor() <= v.Minor()+skew {
			continue
		}
		why := "by its scope or a skip override"
		if reason != "" {
			why = fmt.Sprintf("as a node the operator cannot upgrade (%s)", reason)
		}
		return fmt.Sprintf("the control plane would be upgraded to %s, more than %d minor versions past node %s "+
			"(kubelet %s), which this upgrade leaves out %s; a kubelet may be at most %d minor versions older "+
			"than the API server, so upgrade that node first or choose a nearer target",
			target, skew, n.Name, n.Status.NodeInfo.KubeletVersion, why, skew), nil
	}
	return "", nil
}

// maxKubeletSkew is how many minor versions older than the API server a
// kubelet may be, for an API server at Kubernetes 1.<minor>: three from
// 1.28, two before.
func maxKubeletSkew(minor uint64) uint64 {
	if minor >= 28 {
		return 3
	}
	return 2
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
// NodeGroupUpgrade's syncMembership). It also keeps each group's settings
// in step with the upgrade's spec (see copyTunables), so an edit made
// mid-hop takes effect then. Only spec.nodes and those settings are
// patched: applying the whole desired child would put back the hold this
// phase cleared. A
// node that forms a group of its own gets a new child, held like every
// child until the phase for its role releases it. A joined node below its
// group's target is added only once it has passed the same preflight as
// the nodes checked at Prechecks (see preflightJoined); failure names one
// that would refuse the upgrade. changed reports whether status changed.
func (r *KubernetesUpgradeReconciler) refreshMembership(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) (changed bool, failure string, err error) {
	log := logf.FromContext(ctx)

	nodes, err := r.listNodesReadOnly(ctx)
	if err != nil {
		return false, "", err
	}
	groups, err := r.discoverGroups(ctx, ku, nodes.Items)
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

	// An edit the schema could not check when it was written is not
	// passed on: every group keeps the settings it runs with, and the
	// upgrade says why until the spec is fixed.
	rejected := invalidSpec(ku)
	if rejected != "" {
		changed = setStatusMarker(&ku.Status.Conditions, &ku.Status.Message, settingsRejectedConditionType,
			"InvalidSpec", "edited settings not applied: "+rejected)
	} else {
		changed = clearStatusMarker(&ku.Status.Conditions, &ku.Status.Message, settingsRejectedConditionType)
	}

	if msg := oversized(ku, groups, upgradev1alpha1.MaxGroupNodesDuringUpgrade); msg != "" {
		return changed, msg, nil
	}

	hopTarget := ku.Status.StepPlan[ku.Status.CurrentStepIndex].ToVersion
	for _, group := range groups {
		if skipped(ku.Spec.GroupOverrides, group.Name) {
			continue
		}
		override := findOverride(ku.Spec.GroupOverrides, group.Name)

		if child, ok := byGroup[truncateLabelValue(group.Name)]; ok {
			joined := slices.DeleteFunc(slices.Clone(group.Nodes), func(n string) bool { return slices.Contains(child.Spec.Nodes, n) })
			checking, failure, err := r.preflightJoined(ctx, child, joined)
			if err != nil || failure != "" {
				return changed, failure, err
			}
			members := slices.DeleteFunc(slices.Clone(group.Nodes), func(n string) bool { return slices.Contains(checking, n) })
			patch := client.MergeFrom(child.DeepCopy())
			membersChanged := !slices.Equal(child.Spec.Nodes, members)
			child.Spec.Nodes = members
			// A failed group starts nothing more, so settings for its next
			// batch would only bump its generation.
			settingsChanged := rejected == "" && child.Status.Phase != upgradev1alpha1.NGFailed &&
				copyTunables(child, buildDesiredChild(ku, group, child.Spec.TargetVersion, override, ku.Spec.Defaults))
			if !membersChanged && !settingsChanged {
				continue
			}
			if err := r.Patch(ctx, child, patch); err != nil {
				return changed, "", fmt.Errorf("updating NodeGroupUpgrade %q: %w", child.Name, err)
			}
			if settingsChanged {
				log.Info("Updated NodeGroupUpgrade settings", "name", child.Name)
				r.event(ku, corev1.EventTypeNormal, "GroupSettingsUpdated", "RefreshMembership",
					"Applied the upgrade's edited settings to NodeGroupUpgrade %s", child.Name)
			}
			if !membersChanged {
				continue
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
		// A group that appears mid-upgrade was not there for cannotStart.
		if msg := r.unsupportedStrategy(group, override); msg != "" {
			return changed, msg, nil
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
		changed = true
		// A group already discovered had its NodeGroupUpgrade deleted by
		// hand; it is not a new group.
		if i := slices.IndexFunc(ku.Status.DiscoveredGroups, func(d upgradev1alpha1.DiscoveredGroupStatus) bool {
			return d.Name == group.Name
		}); i >= 0 {
			log.Info("Recreated NodeGroupUpgrade that was deleted during the upgrade",
				"name", child.Name, "nodes", group.Nodes, "targetVersion", targetVersion)
			r.event(ku, corev1.EventTypeWarning, "GroupRecreated", "RefreshMembership",
				"NodeGroupUpgrade %s of node group %s was deleted during the upgrade and has been recreated",
				child.Name, group.Name)
			ku.Status.DiscoveredGroups[i] = discoveredStatus(group, child)
			continue
		}
		log.Info("Created NodeGroupUpgrade for a group that appeared during the upgrade",
			"name", child.Name, "nodes", group.Nodes, "targetVersion", targetVersion)
		r.event(ku, corev1.EventTypeNormal, "GroupDiscovered", "RefreshMembership",
			"Node group %s (%d nodes) appeared during the upgrade and was added to it", group.Name, len(group.Nodes))
		ku.Status.DiscoveredGroups = append(ku.Status.DiscoveredGroups, discoveredStatus(group, child))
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

// skipped reports whether spec.groupOverrides leaves groupName out of the
// upgrade.
func skipped(overrides []upgradev1alpha1.NodeGroupOverride, groupName string) bool {
	o := findOverride(overrides, groupName)
	return o != nil && o.Skip != nil && *o.Skip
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

// copyTunables copies onto child the settings of desired that take effect
// while a group runs, and reports whether any changed: its batch size or
// maxUnavailable (from the next batch), drain settings (from the next look
// at a drain, so a shorter timeout already passed acts at once), and its
// node-ready and control-plane health timeouts (from the next check, so a
// shorter one already passed fails the group). The rest of a running child
// is left alone: its nodes are kept in step separately, its hold is the
// phase's to clear, and its strategy cannot change once the upgrade has
// started.
func copyTunables(child, desired *upgradev1alpha1.NodeGroupUpgrade) bool {
	before := child.Spec.DeepCopy()
	child.Spec.BatchSize = desired.Spec.BatchSize
	child.Spec.MaxUnavailable = desired.Spec.MaxUnavailable
	child.Spec.NodeReadyTimeoutSeconds = desired.Spec.NodeReadyTimeoutSeconds
	child.Spec.ControlPlaneHealthTimeoutSeconds = desired.Spec.ControlPlaneHealthTimeoutSeconds
	child.Spec.Drain.TimeoutSeconds = desired.Spec.Drain.TimeoutSeconds
	child.Spec.Drain.Force = desired.Spec.Drain.Force
	child.Spec.Drain.EvictUnmanagedPods = desired.Spec.Drain.EvictUnmanagedPods
	return !equality.Semantic.DeepEqual(before, &child.Spec)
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
		if defaults.EvictUnmanagedPods != nil {
			spec.Drain.EvictUnmanagedPods = *defaults.EvictUnmanagedPods
		}
	}
	// The API server stores the CRD's defaults for timeouts left unset, so
	// the desired child states them too. Otherwise copyTunables would see
	// every stored group differ from it and patch the timeouts back to
	// unset on each pass.
	if spec.NodeReadyTimeoutSeconds == nil {
		spec.NodeReadyTimeoutSeconds = ptr.To(int32(upgradev1alpha1.DefaultNodeReadyTimeoutSeconds))
	}
	if spec.ControlPlaneHealthTimeoutSeconds == nil {
		spec.ControlPlaneHealthTimeoutSeconds = ptr.To(int32(upgradev1alpha1.DefaultControlPlaneHealthTimeoutSeconds))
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
				"upgrade.ningendo7.github.io/provider-override annotation on the affected nodes.",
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

// childName names a group's NodeGroupUpgrade. Group names come from node
// labels, which allow characters an object name does not (an EKS node group
// may be named "batch_pool"). A name that lowercasing alone makes valid is
// kept as it always was, so an upgrade in progress still finds its
// children; any other has those characters replaced and ends in a hash of
// the original, so two groups that differ only in them stay apart.
func childName(parentName, groupName string) string {
	name := strings.ToLower(parentName + "-" + groupName)
	if len(validation.IsDNS1123Subdomain(name)) == 0 {
		return name
	}
	clean := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			return r
		}
		return '-'
	}, name)
	h := fnv.New32a()
	_, _ = h.Write([]byte(parentName + "-" + groupName))
	suffix := fmt.Sprintf("-%08x", h.Sum32())
	if limit := validation.DNS1123SubdomainMaxLength - len(suffix); len(clean) > limit {
		clean = clean[:limit]
	}
	return clean + suffix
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
// discoverGroups classifies the nodes into groups. Whether kubeadm set the
// cluster up is read from the API server on each call, never from the
// cache: the operator may read that one ConfigMap and no other, so it
// cannot watch ConfigMaps.
func (r *KubernetesUpgradeReconciler) discoverGroups(
	ctx context.Context,
	ku *upgradev1alpha1.KubernetesUpgrade,
	nodes []corev1.Node,
) ([]upgrade.DiscoveredGroup, error) {
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	kubeadmCluster, err := upgrade.IsKubeadmCluster(ctx, reader)
	if err != nil {
		return nil, err
	}
	return upgrade.DiscoverGroups(nodes, ku.Spec.Scope, kubeadmCluster)
}

func (r *KubernetesUpgradeReconciler) listNodesReadOnly(ctx context.Context) (corev1.NodeList, error) {
	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes, client.UnsafeDisableDeepCopy); err != nil {
		return corev1.NodeList{}, fmt.Errorf("listing nodes: %w", err)
	}
	return nodes, nil
}
