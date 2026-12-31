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

package upgrade

import (
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
)

// DiscoveredGroup is one logical node group computed from live cluster state.
type DiscoveredGroup struct {
	Name     string
	Role     upgradev1alpha1.NodeGroupRole
	Provider upgradev1alpha1.ProviderType
	Nodes    []string
}

// DiscoverGroups classifies nodes into logical NodeGroupUpgrade groups:
// the control plane, and every worker. scope, if non-nil, limits which
// nodes are considered. Every group is upgraded by the kubeadm adapter;
// a cluster kubeadm did not set up is refused by its preflight, before
// any node is touched.
func DiscoverGroups(nodes []corev1.Node, scope *upgradev1alpha1.UpgradeScope) ([]DiscoveredGroup, error) {
	selector, err := scopeSelector(scope)
	if err != nil {
		return nil, err
	}

	groups := map[string]*DiscoveredGroup{}

	for i := range nodes {
		node := &nodes[i]
		if !selector.Matches(labels.Set(node.Labels)) || Exclusion(node) != "" {
			continue
		}

		role := classifyRole(node)
		name := WorkerGroupName
		if role == upgradev1alpha1.RoleControlPlane {
			name = ControlPlaneGroupName
		}

		g, ok := groups[name]
		if !ok {
			g = &DiscoveredGroup{Name: name, Role: role, Provider: upgradev1alpha1.ProviderKubeadm}
			groups[name] = g
		}
		g.Nodes = append(g.Nodes, node.Name)
	}

	result := make([]DiscoveredGroup, 0, len(groups))
	for _, g := range groups {
		slices.Sort(g.Nodes)
		result = append(result, *g)
	}
	slices.SortFunc(result, func(a, b DiscoveredGroup) int { return strings.Compare(a.Name, b.Name) })
	return result, nil
}

func classifyRole(node *corev1.Node) upgradev1alpha1.NodeGroupRole {
	if _, ok := node.Labels[k8sutil.ControlPlaneLabelKey]; ok {
		return upgradev1alpha1.RoleControlPlane
	}
	if _, ok := node.Labels[k8sutil.LegacyControlPlaneLabelKey]; ok {
		return upgradev1alpha1.RoleControlPlane
	}
	return upgradev1alpha1.RoleWorker
}

// scopeSelector is the selector of the nodes an upgrade covers.
func scopeSelector(scope *upgradev1alpha1.UpgradeScope) (labels.Selector, error) {
	if scope == nil || scope.NodeSelector == nil {
		return labels.Everything(), nil
	}
	selector, err := metav1.LabelSelectorAsSelector(scope.NodeSelector)
	if err != nil {
		return nil, fmt.Errorf("parsing scope.nodeSelector: %w", err)
	}
	return selector, nil
}

// Exclusion says why the operator cannot upgrade node, or "" when it can.
// The executor's Jobs run a Linux image in the host's namespaces, so they
// cannot run on a node that does not run Linux, and a virtual kubelet has
// no host to run them on. The kubelet sets the kubernetes.io/os label; a
// node without it is taken at the operating system its kubelet reports.
func Exclusion(node *corev1.Node) upgradev1alpha1.ExclusionReason {
	os := node.Labels[corev1.LabelOSStable]
	if os == "" {
		os = node.Status.NodeInfo.OperatingSystem
	}
	if os != "" && os != "linux" {
		return upgradev1alpha1.ExclusionNotLinux
	}
	if node.Labels[VirtualKubeletTypeLabel] == "virtual-kubelet" {
		return upgradev1alpha1.ExclusionVirtualKubelet
	}
	for _, taint := range node.Spec.Taints {
		if strings.HasPrefix(taint.Key, VirtualKubeletTaintPrefix) {
			return upgradev1alpha1.ExclusionVirtualKubelet
		}
	}
	return ""
}

// maxExcludedNodesNamed bounds how many excluded nodes status names for
// each reason; it counts them all.
const maxExcludedNodesNamed = 10

// ExcludedNodes counts, by reason, the nodes in scope that DiscoverGroups
// leaves out because the operator cannot upgrade them, naming the first
// few of each by name.
func ExcludedNodes(nodes []corev1.Node, scope *upgradev1alpha1.UpgradeScope) ([]upgradev1alpha1.ExcludedNodes, error) {
	selector, err := scopeSelector(scope)
	if err != nil {
		return nil, err
	}
	names := map[upgradev1alpha1.ExclusionReason][]string{}
	for i := range nodes {
		node := &nodes[i]
		if !selector.Matches(labels.Set(node.Labels)) {
			continue
		}
		if reason := Exclusion(node); reason != "" {
			names[reason] = append(names[reason], node.Name)
		}
	}
	var excluded []upgradev1alpha1.ExcludedNodes
	for _, reason := range []upgradev1alpha1.ExclusionReason{
		upgradev1alpha1.ExclusionNotLinux, upgradev1alpha1.ExclusionVirtualKubelet,
	} {
		list := names[reason]
		if len(list) == 0 {
			continue
		}
		slices.Sort(list)
		excluded = append(excluded, upgradev1alpha1.ExcludedNodes{
			Reason:    reason,
			NodeCount: int32(len(list)),
			Nodes:     list[:min(len(list), maxExcludedNodesNamed)],
		})
	}
	return excluded, nil
}

// GroupCurrentVersion returns the oldest kubelet version reported among
// group's own member nodes, using nodes as the authoritative source of
// live Node objects. This is deliberately per-group, not cluster-wide: the
// apiserver's own version (what the parent KubernetesUpgrade's StepPlan is
// computed from) is not necessarily this group's actual current version -
// e.g. this group started behind the rest of the cluster, or a previous
// upgrade paused partway through. Taking the oldest node in the group
// (rather than the newest, or an arbitrary one) is the conservative choice
// if the group is itself internally mixed-version.
func GroupCurrentVersion(nodes []corev1.Node, group DiscoveredGroup) (string, error) {
	byName := make(map[string]string, len(nodes))
	for i := range nodes {
		byName[nodes[i].Name] = nodes[i].Status.NodeInfo.KubeletVersion
	}

	var oldest string
	for _, name := range group.Nodes {
		v := byName[name]
		if v == "" {
			continue
		}
		if oldest == "" {
			oldest = v
			continue
		}
		cmp, err := k8sutil.CompareVersions(v, oldest)
		if err != nil {
			return "", fmt.Errorf("comparing versions for group %q: %w", group.Name, err)
		}
		if cmp < 0 {
			oldest = v
		}
	}
	if oldest == "" {
		return "", fmt.Errorf("group %q has no member nodes with a known kubelet version", group.Name)
	}
	return oldest, nil
}

// OldestVersionAcrossGroups returns the oldest kubelet version reported
// across ALL of groups' member nodes combined. This is what a
// KubernetesUpgrade's step plan should actually be computed from - the
// apiserver's own version is not necessarily any specific groups actual
// version (see GroupCurrentVersion), and is not necessarily the oldest
// thing in the fleet either: a group that started behind the rest of the
// cluster is exactly the case that must not be missed here, or a
// KubernetesUpgrade whose target already matches the apiservers version
// would short-circuit straight to Complete without ever looking at a
// lagging group at all. A group that cannot report a version (no member
// nodes with known kubelet versions) is skipped rather than failing the
// whole computation.
func OldestVersionAcrossGroups(nodes []corev1.Node, groups []DiscoveredGroup) (string, error) {
	var oldest string
	for _, g := range groups {
		v, err := GroupCurrentVersion(nodes, g)
		if err != nil {
			continue
		}
		if oldest == "" {
			oldest = v
			continue
		}
		cmp, err := k8sutil.CompareVersions(v, oldest)
		if err != nil {
			return "", fmt.Errorf("comparing versions across groups: %w", err)
		}
		if cmp < 0 {
			oldest = v
		}
	}
	if oldest == "" {
		return "", fmt.Errorf("no groups with a known kubelet version")
	}
	return oldest, nil
}
