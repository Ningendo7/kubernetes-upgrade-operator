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
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
)

func node(name string, labels map[string]string, providerID string) corev1.Node {
	return corev1.Node{
		Name:   name,
		Labels: labels,
		Spec:   corev1.NodeSpec{ProviderID: providerID},
	}
}

// TestDiscoverGroups_Classification: every node is in the control-plane
// group or the workers group, by its role alone, and is upgraded by the
// kubeadm adapter whatever providerID a cloud controller manager gave it.
func TestDiscoverGroups_Classification(t *testing.T) {
	cp := map[string]string{k8sutil.ControlPlaneLabelKey: ""}
	tests := []struct {
		name      string
		node      corev1.Node
		wantRole  upgradev1alpha1.NodeGroupRole
		wantGroup string
	}{
		{"control-plane node", node("cp-1", cp, ""), upgradev1alpha1.RoleControlPlane, "control-plane"},
		{"legacy master label", node("cp-1", map[string]string{k8sutil.LegacyControlPlaneLabelKey: ""}, ""),
			upgradev1alpha1.RoleControlPlane, "control-plane"},
		{"control-plane node with a providerID", node("cp-1", cp, "aws:///us-west-2b/i-0123456789abcdef0"),
			upgradev1alpha1.RoleControlPlane, "control-plane"},
		{"worker node", node("w-1", nil, ""), upgradev1alpha1.RoleWorker, "workers"},
		{"worker node with a providerID", node("w-1", nil, "kind://docker/kind/kind-worker"),
			upgradev1alpha1.RoleWorker, "workers"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			groups, err := DiscoverGroups([]corev1.Node{tt.node}, nil)
			if err != nil {
				t.Fatalf("DiscoverGroups: %v", err)
			}
			if len(groups) != 1 {
				t.Fatalf("got %d groups, want 1: %+v", len(groups), groups)
			}
			g := groups[0]
			if g.Role != tt.wantRole {
				t.Errorf("Role = %v, want %v", g.Role, tt.wantRole)
			}
			if g.Provider != upgradev1alpha1.ProviderKubeadm {
				t.Errorf("Provider = %v, want %v", g.Provider, upgradev1alpha1.ProviderKubeadm)
			}
			if g.Name != tt.wantGroup {
				t.Errorf("Name = %v, want %v", g.Name, tt.wantGroup)
			}
		})
	}
}

func TestDiscoverGroups_GroupsMultipleNodesTogether(t *testing.T) {
	cp := map[string]string{k8sutil.ControlPlaneLabelKey: ""}
	nodes := []corev1.Node{
		node("cp-2", cp, ""),
		node("cp-1", cp, "aws:///us-east-1a/i-1"),
		node("w-b", nil, "custom://w-b"),
		node("w-a", nil, ""),
	}

	groups, err := DiscoverGroups(nodes, nil)
	if err != nil {
		t.Fatalf("DiscoverGroups: %v", err)
	}
	want := []DiscoveredGroup{
		{Name: "control-plane", Role: upgradev1alpha1.RoleControlPlane,
			Provider: upgradev1alpha1.ProviderKubeadm, Nodes: []string{"cp-1", "cp-2"}},
		{Name: "workers", Role: upgradev1alpha1.RoleWorker,
			Provider: upgradev1alpha1.ProviderKubeadm, Nodes: []string{"w-a", "w-b"}},
	}
	if !reflect.DeepEqual(groups, want) {
		t.Errorf("groups %+v, want %+v (sorted)", groups, want)
	}
}

func TestDiscoverGroups_ScopeFiltersNodes(t *testing.T) {
	nodes := []corev1.Node{
		node("in-scope", map[string]string{"env": "prod"}, ""),
		node("out-of-scope", map[string]string{"env": "staging"}, ""),
	}
	scope := &upgradev1alpha1.UpgradeScope{
		NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"env": "prod"}},
	}

	groups, err := DiscoverGroups(nodes, scope)
	if err != nil {
		t.Fatalf("DiscoverGroups: %v", err)
	}
	if len(groups) != 1 || len(groups[0].Nodes) != 1 || groups[0].Nodes[0] != "in-scope" {
		t.Fatalf("got %+v, want exactly node in-scope", groups)
	}
}

// TestExclusion: the operator leaves out a node it cannot upgrade: one
// that does not run Linux, by its label or, without one, by what its
// kubelet reports, and a virtual kubelet, by its label or its taint. A
// Linux node, labelled or not, is upgraded.
func TestExclusion(t *testing.T) {
	reports := func(os string) corev1.Node {
		n := node("n", nil, "")
		n.Status.NodeInfo.OperatingSystem = os
		return n
	}
	tainted := node("n", nil, "")
	tainted.Spec.Taints = []corev1.Taint{
		{Key: "virtual-kubelet.io/provider", Value: "azure", Effect: corev1.TaintEffectNoSchedule},
	}
	linuxLabelWindowsReport := reports("windows")
	linuxLabelWindowsReport.Labels = map[string]string{corev1.LabelOSStable: "linux"}

	labelled := func(kv ...string) corev1.Node {
		labels := map[string]string{}
		for i := 0; i < len(kv); i += 2 {
			labels[kv[i]] = kv[i+1]
		}
		return node("n", labels, "")
	}
	notLinux, vk := upgradev1alpha1.ExclusionNotLinux, upgradev1alpha1.ExclusionVirtualKubelet

	for name, tc := range map[string]struct {
		node corev1.Node
		want upgradev1alpha1.ExclusionReason
	}{
		"windows label":              {labelled(corev1.LabelOSStable, "windows"), notLinux},
		"no label, reports windows":  {reports("windows"), notLinux},
		"label wins over the report": {linuxLabelWindowsReport, ""},
		"linux label":                {labelled(corev1.LabelOSStable, "linux"), ""},
		"no label, reports linux":    {reports("linux"), ""},
		"no label, reports nothing":  {node("n", nil, ""), ""},
		"virtual-kubelet label":      {labelled("type", "virtual-kubelet"), vk},
		"virtual-kubelet taint":      {tainted, vk},
		"another type label":         {labelled("type", "gpu"), ""},
	} {
		if got := Exclusion(&tc.node); got != tc.want {
			t.Errorf("%s: Exclusion = %q, want %q", name, got, tc.want)
		}
	}
}

// TestDiscoverGroups_LeavesOutNodesItCannotUpgrade: an excluded node is in
// no group, and status counts it by reason, naming the first ten by name,
// and only the nodes in scope.
func TestDiscoverGroups_LeavesOutNodesItCannotUpgrade(t *testing.T) {
	nodes := []corev1.Node{
		node("linux-1", map[string]string{corev1.LabelOSStable: "linux"}, ""),
		node("vk-1", map[string]string{"type": "virtual-kubelet"}, ""),
		node("win-other", map[string]string{corev1.LabelOSStable: "windows", "env": "staging"}, ""),
	}
	for i := 12; i > 0; i-- {
		nodes = append(nodes, node(fmt.Sprintf("win-%02d", i),
			map[string]string{corev1.LabelOSStable: "windows", "env": "prod"}, ""))
	}
	for i := range nodes {
		if nodes[i].Labels["env"] == "" {
			nodes[i].Labels["env"] = "prod"
		}
	}
	scope := &upgradev1alpha1.UpgradeScope{
		NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"env": "prod"}},
	}

	groups, err := DiscoverGroups(nodes, scope)
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 1 || !reflect.DeepEqual(groups[0].Nodes, []string{"linux-1"}) {
		t.Fatalf("groups %+v, want one holding only linux-1", groups)
	}

	excluded, err := ExcludedNodes(nodes, scope)
	if err != nil {
		t.Fatal(err)
	}
	want := []upgradev1alpha1.ExcludedNodes{
		{Reason: upgradev1alpha1.ExclusionNotLinux, NodeCount: 12, Nodes: []string{
			"win-01", "win-02", "win-03", "win-04", "win-05", "win-06", "win-07", "win-08", "win-09", "win-10"}},
		{Reason: upgradev1alpha1.ExclusionVirtualKubelet, NodeCount: 1, Nodes: []string{"vk-1"}},
	}
	if !reflect.DeepEqual(excluded, want) {
		t.Errorf("ExcludedNodes = %+v, want %+v", excluded, want)
	}
}

func nodeWithVersion(name, kubeletVersion string) corev1.Node {
	return corev1.Node{
		Name: name,
		Status: corev1.NodeStatus{
			NodeInfo: corev1.NodeSystemInfo{KubeletVersion: kubeletVersion},
		},
	}
}

// TestGroupCurrentVersion: a group's own current version must come from its actual member nodes,
// not the apiserver's version - a group that started behind the rest of
// the cluster (e.g. a previous upgrade paused partway through) has its
// own, different current version.
func TestGroupCurrentVersion(t *testing.T) {
	tests := []struct {
		name    string
		nodes   []corev1.Node
		group   DiscoveredGroup
		want    string
		wantErr bool
	}{
		{
			name:  "single node",
			nodes: []corev1.Node{nodeWithVersion("worker-1", "v1.29.15")},
			group: DiscoveredGroup{Name: "workers", Nodes: []string{"worker-1"}},
			want:  "v1.29.15",
		},
		{
			name: "mixed-version group: returns the oldest, not an arbitrary one",
			nodes: []corev1.Node{
				nodeWithVersion("worker-1", "v1.29.15"),
				nodeWithVersion("worker-2", "v1.28.15"),
				nodeWithVersion("worker-3", "v1.29.15"),
			},
			group: DiscoveredGroup{Name: "workers", Nodes: []string{"worker-1", "worker-2", "worker-3"}},
			want:  "v1.28.15",
		},
		{
			name: "ignores nodes outside the group",
			nodes: []corev1.Node{
				nodeWithVersion("worker-1", "v1.29.15"),
				nodeWithVersion("other-group-node", "v1.20.0"),
			},
			group: DiscoveredGroup{Name: "workers", Nodes: []string{"worker-1"}},
			want:  "v1.29.15",
		},
		{
			name:    "no member nodes found in the live node list",
			nodes:   []corev1.Node{nodeWithVersion("worker-1", "v1.29.15")},
			group:   DiscoveredGroup{Name: "workers", Nodes: []string{"missing-node"}},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := GroupCurrentVersion(tt.nodes, tt.group)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil (result=%q)", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}
