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
	"os"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

// TestUnsupportedStrategy_RefusesWhatTheProviderCannotDo: an override
// that the group's adapter cannot carry out, or Replace for the control
// plane, must stop the upgrade rather than fall back to another strategy
// nobody chose.
func TestUnsupportedStrategy_RefusesWhatTheProviderCannotDo(t *testing.T) {
	registry := provider.NewRegistry()
	for _, pt := range []upgradev1alpha1.ProviderType{
		upgradev1alpha1.ProviderKubeadm,
		upgradev1alpha1.ProviderGeneric,
		upgradev1alpha1.ProviderAWSEKSManagedNodeGroup,
		upgradev1alpha1.ProviderAWSAutoScalingGroup,
	} {
		registry.Register(&fakeAdapter{providerType: pt})
	}
	override := func(s upgradev1alpha1.NodeGroupStrategy) *upgradev1alpha1.NodeGroupOverride {
		return &upgradev1alpha1.NodeGroupOverride{GroupName: "pool", Strategy: &s}
	}
	worker := func(p upgradev1alpha1.ProviderType) upgrade.DiscoveredGroup {
		return upgrade.DiscoveredGroup{Name: "pool", Role: upgradev1alpha1.RoleWorker, Provider: p}
	}
	for _, tc := range []struct {
		name     string
		group    upgrade.DiscoveredGroup
		override *upgradev1alpha1.NodeGroupOverride
		want     string
	}{
		{
			name:     "control plane replaced",
			group:    upgrade.DiscoveredGroup{Name: "pool", Role: upgradev1alpha1.RoleControlPlane, Provider: upgradev1alpha1.ProviderKubeadm},
			override: override(upgradev1alpha1.StrategyReplace),
			want:     "spec.groupOverrides[pool]: strategy Replace is not allowed for the control plane, which is always upgraded InPlace",
		},
		{
			name:     "kubeadm replaced",
			group:    worker(upgradev1alpha1.ProviderKubeadm),
			override: override(upgradev1alpha1.StrategyReplace),
			want:     "spec.groupOverrides[pool]: strategy Replace is not supported for Kubeadm groups",
		},
		{
			name:     "EKS managed node group in place",
			group:    worker(upgradev1alpha1.ProviderAWSEKSManagedNodeGroup),
			override: override(upgradev1alpha1.StrategyInPlace),
			want:     "spec.groupOverrides[pool]: strategy InPlace is not supported for AWSEKSManagedNodeGroup groups",
		},
		{name: "ASG in place", group: worker(upgradev1alpha1.ProviderAWSAutoScalingGroup), override: override(upgradev1alpha1.StrategyInPlace)},
		{name: "generic in place", group: worker(upgradev1alpha1.ProviderGeneric), override: override(upgradev1alpha1.StrategyInPlace)},
		{name: "no strategy override", group: worker(upgradev1alpha1.ProviderGeneric), override: &upgradev1alpha1.NodeGroupOverride{GroupName: "pool"}},
		{name: "no override", group: worker(upgradev1alpha1.ProviderKubeadm)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &KubernetesUpgradeReconciler{Adapters: registry}
			if got := r.unsupportedStrategy(tc.group, tc.override); got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

// TestNoAdapter_RefusesProvidersTheManagerCannotUpgrade: the manager
// registers only the providers it can upgrade. A group of any other must
// stop the upgrade before any node is touched, saying how to leave it out,
// rather than be drained and then fail or wait forever.
func TestNoAdapter_RefusesProvidersTheManagerCannotUpgrade(t *testing.T) {
	registry := provider.NewRegistry()
	registry.Register(&fakeAdapter{providerType: upgradev1alpha1.ProviderKubeadm})
	r := &KubernetesUpgradeReconciler{Adapters: registry}
	for _, p := range []upgradev1alpha1.ProviderType{
		upgradev1alpha1.ProviderAWSEKSManagedNodeGroup,
		upgradev1alpha1.ProviderAWSAutoScalingGroup,
		upgradev1alpha1.ProviderLinodeLKE,
	} {
		group := upgrade.DiscoveredGroup{Name: "pool", Role: upgradev1alpha1.RoleWorker, Provider: p}
		got := r.noAdapter(group)
		if !strings.Contains(got, string(p)+", which this operator cannot upgrade yet") ||
			!strings.Contains(got, "skip: true") {
			t.Errorf("%s: got %q, want a refusal saying how to leave the group out", p, got)
		}
		if wantHint := p == upgradev1alpha1.ProviderAWSAutoScalingGroup; strings.Contains(got,
			upgrade.ProviderOverrideAnnotation) != wantHint {
			t.Errorf("%s: %q, want the provider-override hint only for Auto Scaling Groups", p, got)
		}
	}
	if got := r.noAdapter(upgrade.DiscoveredGroup{Name: "workers", Provider: upgradev1alpha1.ProviderKubeadm}); got != "" {
		t.Errorf("refused a provider with an adapter: %q", got)
	}
}

// TestChildName_AlwaysAValidName: group names come from node labels, which
// allow characters an object name does not (an EKS node group may be named
// "batch_pool"), and the API server refuses to create a child named after
// one.
// TestDiscoverGroups_KubeadmOnAWS: the AWS cloud provider gives every node
// of a kubeadm cluster an aws:/// providerID. Where kubeadm-config exists,
// read past the cache, such nodes are upgraded as kubeadm's; elsewhere they
// stay an ambiguous Auto Scaling Group that a human has to confirm.
func TestDiscoverGroups_KubeadmOnAWS(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	nodes := []corev1.Node{
		{Name: "cp-1", Labels: map[string]string{k8sutil.ControlPlaneLabelKey: ""},
			Spec: corev1.NodeSpec{ProviderID: "aws:///eu-west-1a/i-0123456789abcdef0"}},
		{Name: "w-1", Spec: corev1.NodeSpec{ProviderID: "aws:///eu-west-1a/i-0fedcba9876543210"}},
	}
	kubeadmConfig := &corev1.ConfigMap{Name: upgrade.KubeadmConfigName, Namespace: upgrade.KubeadmConfigNamespace}
	ku := &upgradev1alpha1.KubernetesUpgrade{Name: "upgrade"}

	for _, tc := range []struct {
		name          string
		apiObjects    []client.Object
		wantProvider  upgradev1alpha1.ProviderType
		wantHeuristic bool
	}{
		{"kubeadm cluster", []client.Object{kubeadmConfig}, upgradev1alpha1.ProviderGeneric, false},
		{"no kubeadm-config", nil, upgradev1alpha1.ProviderAWSAutoScalingGroup, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &KubernetesUpgradeReconciler{
				// The cache holds no ConfigMaps: the operator cannot watch them.
				Client:    fake.NewClientBuilder().WithScheme(scheme).Build(),
				APIReader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(tc.apiObjects...).Build(),
			}
			groups, err := r.discoverGroups(context.Background(), ku, nodes)
			if err != nil {
				t.Fatal(err)
			}
			if len(groups) != 2 {
				t.Fatalf("got %d groups, want 2: %+v", len(groups), groups)
			}
			for _, g := range groups {
				if g.Provider != tc.wantProvider || g.Heuristic != tc.wantHeuristic {
					t.Errorf("group %s: provider %s, heuristic %v; want %s, %v",
						g.Name, g.Provider, g.Heuristic, tc.wantProvider, tc.wantHeuristic)
				}
			}
		})
	}
}

func TestChildName_AlwaysAValidName(t *testing.T) {
	for _, tc := range []struct{ parent, group string }{
		{"ku", "batch_pool"},
		{"ku", "Batch_Pool"},
		{"ku", "pool."},
		{strings.Repeat("k", 63), strings.Repeat("g", 63)},
		{strings.Repeat("k", 63), strings.Repeat("g_", 31) + "g"},
	} {
		name := childName(tc.parent, tc.group)
		if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
			t.Errorf("childName(%q, %q) = %q: %v", tc.parent, tc.group, name, errs)
		}
	}
	// Names that were already valid keep the name they always had, so an
	// upgrade in progress still finds its children.
	if got := childName("ku", "kubeadm-workers"); got != "ku-kubeadm-workers" {
		t.Errorf("childName changed a valid name: %q", got)
	}
	if got := childName("ku", "Workers"); got != "ku-workers" {
		t.Errorf("childName changed a name that lowercasing makes valid: %q", got)
	}
	if childName("ku", "batch_pool") == childName("ku", "batch-pool") {
		t.Errorf("two different groups got the same child name %q", childName("ku", "batch-pool"))
	}
}

func TestBuildDesiredChild_HeuristicGroupFailsClosed(t *testing.T) {
	ku := &upgradev1alpha1.KubernetesUpgrade{
		Name: "ku-1",
	}
	group := upgrade.DiscoveredGroup{
		Name:      "ng-1",
		Role:      upgradev1alpha1.RoleWorker,
		Provider:  upgradev1alpha1.ProviderAWSAutoScalingGroup,
		Heuristic: true,
		Nodes:     []string{"node-1"},
	}

	child := buildDesiredChild(ku, group, "v1.30.0", nil, nil)

	if !child.Spec.Paused {
		t.Errorf("expected a heuristically-classified group with no override to be paused by default")
	}
	if reason := child.Annotations[pausedReasonAnnotation]; reason == "" {
		t.Errorf("expected a paused-reason annotation explaining why")
	}
}

func TestBuildDesiredChild_HeuristicGroupUnpausedByExplicitStrategyOverride(t *testing.T) {
	ku := &upgradev1alpha1.KubernetesUpgrade{
		Name: "ku-1",
	}
	group := upgrade.DiscoveredGroup{
		Name:      "ng-1",
		Role:      upgradev1alpha1.RoleWorker,
		Provider:  upgradev1alpha1.ProviderAWSAutoScalingGroup,
		Heuristic: true,
		Nodes:     []string{"node-1"},
	}
	strategy := upgradev1alpha1.StrategyReplace
	override := &upgradev1alpha1.NodeGroupOverride{
		GroupName: "ng-1",
		Strategy:  &strategy,
	}

	child := buildDesiredChild(ku, group, "v1.30.0", override, nil)

	if child.Spec.Paused {
		t.Errorf("expected an explicit groupOverrides[].strategy to count as confirmation, not stay paused")
	}
	if _, ok := child.Annotations[pausedReasonAnnotation]; ok {
		t.Errorf("expected no paused-reason annotation once explicitly confirmed")
	}
}

func TestBuildDesiredChild_UnrelatedOverrideDoesNotConfirmHeuristic(t *testing.T) {
	ku := &upgradev1alpha1.KubernetesUpgrade{
		Name: "ku-1",
	}
	group := upgrade.DiscoveredGroup{
		Name:      "ng-1",
		Role:      upgradev1alpha1.RoleWorker,
		Provider:  upgradev1alpha1.ProviderAWSAutoScalingGroup,
		Heuristic: true,
		Nodes:     []string{"node-1"},
	}
	batchSize := int32(2)
	override := &upgradev1alpha1.NodeGroupOverride{
		GroupName: "ng-1",
		BatchSize: &batchSize, // unrelated to the provider/strategy guess
	}

	child := buildDesiredChild(ku, group, "v1.30.0", override, nil)

	if !child.Spec.Paused {
		t.Errorf("expected an unrelated override field to NOT count as confirming the heuristic classification")
	}
}

func TestBuildDesiredChild_NonHeuristicGroupNotPaused(t *testing.T) {
	ku := &upgradev1alpha1.KubernetesUpgrade{
		Name: "ku-1",
	}
	group := upgrade.DiscoveredGroup{
		Name:     "control-plane",
		Role:     upgradev1alpha1.RoleControlPlane,
		Provider: upgradev1alpha1.ProviderKubeadm,
		Nodes:    []string{"cp-1"},
	}

	child := buildDesiredChild(ku, group, "v1.30.0", nil, nil)

	if child.Spec.Paused {
		t.Errorf("expected a confidently-classified group to not be paused")
	}
}

// TestBuildDesiredChild_PassesTheDrainDefaultsOn: each group drains as the
// upgrade's defaults say, and a group evicts unmanaged pods only when the
// upgrade allows it.
func TestBuildDesiredChild_PassesTheDrainDefaultsOn(t *testing.T) {
	ku := &upgradev1alpha1.KubernetesUpgrade{Name: "ku-1"}
	group := upgrade.DiscoveredGroup{
		Name: "workers", Role: upgradev1alpha1.RoleWorker, Provider: upgradev1alpha1.ProviderKubeadm, Nodes: []string{"w-1"},
	}
	timeout := int32(120)
	yes := true

	child := buildDesiredChild(ku, group, "v1.30.0", nil, &upgradev1alpha1.UpgradeDefaults{})
	if child.Spec.Drain.Force || child.Spec.Drain.EvictUnmanagedPods {
		t.Errorf("drain = %+v with no defaults set, want neither force nor evictUnmanagedPods", child.Spec.Drain)
	}

	child = buildDesiredChild(ku, group, "v1.30.0", nil, &upgradev1alpha1.UpgradeDefaults{
		DrainTimeoutSeconds: &timeout, ForceDrainAfterTimeout: &yes, EvictUnmanagedPods: &yes,
	})
	if d := child.Spec.Drain; d.TimeoutSeconds == nil || *d.TimeoutSeconds != timeout || !d.Force || !d.EvictUnmanagedPods {
		t.Errorf("drain = %+v, want the timeout, force and evictUnmanagedPods from the defaults", d)
	}
}

// TestCopyTunables: every setting that may change under a running group is
// copied from the upgrade's current spec, so none of them silently waits
// for the next hop, and nothing else of the running group changes.
func TestCopyTunables(t *testing.T) {
	child := &upgradev1alpha1.NodeGroupUpgrade{Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
		TargetVersion: "v1.31.14", Strategy: upgradev1alpha1.StrategyInPlace, Nodes: []string{"w-1"}, Hold: false,
		BatchSize: ptr.To(int32(1)),
		Drain:     upgradev1alpha1.DrainPolicy{GracePeriodSeconds: ptr.To(int32(30))},
	}}
	desired := &upgradev1alpha1.NodeGroupUpgrade{Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
		TargetVersion: "v1.32.0", Strategy: upgradev1alpha1.StrategyReplace, Nodes: []string{"w-1", "w-2"}, Hold: true,
		MaxUnavailable:                   ptr.To(intstr.FromString("50%")),
		NodeReadyTimeoutSeconds:          ptr.To(int32(60)),
		ControlPlaneHealthTimeoutSeconds: ptr.To(int32(120)),
		Drain: upgradev1alpha1.DrainPolicy{
			TimeoutSeconds: ptr.To(int32(20)), Force: true, EvictUnmanagedPods: true,
		},
	}}

	if !copyTunables(child, desired) {
		t.Fatal("expected a change to be reported")
	}
	want := upgradev1alpha1.NodeGroupUpgradeSpec{
		TargetVersion: "v1.31.14", Strategy: upgradev1alpha1.StrategyInPlace, Nodes: []string{"w-1"}, Hold: false,
		MaxUnavailable:                   ptr.To(intstr.FromString("50%")),
		NodeReadyTimeoutSeconds:          ptr.To(int32(60)),
		ControlPlaneHealthTimeoutSeconds: ptr.To(int32(120)),
		Drain: upgradev1alpha1.DrainPolicy{
			GracePeriodSeconds: ptr.To(int32(30)), TimeoutSeconds: ptr.To(int32(20)), Force: true, EvictUnmanagedPods: true,
		},
	}
	if !equality.Semantic.DeepEqual(child.Spec, want) {
		t.Errorf("got spec %+v\nwant %+v", child.Spec, want)
	}
	if copyTunables(child, desired) {
		t.Error("expected no change reported when the settings already match")
	}
}

// TestCopyTunables_StoredDefaultsAreNoChange: a group the API server stored
// with the CRD's default timeouts matches an upgrade that leaves them
// unset, so it is not patched on every pass, and a group whose timeouts
// came from the upgrade goes back to the defaults once the upgrade drops
// them.
func TestCopyTunables_StoredDefaultsAreNoChange(t *testing.T) {
	ku := &upgradev1alpha1.KubernetesUpgrade{Name: "ku-1"}
	for _, group := range []upgrade.DiscoveredGroup{
		{Name: "control-plane", Role: upgradev1alpha1.RoleControlPlane, Provider: upgradev1alpha1.ProviderKubeadm, Nodes: []string{"cp-1"}},
		{Name: "workers", Role: upgradev1alpha1.RoleWorker, Provider: upgradev1alpha1.ProviderKubeadm, Nodes: []string{"w-1"}},
	} {
		for _, defaults := range []*upgradev1alpha1.UpgradeDefaults{nil, {}} {
			desired := buildDesiredChild(ku, group, "v1.30.0", nil, defaults)
			stored := desired.DeepCopy()
			stored.Spec.NodeReadyTimeoutSeconds = ptr.To(int32(upgradev1alpha1.DefaultNodeReadyTimeoutSeconds))
			stored.Spec.ControlPlaneHealthTimeoutSeconds = ptr.To(int32(upgradev1alpha1.DefaultControlPlaneHealthTimeoutSeconds))
			if copyTunables(stored, desired) {
				t.Errorf("%s with defaults %+v: a group stored with the CRD's default timeouts was reported changed", group.Name, defaults)
			}

			stored.Spec.NodeReadyTimeoutSeconds = ptr.To(int32(60))
			stored.Spec.ControlPlaneHealthTimeoutSeconds = ptr.To(int32(120))
			if !copyTunables(stored, desired) {
				t.Errorf("%s with defaults %+v: timeouts the upgrade dropped were not reported changed", group.Name, defaults)
			}
			if got := stored.Spec.NodeReadyTimeoutSeconds; got == nil || *got != upgradev1alpha1.DefaultNodeReadyTimeoutSeconds {
				t.Errorf("%s: nodeReadyTimeoutSeconds = %v, want the default", group.Name, got)
			}
			if got := stored.Spec.ControlPlaneHealthTimeoutSeconds; got == nil || *got != upgradev1alpha1.DefaultControlPlaneHealthTimeoutSeconds {
				t.Errorf("%s: controlPlaneHealthTimeoutSeconds = %v, want the default", group.Name, got)
			}
		}
	}
}

// TestWorkersLeftTooFarBehind: an upgrade that takes the control plane
// more minor versions past a worker it leaves out than a kubelet may lag
// (three from 1.28, two before) does not start, whether the worker is
// excluded, out of scope or in a skipped group. A worker it upgrades, a
// virtual kubelet, and an upgrade that leaves the control plane out are
// not held to it.
func TestWorkersLeftTooFarBehind(t *testing.T) {
	mk := func(name, version string, labels map[string]string) corev1.Node {
		return corev1.Node{
			Name:   name,
			Labels: labels,
			Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{KubeletVersion: version}},
		}
	}
	cp := mk("cp", "v1.33.4", map[string]string{k8sutil.ControlPlaneLabelKey: ""})
	cpGroup := upgrade.DiscoveredGroup{Name: "control-plane", Role: upgradev1alpha1.RoleControlPlane, Nodes: []string{"cp"}}
	windows := map[string]string{corev1.LabelOSStable: "windows"}
	skipWorkers := []upgradev1alpha1.NodeGroupOverride{{GroupName: "workers", Skip: ptr.To(true)}}

	for name, tc := range map[string]struct {
		nodes     []corev1.Node
		groups    []upgrade.DiscoveredGroup
		overrides []upgradev1alpha1.NodeGroupOverride
		target    string
		want      string
	}{
		"excluded three behind": {
			nodes: []corev1.Node{cp, mk("win", "v1.33.1", windows)}, groups: []upgrade.DiscoveredGroup{cpGroup},
			target: "v1.36.0",
		},
		"excluded four behind": {
			nodes: []corev1.Node{cp, mk("win", "v1.33.1", windows)}, groups: []upgrade.DiscoveredGroup{cpGroup},
			target: "v1.37.0", want: "node win (kubelet v1.33.1), which this upgrade leaves out as a node the operator cannot upgrade (NotLinux)",
		},
		"out of scope four behind": {
			nodes: []corev1.Node{cp, mk("w", "v1.33.1", nil)}, groups: []upgrade.DiscoveredGroup{cpGroup},
			target: "v1.37.0", want: "node w (kubelet v1.33.1), which this upgrade leaves out by its scope or a skip override",
		},
		"skipped group four behind": {
			nodes: []corev1.Node{cp, mk("w", "v1.33.1", nil)},
			groups: []upgrade.DiscoveredGroup{cpGroup,
				{Name: "workers", Role: upgradev1alpha1.RoleWorker, Nodes: []string{"w"}}},
			overrides: skipWorkers, target: "v1.37.0", want: "past node w",
		},
		"upgraded worker four behind": {
			nodes: []corev1.Node{cp, mk("w", "v1.33.1", nil)},
			groups: []upgrade.DiscoveredGroup{cpGroup,
				{Name: "workers", Role: upgradev1alpha1.RoleWorker, Nodes: []string{"w"}}},
			target: "v1.37.0",
		},
		"control plane left out": {
			nodes: []corev1.Node{cp, mk("win", "v1.30.1", windows)},
			groups: []upgrade.DiscoveredGroup{
				{Name: "workers", Role: upgradev1alpha1.RoleWorker, Nodes: []string{"w2"}}},
			target: "v1.37.0",
		},
		"virtual kubelet": {
			nodes:  []corev1.Node{cp, mk("vk", "v1.20.0-vk-azure", map[string]string{"type": "virtual-kubelet"})},
			groups: []upgrade.DiscoveredGroup{cpGroup}, target: "v1.37.0",
		},
		"two behind before 1.28": {
			nodes: []corev1.Node{cp, mk("win", "v1.25.3", windows)}, groups: []upgrade.DiscoveredGroup{cpGroup},
			target: "v1.27.0",
		},
		"three behind before 1.28": {
			nodes: []corev1.Node{cp, mk("win", "v1.24.3", windows)}, groups: []upgrade.DiscoveredGroup{cpGroup},
			target: "v1.27.0", want: "more than 2 minor versions past node win",
		},
	} {
		got, err := workersLeftTooFarBehind(tc.nodes, tc.groups, tc.overrides, tc.target)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) {
			t.Errorf("%s: got %q, want %q", name, got, tc.want)
		}
	}
}

// TestCannotStart_LimitsGroupsToWhatOneUpgradeHolds: an upgrade starts
// only with groups of up to MaxGroupNodes nodes; at a later hop a group
// may have grown to MaxGroupNodesDuringUpgrade. It covers at most
// MaxNodeGroups groups. A skipped group counts toward neither.
func TestCannotStart_LimitsGroupsToWhatOneUpgradeHolds(t *testing.T) {
	group := func(name string, nodes int) upgrade.DiscoveredGroup {
		g := upgrade.DiscoveredGroup{Name: name, Role: upgradev1alpha1.RoleWorker,
			Provider: upgradev1alpha1.ProviderKubeadm}
		for i := range nodes {
			g.Nodes = append(g.Nodes, fmt.Sprintf("%s-%04d", name, i))
		}
		return g
	}
	groups := func(n int) []upgrade.DiscoveredGroup {
		out := make([]upgrade.DiscoveredGroup, 0, n)
		for i := range n {
			out = append(out, group(fmt.Sprintf("pool-%03d", i), 1))
		}
		return out
	}
	skip := []upgradev1alpha1.NodeGroupOverride{{GroupName: "big", Skip: ptr.To(true)}}
	for _, tc := range []struct {
		name      string
		hop       int32
		overrides []upgradev1alpha1.NodeGroupOverride
		groups    []upgrade.DiscoveredGroup
		want      string
	}{
		{"start at the limit", 0, nil,
			[]upgrade.DiscoveredGroup{group("big", upgradev1alpha1.MaxGroupNodes)}, ""},
		{"start past it", 0, nil,
			[]upgrade.DiscoveredGroup{group("big", upgradev1alpha1.MaxGroupNodes+1)}, `"big" has 1001 nodes`},
		{"later hop, grown to the limit", 1, nil,
			[]upgrade.DiscoveredGroup{group("big", upgradev1alpha1.MaxGroupNodesDuringUpgrade)}, ""},
		{"later hop, grown past it", 1, nil,
			[]upgrade.DiscoveredGroup{group("big", upgradev1alpha1.MaxGroupNodesDuringUpgrade+1)},
			`"big" has 1501 nodes`},
		{"skipped group", 0, skip,
			[]upgrade.DiscoveredGroup{group("big", upgradev1alpha1.MaxGroupNodesDuringUpgrade+1), group("w", 1)}, ""},
		{"groups at the limit", 0, nil, groups(upgradev1alpha1.MaxNodeGroups), ""},
		{"groups past it", 0, nil, groups(upgradev1alpha1.MaxNodeGroups + 1), "covers 257 node groups"},
		{"groups at the limit and one skipped", 0, skip,
			append(groups(upgradev1alpha1.MaxNodeGroups), group("big", 1)), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ku := &upgradev1alpha1.KubernetesUpgrade{
				Spec:   upgradev1alpha1.KubernetesUpgradeSpec{GroupOverrides: tc.overrides},
				Status: upgradev1alpha1.KubernetesUpgradeStatus{CurrentStepIndex: tc.hop},
			}
			got := (&KubernetesUpgradeReconciler{}).cannotStart(ku, tc.groups)
			if tc.want == "" && got != "" {
				t.Errorf("refused: %s", got)
			}
			if tc.want != "" && (!strings.Contains(got, tc.want) || !strings.Contains(got, "spec.scope.nodeSelector")) {
				t.Errorf("got %q, want it to say %s and how to upgrade in parts", got, tc.want)
			}
		})
	}
}

// TestRefreshMembership_FailsOnceAGroupOutgrowsTheUpgrade: while an
// upgrade runs, a group may grow past the size it started with, as the
// autoscaler adds nodes for the pods a drain evicts, up to
// MaxGroupNodesDuringUpgrade; past that the upgrade fails rather than
// write a group its schema refuses.
func TestRefreshMembership_FailsOnceAGroupOutgrowsTheUpgrade(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = upgradev1alpha1.AddToScheme(scheme)
	for _, tc := range []struct {
		nodes       int
		wantFailure bool
	}{
		{upgradev1alpha1.MaxGroupNodesDuringUpgrade, false},
		{upgradev1alpha1.MaxGroupNodesDuringUpgrade + 1, true},
	} {
		t.Run(fmt.Sprint(tc.nodes), func(t *testing.T) {
			var objs []client.Object
			var names []string
			for i := range tc.nodes {
				name := fmt.Sprintf("w-%04d", i)
				names = append(names, name)
				objs = append(objs, &corev1.Node{Name: name})
			}
			ku := &upgradev1alpha1.KubernetesUpgrade{
				Name: "upgrade",
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.36.0"},
				Status: upgradev1alpha1.KubernetesUpgradeStatus{
					Phase:    upgradev1alpha1.PhaseWorkersUpgrade,
					StepPlan: []upgradev1alpha1.UpgradeStep{{FromVersion: "v1.35.0", ToVersion: "v1.36.0"}},
				},
			}
			child := &upgradev1alpha1.NodeGroupUpgrade{
				Name:   "upgrade-workers",
				Labels: map[string]string{parentLabelKey: ku.Name, groupLabelKey: "workers"},
				Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Nodes: names, TargetVersion: "v1.36.0",
					Provider: upgradev1alpha1.ProviderKubeadm, Role: upgradev1alpha1.RoleWorker},
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(append(objs, ku, child)...).Build()
			r := &KubernetesUpgradeReconciler{Client: c, APIReader: c, Scheme: scheme}
			_, failure, err := r.refreshMembership(context.Background(), ku)
			if err != nil {
				t.Fatal(err)
			}
			if got := failure != ""; got != tc.wantFailure {
				t.Errorf("%d nodes: failure %q, want a failure: %v", tc.nodes, failure, tc.wantFailure)
			}
		})
	}
}

// TestLatestSnapshots_KeepsTheMostRecent: status.etcdSnapshots keeps the
// last MaxEtcdSnapshots, those from the latest hops.
func TestLatestSnapshots_KeepsTheMostRecent(t *testing.T) {
	all := make([]upgradev1alpha1.EtcdSnapshot, 0, upgradev1alpha1.MaxEtcdSnapshots+3)
	for i := range upgradev1alpha1.MaxEtcdSnapshots + 3 {
		all = append(all, upgradev1alpha1.EtcdSnapshot{Node: fmt.Sprintf("cp-%02d", i)})
	}
	if got := latestSnapshots(slices.Clone(all[:upgradev1alpha1.MaxEtcdSnapshots])); len(got) != upgradev1alpha1.MaxEtcdSnapshots {
		t.Errorf("kept %d of %d", len(got), upgradev1alpha1.MaxEtcdSnapshots)
	}
	got := latestSnapshots(all)
	if len(got) != upgradev1alpha1.MaxEtcdSnapshots || got[0].Node != "cp-03" || got[len(got)-1].Node != all[len(all)-1].Node {
		t.Errorf("kept %d from %s to %s, want the last %d", len(got), got[0].Node, got[len(got)-1].Node,
			upgradev1alpha1.MaxEtcdSnapshots)
	}
}

// The generated CRDs, as config/crd/bases names them.
const (
	kubernetesUpgradeCRD = "upgrade.ningendo7.github.io_kubernetesupgrades.yaml"
	nodeGroupUpgradeCRD  = "upgrade.ningendo7.github.io_nodegroupupgrades.yaml"
)

// crdSchema is the OpenAPI schema of the generated CRD in file.
func crdSchema(t *testing.T, file string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile("../../config/crd/bases/" + file)
	if err != nil {
		t.Fatal(err)
	}
	var crd map[string]any
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		t.Fatal(err)
	}
	versions, _, _ := unstructured.NestedSlice(crd, "spec", "versions")
	version, ok := versions[0].(map[string]any)
	if !ok {
		t.Fatalf("%s has no version", file)
	}
	s, _, _ := unstructured.NestedMap(version, "schema", "openAPIV3Schema")
	return s
}

// crdField is the schema of the field at path in s.
func crdField(t *testing.T, s map[string]any, path ...string) map[string]any {
	t.Helper()
	fields := make([]string, 0, 2*len(path))
	for _, p := range path {
		fields = append(fields, "properties", p)
	}
	f, ok, _ := unstructured.NestedMap(s, fields...)
	if !ok {
		t.Fatalf("no field %s", strings.Join(path, "."))
	}
	return f
}

// TestCRDLimits_MatchTheCode: the schema refuses what the controller
// checks for first, so a group too large fails the upgrade with a reason
// instead of a write the API server rejects, nodeProgress is stored as one
// atomic value, and the timeouts the API server defaults are the ones the
// controller states for a group.
func TestCRDLimits_MatchTheCode(t *testing.T) {
	field := func(s map[string]any, path ...string) map[string]any { return crdField(t, s, path...) }
	ng := crdSchema(t, nodeGroupUpgradeCRD)
	ku := crdSchema(t, kubernetesUpgradeCRD)
	for _, tc := range []struct {
		field map[string]any
		name  string
		want  int64
	}{
		{field(ng, "spec", "nodes"), "NodeGroupUpgrade spec.nodes", upgradev1alpha1.MaxGroupNodesDuringUpgrade},
		{field(ng, "status", "nodeProgress"), "NodeGroupUpgrade status.nodeProgress",
			2 * upgradev1alpha1.MaxGroupNodesDuringUpgrade},
		{field(ku, "status", "discoveredGroups"), "status.discoveredGroups", upgradev1alpha1.MaxNodeGroups},
		{field(ku, "status", "stepPlan"), "status.stepPlan", upgrade.MaxMinorHops},
		{field(ku, "status", "etcdSnapshots"), "status.etcdSnapshots", upgradev1alpha1.MaxEtcdSnapshots},
	} {
		if got, _ := tc.field["maxItems"].(float64); int64(got) != tc.want {
			t.Errorf("%s has maxItems %v, want %d", tc.name, tc.field["maxItems"], tc.want)
		}
	}
	if got := field(ng, "status", "nodeProgress")["x-kubernetes-list-type"]; got != "atomic" {
		t.Errorf("status.nodeProgress has list type %v, want atomic", got)
	}
	for _, tc := range []struct {
		name string
		want int64
	}{
		{"nodeReadyTimeoutSeconds", upgradev1alpha1.DefaultNodeReadyTimeoutSeconds},
		{"controlPlaneHealthTimeoutSeconds", upgradev1alpha1.DefaultControlPlaneHealthTimeoutSeconds},
	} {
		if got, _ := field(ng, "spec", tc.name)["default"].(float64); int64(got) != tc.want {
			t.Errorf("NodeGroupUpgrade spec.%s has default %v, want %d", tc.name, field(ng, "spec", tc.name)["default"], tc.want)
		}
	}
}
