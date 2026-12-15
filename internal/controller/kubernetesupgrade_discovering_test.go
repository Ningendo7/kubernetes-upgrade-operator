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
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/validation"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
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
