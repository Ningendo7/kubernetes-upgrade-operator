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
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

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
		Name: "ku-1", Namespace: "default",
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
		Name: "ku-1", Namespace: "default",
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
		Name: "ku-1", Namespace: "default",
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
		Name: "ku-1", Namespace: "default",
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
