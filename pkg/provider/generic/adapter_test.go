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

package generic

import (
	"context"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider/kubeadm"
)

func newGenericTestClient(objs ...client.Object) client.Client {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = batchv1.AddToScheme(scheme)
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
}

// TestAdapter_SupportsInPlaceOnly: deleting a Node object does nothing to
// the machine behind it, so a generic group has no Replace.
func TestAdapter_SupportsInPlaceOnly(t *testing.T) {
	a := &Adapter{inPlace: &kubeadm.Adapter{}}
	if !a.SupportsStrategy(upgradev1alpha1.StrategyInPlace) {
		t.Errorf("expected Generic to support InPlace")
	}
	if a.SupportsStrategy(upgradev1alpha1.StrategyReplace) {
		t.Errorf("expected Generic not to support Replace")
	}
}

// TestAdapter_InPlace_HasKubeadmSafeguards: an InPlace group runs the
// kubeadm executor, so it is preflighted, staged and cleaned up like a
// kubeadm group.
func TestAdapter_InPlace_HasKubeadmSafeguards(t *testing.T) {
	ctx := context.Background()
	node := &corev1.Node{Name: "worker-1", Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{
		Architecture: "amd64", KubeletVersion: "v1.30.14",
	}}}
	group := func(s upgradev1alpha1.NodeGroupStrategy) *upgradev1alpha1.NodeGroupUpgrade {
		return &upgradev1alpha1.NodeGroupUpgrade{
			Name: "group", UID: "group-uid",
			Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
				Strategy: s, Role: upgradev1alpha1.RoleWorker, Nodes: []string{node.Name},
			},
		}
	}
	countJobs := func(c client.Client) int {
		var jobs batchv1.JobList
		if err := c.List(ctx, &jobs); err != nil {
			t.Fatalf("listing jobs: %v", err)
		}
		return len(jobs.Items)
	}
	a := &Adapter{inPlace: &kubeadm.Adapter{}}

	if !provider.StagesControlPlane(a) {
		t.Error("expected an InPlace control plane to be staged as for kubeadm")
	}

	kubeadmConfig := &corev1.ConfigMap{
		Name: "kubeadm-config", Namespace: "kube-system",
		Data: map[string]string{"ClusterConfiguration": "kind: ClusterConfiguration\n"},
	}

	// A providerID the operator does not recognise makes a group Generic,
	// whatever set the cluster up. One kubeadm did not set up has no
	// kubeadm-config, and is refused before any preflight Job runs.
	t.Run("a cluster kubeadm did not set up is refused", func(t *testing.T) {
		c := newGenericTestClient(node.DeepCopy())
		g := group(upgradev1alpha1.StrategyInPlace)
		g.Spec.Provider = upgradev1alpha1.ProviderGeneric
		uc := provider.UpgradeContext{Client: c, Group: g, TargetVersion: "v1.31.14"}
		done, failure, err := provider.Preflight(ctx, a, uc)
		if err != nil || !done || !strings.Contains(failure, "kube-system/kubeadm-config does not exist") ||
			!strings.Contains(failure, "Generic") {
			t.Fatalf("got (%v, %q, %v), want a refusal naming kubeadm-config and the Generic provider", done, failure, err)
		}
		if n := countJobs(c); n != 0 {
			t.Errorf("expected no preflight job, got %d", n)
		}
	})

	t.Run("InPlace is preflighted and its jobs stopped on abandon", func(t *testing.T) {
		c := newGenericTestClient(node.DeepCopy(), kubeadmConfig.DeepCopy())
		uc := provider.UpgradeContext{Client: c, Group: group(upgradev1alpha1.StrategyInPlace), TargetVersion: "v1.31.14"}
		done, _, err := provider.Preflight(ctx, a, uc)
		if err != nil {
			t.Fatal(err)
		}
		if done || countJobs(c) != 1 {
			t.Fatalf("expected a running preflight job, got done=%v jobs=%d", done, countJobs(c))
		}
		if _, err := provider.Abandon(ctx, a, uc); err != nil {
			t.Fatal(err)
		}
		if n := countJobs(c); n != 0 {
			t.Errorf("expected abandon to stop the preflight job, %d left", n)
		}
	})

	t.Run("a control plane is checked after each hop", func(t *testing.T) {
		g := group(upgradev1alpha1.StrategyInPlace)
		g.Spec.Role = upgradev1alpha1.RoleControlPlane
		uc := provider.UpgradeContext{Client: newGenericTestClient(), Group: g, TargetVersion: "v1.31.14"}
		if healthy, _, err := provider.Postcheck(ctx, a, uc); err == nil || healthy {
			t.Errorf("got (%v, %v), want kubeadm's checks to refuse a control plane they cannot reach", healthy, err)
		}
	})
}

func TestAdapter_InPlace_DelegatesToKubeadmExecutor(t *testing.T) {
	c := newGenericTestClient()
	a := &Adapter{inPlace: &kubeadm.Adapter{}}
	group := &upgradev1alpha1.NodeGroupUpgrade{
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
			Strategy: upgradev1alpha1.StrategyInPlace,
			Role:     upgradev1alpha1.RoleWorker,
		},
	}
	uc := provider.UpgradeContext{Client: c, Group: group, TargetVersion: "v1.30.0"}
	batch := []corev1.Node{{
		Name:   "worker-1",
		Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{Architecture: "amd64"}},
	}}

	if err := a.BeginBatch(context.Background(), uc, batch); err != nil {
		t.Fatalf("BeginBatch: %v", err)
	}

	var jobs batchv1.JobList
	if err := c.List(context.Background(), &jobs); err != nil {
		t.Fatalf("listing jobs: %v", err)
	}
	if len(jobs.Items) != 1 {
		t.Fatalf(
			"expected InPlace BeginBatch to delegate to the kubeadm executor and create 1 Job, got %d",
			len(jobs.Items),
		)
	}
}
