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
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"

	// Each registers its real adapter in provider.DefaultRegistry, which
	// fakeAdapter.SupportsStrategy consults.
	_ "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider/awsasg"
	_ "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider/awseks"
	_ "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider/generic"
	_ "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider/kubeadm"
	_ "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider/linodelke"
)

// fakeAdapter is a test-only provider.Adapter that never touches real
// infrastructure: BeginBatch is a no-op, PollBatch immediately reports
// every node as upgraded. envtest has no real kubelets to run an actual
// upgrade against, so integration tests simulate "the node came back
// healthy at the new version" by setting the synthetic Node's status
// directly; this fake adapter only skips the mechanics that would
// otherwise require a real Job running on a real host.
type fakeAdapter struct {
	providerType upgradev1alpha1.ProviderType
}

func (f *fakeAdapter) Type() upgradev1alpha1.ProviderType { return f.providerType }

// SupportsStrategy answers as the real adapter for the provider does, so
// tests see which overrides the operator would refuse.
func (f *fakeAdapter) SupportsStrategy(s upgradev1alpha1.NodeGroupStrategy) bool {
	real, ok := provider.DefaultRegistry.Get(f.providerType)
	if !ok {
		panic("no real adapter registered for provider " + string(f.providerType))
	}
	return real.SupportsStrategy(s)
}

// fakePreflightBusy makes every fake Preflight report its checks still
// running until a time, as real preflight Jobs do for tens of seconds.
var fakePreflightBusy struct {
	sync.Mutex
	until time.Time
}

func holdFakePreflight(d time.Duration) {
	fakePreflightBusy.Lock()
	defer fakePreflightBusy.Unlock()
	fakePreflightBusy.until = time.Now().Add(d)
}

func (f *fakeAdapter) Preflight(_ context.Context, _ provider.UpgradeContext) (bool, string, error) {
	fakePreflightBusy.Lock()
	defer fakePreflightBusy.Unlock()
	return !time.Now().Before(fakePreflightBusy.until), "", nil
}

func (f *fakeAdapter) Precheck(_ context.Context, _ provider.UpgradeContext) (bool, string, error) {
	return true, "", nil
}

func (f *fakeAdapter) BeginBatch(_ context.Context, _ provider.UpgradeContext, _ []corev1.Node) error {
	return nil
}

func (f *fakeAdapter) PollBatch(_ context.Context, _ provider.UpgradeContext, batch []corev1.Node) ([]provider.NodeResult, error) {
	results := make([]provider.NodeResult, 0, len(batch))
	for _, n := range batch {
		results = append(results, provider.NodeResult{NodeName: n.Name, Phase: provider.NodePhaseUpgraded})
	}
	return results, nil
}

func (f *fakeAdapter) Verify(_ context.Context, _ provider.UpgradeContext) (bool, string, error) {
	return true, "", nil
}
