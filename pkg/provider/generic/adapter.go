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

	corev1 "k8s.io/api/core/v1"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider/kubeadm"
)

// Adapter implements provider.Adapter for nodes that none of the
// operator's more specific providers recognise. It upgrades them InPlace
// with the kubeadm adapter's executor: with no cloud API to call, the
// mechanics ("mutate the host directly") are the same for any such node.
//
// It has no Replace. Deleting a Node object does nothing to the machine
// behind it, and without a provider that recreates that machine at the
// new version, its kubelet would register again at the old one.
type Adapter struct {
	inPlace *kubeadm.Adapter
}

func init() {
	provider.DefaultRegistry.Register(&Adapter{inPlace: &kubeadm.Adapter{}})
}

func (a *Adapter) Type() upgradev1alpha1.ProviderType { return upgradev1alpha1.ProviderGeneric }

func (a *Adapter) SupportsStrategy(s upgradev1alpha1.NodeGroupStrategy) bool {
	return s == upgradev1alpha1.StrategyInPlace
}

func (a *Adapter) Precheck(ctx context.Context, uc provider.UpgradeContext) (bool, string, error) {
	return a.inPlace.Precheck(ctx, uc)
}

func (a *Adapter) BeginBatch(ctx context.Context, uc provider.UpgradeContext, batch []corev1.Node) error {
	return a.inPlace.BeginBatch(ctx, uc, batch)
}

func (a *Adapter) PollBatch(
	ctx context.Context,
	uc provider.UpgradeContext,
	batch []corev1.Node,
) ([]provider.NodeResult, error) {
	return a.inPlace.PollBatch(ctx, uc, batch)
}

func (a *Adapter) Verify(ctx context.Context, uc provider.UpgradeContext) (bool, string, error) {
	return a.inPlace.Verify(ctx, uc)
}

// The kubeadm executor needs everything the kubeadm adapter does around
// it, not only the batch steps: the preflight and etcd snapshot before any
// node changes, the staged control plane (see kubeadm.Adapter.StagesControlPlane), the
// checks after each hop, and stopping executor Jobs when the group is
// deleted. Without them a kubeadm
// cluster whose nodes carry a providerID (any cloud controller manager
// sets one) would be upgraded unchecked, one control-plane node at a time
// end to end.

// Preflight runs kubeadm's preflight.
func (a *Adapter) Preflight(ctx context.Context, uc provider.UpgradeContext) (bool, string, error) {
	return a.inPlace.Preflight(ctx, uc)
}

// SnapshotEtcd saves kubeadm's etcd before the control plane changes.
func (a *Adapter) SnapshotEtcd(ctx context.Context, uc provider.UpgradeContext, name string) (
	bool, []upgradev1alpha1.EtcdSnapshot, string, error) {
	return a.inPlace.SnapshotEtcd(ctx, uc, name)
}

// Postcheck checks what kubeadm's control-plane upgrade changed beyond
// the nodes.
func (a *Adapter) Postcheck(ctx context.Context, uc provider.UpgradeContext) (bool, string, error) {
	return a.inPlace.Postcheck(ctx, uc)
}

// StagesControlPlane is true as for kubeadm.
func (a *Adapter) StagesControlPlane() bool { return a.inPlace.StagesControlPlane() }

// Abandon stops the group's executor Jobs.
func (a *Adapter) Abandon(ctx context.Context, uc provider.UpgradeContext) ([]string, error) {
	return a.inPlace.Abandon(ctx, uc)
}
