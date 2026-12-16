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

package provider

import (
	"context"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
)

// UpgradeContext carries the shared, non-node-specific inputs an adapter
// needs to act on a NodeGroupUpgrade.
type UpgradeContext struct {
	Client        client.Client
	Log           logr.Logger
	Group         *upgradev1alpha1.NodeGroupUpgrade
	TargetVersion string

	// RestConfig lets an adapter reach cluster components directly by
	// address (e.g. a control-plane node's own apiserver instance,
	// bypassing any load balancer) - see pkg/provider/kubeadm's Precheck.
	RestConfig *rest.Config

	// APIReader reads straight from the API server, bypassing the
	// informer cache. An adapter that creates or replaces an object and
	// reads it back in the same reconcile uses it, so it never acts on a
	// stale or not-yet-seen copy. Nil means use Client.
	APIReader client.Reader

	// PreflightNodes, when set, limits Preflight to these nodes: ones that
	// joined after the upgrade started and are not in Group.Spec.Nodes yet.
	// By then the group's first node has started, so none of them is the
	// one that performs a cluster-wide step (kubeadm's "upgrade apply").
	PreflightNodes []string
}

// GroupUIDLabel is set, to the group's UID, on every Job an adapter
// creates for a NodeGroupUpgrade. The controller watches those Jobs and
// reconciles their group as soon as one finishes, instead of noticing on
// its next poll.
const GroupUIDLabel = "upgrade.k8s-upgrade-operator/group-uid"

// Reader returns APIReader, or Client when it is not set.
func (uc UpgradeContext) Reader() client.Reader {
	if uc.APIReader != nil {
		return uc.APIReader
	}
	return uc.Client
}

// NodePhase is a single node's progress within an adapter's batch
// operation, independent of the NodeGroupUpgrade's own phase.
type NodePhase string

const (
	NodePhaseInProgress NodePhase = "InProgress"
	NodePhaseUpgraded   NodePhase = "Upgraded"
	NodePhaseFailed     NodePhase = "Failed"
)

// NodeResult reports one node's outcome from a PollBatch call.
type NodeResult struct {
	NodeName string
	Phase    NodePhase
	Error    error
}

// Adapter implements the actual upgrade mechanics for one ProviderType.
// Every method must be safe to call repeatedly (idempotent) since the
// NodeGroupUpgrade controller drives these from a reconcile loop, not a
// single blocking call.
type Adapter interface {
	// Type identifies which ProviderType this adapter handles.
	Type() upgradev1alpha1.ProviderType

	// SupportsStrategy reports whether this adapter can execute the given
	// strategy at all (e.g. a managed-node-group adapter only supports
	// Replace, never InPlace).
	SupportsStrategy(s upgradev1alpha1.NodeGroupStrategy) bool

	// Precheck reports whether the group is in a state where a batch can
	// safely begin (e.g. control-plane health, cloud API reachability).
	Precheck(ctx context.Context, uc UpgradeContext) (ready bool, reason string, err error)

	// BeginBatch starts upgrading the given batch of already-drained
	// nodes. It should return quickly (e.g. after creating a Job or
	// calling a cloud API) rather than blocking until the batch finishes.
	BeginBatch(ctx context.Context, uc UpgradeContext, batch []corev1.Node) error

	// PollBatch reports current progress for a batch previously started
	// with BeginBatch. Called repeatedly until every node in the batch
	// reaches a terminal NodePhase. The group records a batch as started
	// before it calls BeginBatch, so PollBatch must start any of the
	// batch's work it does not find, as for a BeginBatch that never ran.
	PollBatch(ctx context.Context, uc UpgradeContext, batch []corev1.Node) ([]NodeResult, error)

	// Verify performs any provider-specific post-upgrade validation for
	// the group as a whole, beyond the generic node-ready/version checks
	// the controller already performs via pkg/k8sutil.
	Verify(ctx context.Context, uc UpgradeContext) (verified bool, reason string, err error)
}

// StagedControlPlane is implemented by adapters that upgrade an InPlace
// control-plane group in two passes (see upgradev1alpha1.UpgradeStage):
// first the control-plane components on every node, then each node's
// kubelet. Their BeginBatch, PollBatch and Verify act on the stage in
// uc.Group.Status.Stage.
type StagedControlPlane interface {
	StagesControlPlane() bool
}

// StagesControlPlane reports whether adapter a upgrades control-plane
// groups in two passes.
func StagesControlPlane(a Adapter) bool {
	s, ok := a.(StagedControlPlane)
	return ok && s.StagesControlPlane()
}

// Preflighter is implemented by adapters that can check, before the
// upgrade touches any node, that every node of a group will accept it.
// Precheck answers "may the next batch start now" and runs batch by batch,
// so a node that is going to refuse the upgrade is otherwise only found
// when its turn comes, possibly after other nodes have already changed.
//
// Preflight is called repeatedly until done. done is false while checks
// are still running. Once done, an empty failure means every node passed;
// otherwise failure says which nodes would refuse and why. Preflight must
// not change any node.
type Preflighter interface {
	Preflight(ctx context.Context, uc UpgradeContext) (done bool, failure string, err error)
}

// Preflight calls a's Preflight if it has one. An adapter without one has
// nothing to check, which counts as passing.
func Preflight(ctx context.Context, a Adapter, uc UpgradeContext) (done bool, failure string, err error) {
	if p, ok := a.(Preflighter); ok {
		return p.Preflight(ctx, uc)
	}
	return true, "", nil
}

// EtcdSnapshotter is implemented by adapters whose control-plane upgrade
// changes the cluster's own etcd, so it can be saved first. SnapshotEtcd
// saves etcd under name on each node of uc.Group that runs a member, and
// is called repeatedly until done. failure says why a snapshot could not
// be taken; the upgrade then stops before any node changes. A cluster
// whose etcd runs elsewhere has nothing to save, which is done with no
// snapshots.
type EtcdSnapshotter interface {
	SnapshotEtcd(ctx context.Context, uc UpgradeContext, name string) (
		done bool, snapshots []upgradev1alpha1.EtcdSnapshot, failure string, err error)
}

// SnapshotEtcd calls a's SnapshotEtcd if it has one. An adapter without
// one has no etcd of its own to save, which is done with no snapshots.
func SnapshotEtcd(ctx context.Context, a Adapter, uc UpgradeContext, name string) (
	bool, []upgradev1alpha1.EtcdSnapshot, string, error) {
	if s, ok := a.(EtcdSnapshotter); ok {
		return s.SnapshotEtcd(ctx, uc, name)
	}
	return true, nil, "", nil
}

// Postchecker is implemented by adapters whose upgrade changes more than
// each node: a cluster-wide component such as the API servers, etcd or an
// add-on the control-plane upgrade rolls. Postcheck runs once a hop has
// upgraded every group, and reports whether what the hop changed outside
// the nodes is healthy at uc.TargetVersion. It is called repeatedly, so a
// check that has not passed yet says why in reason, and must not change
// anything.
type Postchecker interface {
	Postcheck(ctx context.Context, uc UpgradeContext) (healthy bool, reason string, err error)
}

// Postcheck calls a's Postcheck if it has one. An adapter without one
// changes nothing beyond the nodes the controller already checks.
func Postcheck(ctx context.Context, a Adapter, uc UpgradeContext) (bool, string, error) {
	if p, ok := a.(Postchecker); ok {
		return p.Postcheck(ctx, uc)
	}
	return true, "", nil
}

// Abandoner is implemented by adapters that leave resources behind for a
// group, such as executor Jobs, that must not outlive it. Abandon runs
// when the group is deleted. It must stop work that can no longer finish
// or that nobody is waiting for, without interrupting work still running
// on a live node: killing a host upgrade halfway is worse than letting it
// complete. running names the nodes where it left such work running; they
// stay cordoned until it ends, so nothing is scheduled onto a node about
// to have its kubelet replaced and restarted.
type Abandoner interface {
	Abandon(ctx context.Context, uc UpgradeContext) (running []string, err error)
}

// Abandon calls a's Abandon if it has one.
func Abandon(ctx context.Context, a Adapter, uc UpgradeContext) ([]string, error) {
	if ab, ok := a.(Abandoner); ok {
		return ab.Abandon(ctx, uc)
	}
	return nil, nil
}
