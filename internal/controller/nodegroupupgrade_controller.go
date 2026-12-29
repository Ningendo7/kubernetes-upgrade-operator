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
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
)

// nodeGroupUpgradeFinalizer gives Reconcile a chance to uncordon the nodes
// a group cordoned before the group is deleted. Deleting an upgrade, often
// a failed one, would otherwise leave those nodes unschedulable with
// nothing left to undo it.
const nodeGroupUpgradeFinalizer = "upgrade.ningendo7.github.io/uncordon-nodes"

// NodeProgress phases, in the order a node moves through them. Empty means
// the node has not started this pass.
const (
	// progressQueued: picked for a components-stage batch, which neither
	// drains the node nor cordons it.
	progressQueued = "Queued"
	// progressDraining: picked for a batch; being cordoned and drained.
	progressDraining = "Draining"
	// progressDrained: drained and waiting for its upgrade to start.
	progressDrained = "Drained"
	// progressUpgrading: the provider is upgrading the node.
	progressUpgrading = "Upgrading"
	// progressUpgraded: the provider finished; verification is next.
	progressUpgraded = "Upgraded"
	// progressReady: the node was upgraded and verified in this pass.
	progressReady = "Ready"
	// progressFailed: the provider reported the node's upgrade failed.
	progressFailed = "Failed"
)

// NodeGroupUpgradeReconciler reconciles a NodeGroupUpgrade object
type NodeGroupUpgradeReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// Adapters is injectable so tests can register fake adapters,
	// completely isolated from provider.DefaultRegistry.
	Adapters   *provider.Registry
	Recorder   events.EventRecorder
	RestConfig *rest.Config

	// APIReader reads from the API server without the cache; passed to
	// adapters as provider.UpgradeContext.APIReader. Nil in tests means
	// adapters read through Client.
	APIReader client.Reader

	// MaxConcurrentReconciles is how many groups are reconciled at once.
	// Worker groups upgrade in parallel, so with one at a time a long pass
	// of one group, such as a drain of many pods, holds up all the others.
	// Zero means one. A group is never reconciled twice at once.
	MaxConcurrentReconciles int

	// ReconcileTimeout cuts off a reconcile pass that runs longer; zero
	// means no limit. At most MaxReconcileTimeout.
	ReconcileTimeout time.Duration

	// LeaseNamespace holds the upgrade lease, which a group's upgrade
	// must hold for the group to start a batch. Empty skips that check,
	// for tests that run a group on its own.
	LeaseNamespace string

	// SelfPod identifies the operator's own pod (from the downward API),
	// which draining always leaves in place - see k8sutil.DrainOptions.
	// Empty when unknown, e.g. running outside the cluster.
	SelfPod types.NamespacedName

	// prechecks holds, per group UID, the batch whose precheck passed just
	// before it was cordoned (a precheckPass), so a quick drain does not
	// have to wait for a second precheck. See precheckReuseWindow.
	prechecks sync.Map

	// waits measures the drain and readiness timeouts by this process's
	// own clock; see k8sutil.Sightings.
	waits k8sutil.Sightings
	// clock is time.Now unless a test sets it.
	clock func() time.Time
}

func (r *NodeGroupUpgradeReconciler) now() time.Time {
	if r.clock != nil {
		return r.clock()
	}
	return time.Now()
}

// +kubebuilder:rbac:groups=upgrade.ningendo7.github.io,resources=nodegroupupgrades,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=upgrade.ningendo7.github.io,resources=nodegroupupgrades/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=upgrade.ningendo7.github.io,resources=nodegroupupgrades/finalizers,verbs=update
// +kubebuilder:rbac:groups=upgrade.ningendo7.github.io,resources=kubernetesupgrades,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups="",resources=pods/eviction,verbs=create
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=daemonsets,verbs=get;list;watch
// +kubebuilder:rbac:urls=/healthz/etcd,verbs=get
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Jobs are granted by a Role in the executor namespace only (see
// config/executor/executor_jobs_role.yaml), not here. A Job's pod runs as
// any ServiceAccount of its namespace, so creating Jobs cluster-wide would
// let the operator borrow the permissions of every ServiceAccount in the
// cluster. The ServiceAccounts of the executor namespace have none.

// Reconcile drives a NodeGroupUpgrade through its state machine:
// Pending -> Draining -> Upgrading -> Verifying -> (loop back to Draining
// for the next batch, or) Complete/Failed.
func (r *NodeGroupUpgradeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return runPass(ctx, r.ReconcileTimeout, func(ctx context.Context) (ctrl.Result, error) {
		return r.reconcile(ctx, req)
	})
}

// reconcile does one pass of Reconcile.
func (r *NodeGroupUpgradeReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var ng upgradev1alpha1.NodeGroupUpgrade
	if err := r.Get(ctx, req.NamespacedName, &ng); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ctx = withPassStatus(ctx, *ng.Status.DeepCopy())

	if !ng.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, &ng)
	}
	if added, err := r.ensureFinalizer(ctx, &ng); err != nil || added {
		return ctrl.Result{}, err
	}

	recordNodeGroupPhaseCounts(&ng)

	if run, err := r.mayRun(ctx, &ng); err != nil || !run {
		return ctrl.Result{}, err
	}
	// Before the phase switch: a group that completed the previous hop
	// would otherwise never start the next one.
	if reset, err := r.resetForNewHop(ctx, &ng); err != nil || reset {
		return ctrl.Result{}, err
	}

	if changed, err := r.observeSpec(ctx, &ng); err != nil || changed {
		if err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.updateStatus(ctx, &ng)
	}

	switch ng.Status.Phase {
	case "", upgradev1alpha1.NGPending:
		return r.reconcilePending(ctx, &ng)
	case upgradev1alpha1.NGDraining:
		return r.reconcileDraining(ctx, &ng)
	case upgradev1alpha1.NGUpgrading:
		return r.reconcileUpgrading(ctx, &ng)
	case upgradev1alpha1.NGVerifying:
		return r.reconcileVerifying(ctx, &ng)
	case upgradev1alpha1.NGComplete, upgradev1alpha1.NGFailed, upgradev1alpha1.NGPaused:
		return ctrl.Result{}, nil
	default:
		// Marked Stalled (see unknownPhaseReason) and otherwise left alone.
		log.Info("NodeGroupUpgrade in unknown phase, taking no action", "phase", ng.Status.Phase)
		return ctrl.Result{}, r.updateStatus(ctx, &ng)
	}
}

func (r *NodeGroupUpgradeReconciler) adapterFor(ng *upgradev1alpha1.NodeGroupUpgrade) (provider.Adapter, bool) {
	if r.Adapters == nil {
		return nil, false
	}
	return r.Adapters.Get(ng.Spec.Provider)
}

// SetupWithManager sets up the controller with the Manager.
func (r *NodeGroupUpgradeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &upgradev1alpha1.NodeGroupUpgrade{},
		groupUIDIndex, func(o client.Object) []string { return []string{string(o.GetUID())} }); err != nil {
		return fmt.Errorf("indexing NodeGroupUpgrades by UID: %w", err)
	}
	// A group waits on its executor Jobs (the upgrade itself, and the etcd
	// health checks of a control-plane precheck), and is reconciled the
	// moment one finishes. The periodic requeue stays as the fallback.
	// A group paused with its upgrade, or held by its deadline, does not
	// requeue at all, so an edit to the upgrade's pause, deadline or
	// maintenance window is what wakes it.
	return ctrl.NewControllerManagedBy(mgr).
		For(&upgradev1alpha1.NodeGroupUpgrade{}).
		Watches(&batchv1.Job{}, handler.EnqueueRequestsFromMapFunc(r.groupOfJob),
			builder.WithPredicates(jobFinished)).
		Watches(&upgradev1alpha1.KubernetesUpgrade{}, handler.EnqueueRequestsFromMapFunc(r.groupsOfUpgrade),
			builder.WithPredicates(holdChanged)).
		Named("nodegroupupgrade").
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Complete(r)
}
