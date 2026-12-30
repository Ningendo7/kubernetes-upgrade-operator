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
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
)

// KubernetesUpgradeReconciler reconciles a KubernetesUpgrade object
type KubernetesUpgradeReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// DiscoveryClient reports the API server's own version - the
	// authoritative source for "what version is the cluster currently on,"
	// used to compute status.startingVersion and status.stepPlan.
	DiscoveryClient discovery.DiscoveryInterface

	// ReconcileTimeout cuts off a reconcile pass that runs longer; zero
	// means no limit. At most MaxReconcileTimeout.
	ReconcileTimeout time.Duration

	// LeaseNamespace is where the mutual-exclusion Lease lives, which
	// lets only one upgrade run at a time across the cluster. It is the
	// same for every install of the operator on a cluster, not each
	// install's own namespace.
	LeaseNamespace string

	// Adapters runs each group's provider preflight during Prechecks (see
	// provider.Preflighter). Nil skips preflight.
	Adapters *provider.Registry

	// APIReader is passed to adapters as provider.UpgradeContext.APIReader.
	APIReader client.Reader

	// RestConfig is passed to adapters as provider.UpgradeContext.RestConfig.
	RestConfig *rest.Config

	// Recorder records the upgrade's progress as Events. Tests may leave
	// it unset.
	Recorder events.EventRecorder

	// PostcheckHold is how long the checks after each hop must keep
	// passing, without a break, before the upgrade moves on (see
	// DefaultPostcheckHold). Zero moves on at the first pass.
	PostcheckHold time.Duration

	// waits measures the preflight timeout and the upgrade lease's
	// staleness by this process's own clock; see k8sutil.Sightings.
	waits k8sutil.Sightings
	// clock is time.Now unless a test sets it.
	clock func() time.Time
}

func (r *KubernetesUpgradeReconciler) now() time.Time {
	if r.clock != nil {
		return r.clock()
	}
	return time.Now()
}

// Reasons a Paused or GroupPaused condition gives for a pause.
const (
	// pausedByUser: someone set spec.paused.
	pausedByUser = "UserRequested"
	// pausedForHeuristic: the group's provider was only guessed, and the
	// group waits for a human to confirm it (see pausedReasonAnnotation).
	pausedForHeuristic = "HeuristicClassification"
)

const (
	pausedConditionType = "Paused"
	// waitingConditionType is True while the upgrade is queued behind
	// another one holding the mutual-exclusion lease.
	waitingConditionType = "Waiting"
	// settingsRejectedConditionType is True while an edit to the upgrade's
	// settings is not applied to its groups because it is invalid.
	settingsRejectedConditionType = "SettingsRejected"
	// drainStuckConditionType is True while draining a node has been
	// blocked past the drain timeout, on the group and on its upgrade.
	drainStuckConditionType = "DrainStuck"
	// waitingForControlPlaneConditionType is set on a worker group while
	// its next batch waits for a control-plane node to catch up.
	waitingForControlPlaneConditionType = "WaitingForControlPlane"
	// groupRecreatingConditionType is True on an upgrade while the
	// NodeGroupUpgrade of one of its groups, deleted by hand, has not been
	// recreated yet.
	groupRecreatingConditionType = "GroupRecreating"
	// groupPausedConditionType is True on an upgrade while one of the
	// groups it waits for is paused; see mirrorGroupPaused.
	groupPausedConditionType = "GroupPaused"
	// orphanedConditionType is True on a group that no KubernetesUpgrade
	// owns, which is therefore not run; see parentOf.
	orphanedConditionType = "Orphaned"
	// haltedConditionType is True on a group that starts no further batch;
	// see haltBeforeNextBatch.
	haltedConditionType = "Halted"

	// kubernetesUpgradeFinalizer ensures Reconcile gets one last chance to
	// release the mutual-exclusion lease before a KubernetesUpgrade is
	// actually removed. Without it, deleting one mid-upgrade would leak
	// the lease for up to leaseDuration, blocking any real subsequent
	// upgrade cluster-wide.
	kubernetesUpgradeFinalizer = "upgrade.ningendo7.github.io/finalizer"
)

// +kubebuilder:rbac:groups=upgrade.ningendo7.github.io,resources=kubernetesupgrades,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=upgrade.ningendo7.github.io,resources=kubernetesupgrades/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=upgrade.ningendo7.github.io,resources=kubernetesupgrades/finalizers,verbs=update
// +kubebuilder:rbac:groups=upgrade.ningendo7.github.io,resources=nodegroupupgrades,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=upgrade.ningendo7.github.io,resources=nodegroupupgrades/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:urls=/version,verbs=get
// +kubebuilder:rbac:groups="",resources=pods,verbs=list
// +kubebuilder:rbac:groups=apps,resources=daemonsets;deployments,verbs=get
// +kubebuilder:rbac:urls=/healthz/etcd,verbs=get
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// The Lease that lets one upgrade run at a time needs no rule here: the
// Role in config/executor/leases_role.yaml lets the operator create Leases
// in kube-system and change only its own two there. A ClusterRole rule
// would also let it rewrite every other Lease, such as the nodes'
// heartbeats and the leader election of kube-controller-manager and
// kube-scheduler.

// Reconcile drives a KubernetesUpgrade through its state machine:
// Pending -> Discovering -> Prechecks -> ControlPlaneUpgrade ->
// WorkersUpgrade -> Postchecks -> (loop back to Discovering for the next
// step, or) Complete/Failed.
func (r *KubernetesUpgradeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return runPass(ctx, r.ReconcileTimeout, func(ctx context.Context) (ctrl.Result, error) {
		return r.reconcile(ctx, req)
	})
}

// reconcile does one pass of Reconcile.
func (r *KubernetesUpgradeReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var ku upgradev1alpha1.KubernetesUpgrade
	if err := r.Get(ctx, req.NamespacedName, &ku); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ctx = withPassStatus(ctx, *ku.Status.DeepCopy())

	if !ku.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.reconcileDelete(ctx, &ku)
	}
	result, err := r.reconcileUpgrade(ctx, &ku)
	if err != nil {
		return result, err
	}
	return result, r.finishPass(ctx, &ku)
}

// reconcileUpgrade does the steps of a pass over an upgrade that is not
// being deleted.
func (r *KubernetesUpgradeReconciler) reconcileUpgrade(ctx context.Context,
	ku *upgradev1alpha1.KubernetesUpgrade) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	holderID := leaseHolderID(ku)

	publishPhase(ku)
	if added, err := r.ensureFinalizer(ctx, ku); err != nil || added {
		return ctrl.Result{}, err
	}

	if changed := setPausedCondition(ku); changed {
		if err := r.updateStatus(ctx, ku); err != nil {
			return ctrl.Result{}, err
		}
	}
	if ku.Spec.Paused {
		log.V(1).Info("KubernetesUpgrade paused, skipping reconciliation")
		return ctrl.Result{}, nil
	}
	if err := r.markBatchHold(ctx, ku); err != nil {
		return ctrl.Result{}, err
	}

	switch ku.Status.Phase {
	case upgradev1alpha1.PhaseComplete, upgradev1alpha1.PhaseFailed:
		if hold, err := r.holdLeaseForBatchesUnderWay(ctx, ku, holderID); err != nil || hold {
			if err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		if err := r.releaseLease(ctx, holderID); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	default:
		// An active phase; handled below once the lease is held.
	}

	if wait, err := r.mustWait(ctx, ku, holderID); err != nil || wait {
		if err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	switch ku.Status.Phase {
	case "", upgradev1alpha1.PhasePending:
		return r.reconcilePending(ctx, ku)
	case upgradev1alpha1.PhaseDiscovering:
		return r.reconcileDiscovering(ctx, ku)
	case upgradev1alpha1.PhasePrechecks:
		return r.reconcilePrechecks(ctx, ku)
	case upgradev1alpha1.PhaseControlPlaneUpgrade:
		return r.reconcileControlPlaneUpgrade(ctx, ku)
	case upgradev1alpha1.PhaseWorkersUpgrade:
		return r.reconcileWorkersUpgrade(ctx, ku)
	case upgradev1alpha1.PhasePostchecks:
		return r.reconcilePostchecks(ctx, ku)
	default:
		// Marked Stalled by finishPass (see unknownPhaseReason) and
		// otherwise left alone.
		log.Info("KubernetesUpgrade in unknown phase, taking no action", "phase", ku.Status.Phase)
		return ctrl.Result{}, nil
	}
}

// SetupWithManager sets up the controller with the Manager.
func (r *KubernetesUpgradeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&upgradev1alpha1.KubernetesUpgrade{}).
		Owns(&upgradev1alpha1.NodeGroupUpgrade{}).
		Named("kubernetesupgrade").
		// One at a time: the lease lets only one upgrade run, and the
		// others' passes are short.
		WithOptions(controllerOptions(1)).
		Complete(r)
}
