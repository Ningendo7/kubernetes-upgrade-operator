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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	obs "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/observability"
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

	// OperatorNamespace is where the mutual-exclusion Lease lives. It must
	// be a single fixed namespace (not the KubernetesUpgrade's own
	// namespace) so upgrades in different namespaces still contend for the
	// same Lease, enforcing "only one active upgrade cluster-wide."
	OperatorNamespace string

	// Adapters runs each group's provider preflight during Prechecks (see
	// provider.Preflighter). Nil skips preflight.
	Adapters *provider.Registry

	// APIReader is passed to adapters as provider.UpgradeContext.APIReader.
	APIReader client.Reader

	// Recorder records the upgrade's progress as Events. Tests may leave
	// it unset.
	Recorder events.EventRecorder
}

const (
	pausedConditionType = "Paused"

	// kubernetesUpgradeFinalizer ensures Reconcile gets one last chance to
	// release the mutual-exclusion lease before a KubernetesUpgrade is
	// actually removed. Without it, deleting one mid-upgrade would leak
	// the lease for up to leaseDuration, blocking any real subsequent
	// upgrade cluster-wide.
	kubernetesUpgradeFinalizer = "upgrade.k8s-upgrade-operator/finalizer"
)

// +kubebuilder:rbac:groups=upgrade.k8s-upgrade-operator,resources=kubernetesupgrades,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=upgrade.k8s-upgrade-operator,resources=kubernetesupgrades/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=upgrade.k8s-upgrade-operator,resources=kubernetesupgrades/finalizers,verbs=update
// +kubebuilder:rbac:groups=upgrade.k8s-upgrade-operator,resources=nodegroupupgrades,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=upgrade.k8s-upgrade-operator,resources=nodegroupupgrades/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:urls=/version,verbs=get
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile drives a KubernetesUpgrade through its state machine:
// Pending -> Discovering -> Prechecks -> ControlPlaneUpgrade ->
// WorkersUpgrade -> Postchecks -> (loop back to Discovering for the next
// step, or) Complete/Failed.
func (r *KubernetesUpgradeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	result, err := r.reconcile(ctx, req)
	return requeueOnConflict(ctx, result, err)
}

// conflictRequeueDelay backs up the watch event that normally retries a
// reconcile after a write conflict (see requeueOnConflict).
const conflictRequeueDelay = time.Second

// requeueOnConflict turns a write conflict into a quiet requeue. Every
// status write carries the resourceVersion it was read at, so a conflict
// means this pass decided from a copy older than the object now is, such
// as a cache that had not yet caught up with the previous pass's write.
// The API server rejected the write, so nothing stale was stored; the
// right retry is the whole reconcile on fresh data, which the newer
// version's watch event triggers anyway. Reporting it as an error would
// make ERROR logs and the reconcile error metric count an expected race,
// and hide real failures among them.
func requeueOnConflict(ctx context.Context, result ctrl.Result, err error) (ctrl.Result, error) {
	if !apierrors.IsConflict(err) {
		return result, err
	}
	logf.FromContext(ctx).V(1).Info("Requeued after a write conflict", "err", err.Error())
	return ctrl.Result{RequeueAfter: conflictRequeueDelay}, nil
}

// passStatusKey carries, through one reconcile pass, the status the pass
// last saw stored (see writeStatus). It lives in the pass's context rather
// than on the reconciler so it ends with the pass and is never shared
// between objects.
type passStatusKey struct{}

// withPassStatus starts a pass that read status.
func withPassStatus[S any](ctx context.Context, status S) context.Context {
	return context.WithValue(ctx, passStatusKey{}, &status)
}

// statusPtr is a pointer to a generated status type.
type statusPtr[S any] interface {
	*S
	DeepCopy() *S
}

// writeStatus writes obj's status, which status points into, and reports
// each write that is stored to onStored with the status it replaced.
//
// A write is skipped when status equals what this pass last saw stored: a
// wait loop polling on a timer would otherwise send a write each pass that
// changes nothing and can still conflict. Every write carries the
// resourceVersion of its read, so one that succeeds replaced exactly the
// status this pass saw, and onStored sees exactly the transitions that
// were stored: none for a write that conflicted, once for its retry.
// Without a pass (a test calling a phase handler directly) it just writes.
func writeStatus[S any, P statusPtr[S]](
	ctx context.Context,
	c client.Client,
	obj client.Object,
	status P,
	onStored func(previous S),
) error {
	last, inPass := ctx.Value(passStatusKey{}).(*S)
	if inPass && equality.Semantic.DeepEqual(last, (*S)(status)) {
		return nil
	}
	if err := c.Status().Update(ctx, obj); err != nil {
		return err
	}
	if inPass {
		previous := *last
		*last = *status.DeepCopy()
		onStored(previous)
	}
	return nil
}

// updateStatus writes ku's status (see writeStatus) and records an event
// for each transition the write stored.
func (r *KubernetesUpgradeReconciler) updateStatus(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) error {
	return writeStatus(ctx, r.Client, ku, &ku.Status, func(previous upgradev1alpha1.KubernetesUpgradeStatus) {
		r.recordTransitions(ku, previous)
	})
}

// recordTransitions records an event for each transition between previous
// and ku's stored status, so a clean upgrade leaves a trail of what
// happened when, not only its failures.
func (r *KubernetesUpgradeReconciler) recordTransitions(
	ku *upgradev1alpha1.KubernetesUpgrade,
	previous upgradev1alpha1.KubernetesUpgradeStatus,
) {
	target := hopTarget(ku)
	if preflightPassed(ku.Status) && !preflightPassed(previous) {
		cond := meta.FindStatusCondition(ku.Status.Conditions, preflightConditionType)
		r.event(ku, corev1.EventTypeNormal, "PreflightPassed", "Preflight",
			"%s, for %s", cond.Message, target)
	}
	if ku.Status.Phase == previous.Phase {
		return
	}
	switch ku.Status.Phase {
	case upgradev1alpha1.PhaseDiscovering:
		if n := len(ku.Status.StepPlan); n > 0 {
			r.event(ku, corev1.EventTypeNormal, "Discovering", "Upgrade",
				"Discovering node groups for step %d of %d, to %s", ku.Status.CurrentStepIndex+1, n, target)
			return
		}
		r.event(ku, corev1.EventTypeNormal, "Discovering", "Upgrade",
			"Discovering node groups for an upgrade to %s", ku.Spec.TargetVersion)
	case upgradev1alpha1.PhasePrechecks:
		r.event(ku, corev1.EventTypeNormal, "Prechecks", "Upgrade",
			"Discovered %d node groups; checking every node before upgrading to %s",
			len(ku.Status.DiscoveredGroups), target)
	case upgradev1alpha1.PhaseControlPlaneUpgrade:
		r.event(ku, corev1.EventTypeNormal, "ControlPlaneUpgrade", "Upgrade", "Upgrading the control plane to %s", target)
	case upgradev1alpha1.PhaseWorkersUpgrade:
		r.event(ku, corev1.EventTypeNormal, "WorkersUpgrade", "Upgrade", "Upgrading worker nodes to %s", target)
	case upgradev1alpha1.PhasePostchecks:
		r.event(ku, corev1.EventTypeNormal, "Postchecks", "Upgrade", "Checking cluster health at %s", target)
	case upgradev1alpha1.PhaseComplete:
		r.event(ku, corev1.EventTypeNormal, "UpgradeCompleted", "Upgrade", "%s", ku.Status.Message)
	case upgradev1alpha1.PhaseFailed:
		r.event(ku, corev1.EventTypeWarning, "UpgradeFailed", "Upgrade", "%s", ku.Status.Message)
	case upgradev1alpha1.PhasePaused:
		r.event(ku, corev1.EventTypeWarning, "UpgradePaused", "Upgrade", "%s", ku.Status.Message)
	default:
		// Pending is where an upgrade starts, never a transition.
	}
}

// hopTarget is the version the current step upgrades to, or the final
// target before the step plan is computed.
func hopTarget(ku *upgradev1alpha1.KubernetesUpgrade) string {
	if i := int(ku.Status.CurrentStepIndex); i < len(ku.Status.StepPlan) {
		return ku.Status.StepPlan[i].ToVersion
	}
	return ku.Spec.TargetVersion
}

func preflightPassed(status upgradev1alpha1.KubernetesUpgradeStatus) bool {
	return meta.IsStatusConditionTrue(status.Conditions, preflightConditionType)
}

// event records an Event on the upgrade. Tests may leave Recorder unset.
func (r *KubernetesUpgradeReconciler) event(ku *upgradev1alpha1.KubernetesUpgrade, eventType, reason, action,
	note string, args ...any) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(ku, nil, eventType, reason, action, note, args...)
}

// reconcile does one pass of Reconcile.
func (r *KubernetesUpgradeReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var ku upgradev1alpha1.KubernetesUpgrade
	if err := r.Get(ctx, req.NamespacedName, &ku); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ctx = withPassStatus(ctx, *ku.Status.DeepCopy())

	holderID := ku.Namespace + "/" + ku.Name

	if !ku.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(&ku, kubernetesUpgradeFinalizer) {
			if err := r.releaseLease(ctx, holderID); err != nil {
				return ctrl.Result{}, err
			}
			// This is the one place we know an upgrade is genuinely done
			// with, not merely in a terminal phase - clear its metric
			// series (and its children's) so short-lived, frequently
			// recreated objects don't accumulate stale series forever.
			obs.DeleteKubernetesUpgrade(ku.Namespace, ku.Name)
			for _, g := range ku.Status.DiscoveredGroups {
				// truncateLabelValue mirrors how buildDesiredChild stamps
				// the group-name label the phase-count series are keyed by.
				obs.DeleteNodeGroupUpgrade(ku.Namespace, ku.Name, truncateLabelValue(g.Name))
			}
			controllerutil.RemoveFinalizer(&ku, kubernetesUpgradeFinalizer)
			if err := r.Update(ctx, &ku); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}

	if !controllerutil.ContainsFinalizer(&ku, kubernetesUpgradeFinalizer) {
		controllerutil.AddFinalizer(&ku, kubernetesUpgradeFinalizer)
		if err := r.Update(ctx, &ku); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	if changed := setPausedCondition(&ku); changed {
		if err := r.updateStatus(ctx, &ku); err != nil {
			return ctrl.Result{}, err
		}
	}
	if ku.Spec.Paused {
		log.V(1).Info("upgrade is paused, skipping reconciliation")
		return ctrl.Result{}, nil
	}

	switch ku.Status.Phase {
	case upgradev1alpha1.PhaseComplete, upgradev1alpha1.PhaseFailed, upgradev1alpha1.PhasePaused:
		if err := r.releaseLease(ctx, holderID); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	default:
		// An active phase; handled below once the lease is held.
	}

	// Every other phase represents an actively-running upgrade: hold (and
	// continuously renew) the mutual-exclusion lease for the whole
	// duration, not just during Prechecks - otherwise an upgrade running
	// longer than leaseDuration looks abandoned to any other
	// KubernetesUpgrade checking it, even while still legitimately active.
	acquired, err := r.acquireLease(ctx, holderID)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("acquiring upgrade lease: %w", err)
	}
	if !acquired {
		log.Info("another KubernetesUpgrade is already active, waiting")
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	switch ku.Status.Phase {
	case "", upgradev1alpha1.PhasePending:
		return r.reconcilePending(ctx, &ku)
	case upgradev1alpha1.PhaseDiscovering:
		return r.reconcileDiscovering(ctx, &ku)
	case upgradev1alpha1.PhasePrechecks:
		return r.reconcilePrechecks(ctx, &ku)
	case upgradev1alpha1.PhaseControlPlaneUpgrade:
		return r.reconcileControlPlaneUpgrade(ctx, &ku)
	case upgradev1alpha1.PhaseWorkersUpgrade:
		return r.reconcileWorkersUpgrade(ctx, &ku)
	case upgradev1alpha1.PhasePostchecks:
		return r.reconcilePostchecks(ctx, &ku)
	default:
		log.Info("unknown phase, taking no action", "phase", ku.Status.Phase)
		return ctrl.Result{}, nil
	}
}

// setPausedCondition reflects spec.paused into a status condition without
// ever touching status.phase, so pausing/unpausing never loses track of
// which real phase to resume into.
func setPausedCondition(ku *upgradev1alpha1.KubernetesUpgrade) bool {
	status := metav1.ConditionFalse
	reason := "NotPaused"
	if ku.Spec.Paused {
		status = metav1.ConditionTrue
		reason = "UserRequested"
	}
	return meta.SetStatusCondition(&ku.Status.Conditions, metav1.Condition{
		Type:    pausedConditionType,
		Status:  status,
		Reason:  reason,
		Message: "Reflects spec.paused",
	})
}

// SetupWithManager sets up the controller with the Manager.
func (r *KubernetesUpgradeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&upgradev1alpha1.KubernetesUpgrade{}).
		Owns(&upgradev1alpha1.NodeGroupUpgrade{}).
		Named("kubernetesupgrade").
		Complete(r)
}
