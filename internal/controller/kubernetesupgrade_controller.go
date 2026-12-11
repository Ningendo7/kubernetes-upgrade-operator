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
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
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

	// RestConfig is passed to adapters as provider.UpgradeContext.RestConfig.
	RestConfig *rest.Config

	// Recorder records the upgrade's progress as Events. Tests may leave
	// it unset.
	Recorder events.EventRecorder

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

const (
	pausedConditionType = "Paused"
	// waitingConditionType is True while the upgrade is queued behind
	// another one holding the mutual-exclusion lease.
	waitingConditionType = "Waiting"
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
	// orphanedConditionType is True on a group that no KubernetesUpgrade
	// owns, which is therefore not run; see parentOf.
	orphanedConditionType = "Orphaned"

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
// +kubebuilder:rbac:urls=/version,verbs=get
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// The Lease that lets one upgrade run at a time is in the operator's own
// namespace, so it needs no rule here: the leader-election Role in
// config/rbac already grants Leases there. A ClusterRole rule would also
// let the operator rewrite every other Lease, such as the nodes' heartbeats
// and the leader election of kube-controller-manager and kube-scheduler.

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
	if cond := meta.FindStatusCondition(ku.Status.Conditions, waitingConditionType); cond != nil &&
		cond.Status == metav1.ConditionTrue {
		// Again whenever the reason changes, such as from queued behind a
		// running upgrade to held back by one that failed.
		was := meta.FindStatusCondition(previous.Conditions, waitingConditionType)
		if was == nil || was.Status != metav1.ConditionTrue || was.Reason != cond.Reason {
			r.event(ku, corev1.EventTypeNormal, "Waiting", "Upgrade", "%s", cond.Message)
		}
	}
	if becameTrue(ku.Status.Conditions, previous.Conditions, drainStuckConditionType) {
		cond := meta.FindStatusCondition(ku.Status.Conditions, drainStuckConditionType)
		r.event(ku, corev1.EventTypeWarning, "DrainBlocked", "Drain", "%s", cond.Message)
	}
	if preflightPassed(ku.Status) && !preflightPassed(previous) {
		cond := meta.FindStatusCondition(ku.Status.Conditions, preflightConditionType)
		r.event(ku, corev1.EventTypeNormal, "PreflightPassed", "Preflight",
			"%s, for %s", cond.Message, target)
	}
	if becameTrue(ku.Status.Conditions, previous.Conditions, etcdSnapshotConditionType) {
		cond := meta.FindStatusCondition(ku.Status.Conditions, etcdSnapshotConditionType)
		r.event(ku, corev1.EventTypeNormal, "EtcdSnapshotTaken", "EtcdSnapshot", "%s, before %s", cond.Message, target)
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

	holderID := ku.Name

	if !ku.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(&ku, kubernetesUpgradeFinalizer) {
			if err := r.releaseLease(ctx, holderID); err != nil {
				return ctrl.Result{}, err
			}
			// This is the one place we know an upgrade is genuinely done
			// with, not merely in a terminal phase - clear its metric
			// series (and its children's) so short-lived, frequently
			// recreated objects don't accumulate stale series forever.
			obs.DeleteKubernetesUpgrade(ku.Name)
			for _, g := range ku.Status.DiscoveredGroups {
				// truncateLabelValue mirrors how buildDesiredChild stamps
				// the group-name label the phase-count series are keyed by.
				obs.DeleteNodeGroupUpgrade(ku.Name, truncateLabelValue(g.Name))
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

	if wait, err := r.mustWait(ctx, &ku, holderID); err != nil || wait {
		if err != nil {
			return ctrl.Result{}, err
		}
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

// mustWait decides whether ku may run this pass, and keeps its Waiting
// marker in step: it waits while another upgrade that stopped partway is
// still present (only before it starts; see stoppedUpgrade), and while
// another upgrade holds the mutual-exclusion lease. Every active phase
// holds and renews the lease for the whole upgrade, not only during
// Prechecks, so an upgrade running longer than leaseDuration never looks
// abandoned to another one checking it.
func (r *KubernetesUpgradeReconciler) mustWait(
	ctx context.Context,
	ku *upgradev1alpha1.KubernetesUpgrade,
	holderID string,
) (bool, error) {
	log := logf.FromContext(ctx)
	wait := func(reason, msg string) (bool, error) {
		if setWaitingCondition(ku, reason, msg) {
			if err := r.updateStatus(ctx, ku); err != nil {
				return true, err
			}
		}
		return true, nil
	}

	if notStarted(ku) {
		blocker, why, err := r.stoppedUpgrade(ctx, ku)
		if err != nil {
			return true, fmt.Errorf("checking for stopped upgrades: %w", err)
		}
		if blocker != "" {
			log.Info("Waiting for a stopped KubernetesUpgrade to be dealt with", "stopped", blocker, "state", why)
			return wait("PreviousUpgradeStopped",
				fmt.Sprintf("Waiting: %s %s. Find out why and delete it to let this upgrade start", blocker, why))
		}
	}

	acquired, err := r.acquireLease(ctx, holderID)
	if err != nil {
		return true, fmt.Errorf("acquiring upgrade lease: %w", err)
	}
	if !acquired {
		holder := r.leaseHolder(ctx)
		if holder == "" {
			holder = "another KubernetesUpgrade"
		}
		log.Info("Waiting for another KubernetesUpgrade to finish", "active", holder)
		return wait("AnotherUpgradeActive",
			fmt.Sprintf("Waiting for %s to finish: only one KubernetesUpgrade runs at a time", holder))
	}
	if clearWaitingCondition(ku) {
		if err := r.updateStatus(ctx, ku); err != nil {
			return true, err
		}
	}
	return false, nil
}

// setWaitingCondition marks an upgrade that cannot start or continue yet,
// with reason and msg saying why, so kubectl shows why nothing is
// happening. A queued upgrade that has not started shows as Pending.
// Returns whether anything changed.
func setWaitingCondition(ku *upgradev1alpha1.KubernetesUpgrade, reason, msg string) bool {
	changed := setStatusMarker(&ku.Status.Conditions, &ku.Status.Message, waitingConditionType, reason, msg)
	if ku.Status.Phase == "" {
		ku.Status.Phase = upgradev1alpha1.PhasePending
		changed = true
	}
	return changed
}

// notStarted reports whether ku has not yet begun its upgrade.
func notStarted(ku *upgradev1alpha1.KubernetesUpgrade) bool {
	return ku.Status.Phase == "" || ku.Status.Phase == upgradev1alpha1.PhasePending
}

// stoppedUpgrade names another KubernetesUpgrade that stopped partway and
// is still present, with how it stopped: it failed, the operator paused it
// for a human, or a user paused it mid-upgrade. An upgrade that has not
// started waits while one exists: whatever stopped it may stop this one
// too, and a paused one has released, or will let go of, the lease without
// finishing. Deleting it is the acknowledgement that lets this one start.
func (r *KubernetesUpgradeReconciler) stoppedUpgrade(
	ctx context.Context,
	ku *upgradev1alpha1.KubernetesUpgrade,
) (string, string, error) {
	var all upgradev1alpha1.KubernetesUpgradeList
	if err := r.List(ctx, &all); err != nil {
		return "", "", err
	}
	for i := range all.Items {
		other := &all.Items[i]
		if other.Name == ku.Name || !other.DeletionTimestamp.IsZero() {
			continue
		}
		name := other.Name
		switch {
		case other.Status.Phase == upgradev1alpha1.PhaseFailed:
			return name, "failed", nil
		case other.Status.Phase == upgradev1alpha1.PhasePaused:
			return name, "is paused", nil
		case other.Spec.Paused && !notStarted(other) && other.Status.Phase != upgradev1alpha1.PhaseComplete:
			return name, "was paused mid-upgrade", nil
		}
	}
	return "", "", nil
}

// clearWaitingCondition removes the waiting marker once the upgrade holds
// the lease.
func clearWaitingCondition(ku *upgradev1alpha1.KubernetesUpgrade) bool {
	return clearStatusMarker(&ku.Status.Conditions, &ku.Status.Message, waitingConditionType)
}

// mirrorDrainStuck copies a blocked drain from one of children onto the
// upgrade, so the KubernetesUpgrade itself says why it is not moving
// rather than only its NodeGroupUpgrade, and removes it once no child is
// blocked. Returns whether anything changed.
func mirrorDrainStuck(ku *upgradev1alpha1.KubernetesUpgrade, children ...*upgradev1alpha1.NodeGroupUpgrade) bool {
	for _, child := range children {
		cond := meta.FindStatusCondition(child.Status.Conditions, drainStuckConditionType)
		if cond != nil && cond.Status == metav1.ConditionTrue {
			return setStatusMarker(&ku.Status.Conditions, &ku.Status.Message, drainStuckConditionType, cond.Reason,
				fmt.Sprintf("Group %q: %s", child.Name, cond.Message))
		}
	}
	return clearStatusMarker(&ku.Status.Conditions, &ku.Status.Message, drainStuckConditionType)
}

// setStatusMarker sets a True condition for a state that holds an upgrade
// up without changing its phase, and puts the same text in status.message
// so it shows without reading conditions. Returns whether anything changed.
func setStatusMarker(conditions *[]metav1.Condition, message *string, condType, reason, msg string) bool {
	changed := meta.SetStatusCondition(conditions, metav1.Condition{
		Type:    condType,
		Status:  metav1.ConditionTrue,
		Reason:  reason,
		Message: msg,
	})
	if *message != msg {
		*message = msg
		changed = true
	}
	return changed
}

// clearStatusMarker removes a condition set by setStatusMarker, and its
// message unless something has written another one since.
func clearStatusMarker(conditions *[]metav1.Condition, message *string, condType string) bool {
	cond := meta.FindStatusCondition(*conditions, condType)
	if cond == nil {
		return false
	}
	if *message == cond.Message {
		*message = ""
	}
	meta.RemoveStatusCondition(conditions, condType)
	return true
}

// becameTrue reports whether condType is True in current but was not in
// previous.
func becameTrue(current, previous []metav1.Condition, condType string) bool {
	return meta.IsStatusConditionTrue(current, condType) && !meta.IsStatusConditionTrue(previous, condType)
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
