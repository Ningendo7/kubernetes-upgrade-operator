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
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

// nodeGroupUpgradeFinalizer gives Reconcile a chance to uncordon the nodes
// a group cordoned before the group is deleted. Deleting an upgrade, often
// a failed one, would otherwise leave those nodes unschedulable with
// nothing left to undo it.
const nodeGroupUpgradeFinalizer = "upgrade.k8s-upgrade-operator/uncordon-nodes"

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

// +kubebuilder:rbac:groups=upgrade.k8s-upgrade-operator,resources=nodegroupupgrades,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=upgrade.k8s-upgrade-operator,resources=nodegroupupgrades/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=upgrade.k8s-upgrade-operator,resources=nodegroupupgrades/finalizers,verbs=update
// +kubebuilder:rbac:groups=upgrade.k8s-upgrade-operator,resources=kubernetesupgrades,verbs=get;list;watch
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
	result, err := r.reconcile(ctx, req)
	return requeueOnConflict(ctx, result, err)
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
		return ctrl.Result{}, r.finalize(ctx, &ng)
	}
	if !controllerutil.ContainsFinalizer(&ng, nodeGroupUpgradeFinalizer) {
		// A merge patch replaces the whole finalizers list; the lock keeps
		// it from dropping a finalizer added since this copy was read.
		patch := client.MergeFromWithOptions(ng.DeepCopy(), client.MergeFromWithOptimisticLock{})
		controllerutil.AddFinalizer(&ng, nodeGroupUpgradeFinalizer)
		return ctrl.Result{}, r.Patch(ctx, &ng, patch)
	}

	recordNodeGroupPhaseCounts(&ng)

	parent, orphaned, err := r.parentOf(ctx, &ng)
	if err != nil {
		return ctrl.Result{}, err
	}
	if changed := setOrphanedCondition(&ng, orphaned); changed {
		if err := r.updateStatus(ctx, &ng); err != nil {
			return ctrl.Result{}, err
		}
	}
	if orphaned != "" {
		log.V(1).Info("group has no KubernetesUpgrade, skipping reconciliation")
		return ctrl.Result{}, nil
	}

	pausedParent := ""
	if parent.Spec.Paused {
		pausedParent = parent.Name
	}
	if changed := setNGPausedCondition(&ng, pausedParent); changed {
		if err := r.updateStatus(ctx, &ng); err != nil {
			return ctrl.Result{}, err
		}
	}
	if ng.Spec.Paused || pausedParent != "" {
		log.V(1).Info("group is paused, skipping reconciliation")
		// Time spent paused is a human's choice, not a sign of trouble, so
		// it must not count toward a precheck or verification timeout.
		if endWait(&ng) {
			return ctrl.Result{}, r.updateStatus(ctx, &ng)
		}
		return ctrl.Result{}, nil
	}
	if ng.Spec.Hold {
		log.V(1).Info("held by parent KubernetesUpgrade, waiting")
		return ctrl.Result{}, nil
	}

	// A multi-hop KubernetesUpgrade re-patches this same child's spec with
	// each new hop's targetVersion, but Server-Side Apply never touches
	// .status (a separate subresource) - so a child that completed a
	// previous hop is still sitting in status.phase=Complete with that
	// hop's stale NodeProgress. Detect that and reset before the phase
	// switch below, otherwise a completed child never picks up the next
	// hop at all.
	if needsReset(&ng) {
		log.Info("group previously completed a different target version, resetting for the new hop",
			"previousTarget", ng.Status.NodeProgress[0].ToVersion, "newTarget", ng.Spec.TargetVersion)
		ng.Status.Phase = ""
		ng.Status.Stage = ""
		ng.Status.WaitingSince = nil
		ng.Status.NodeProgress = nil
		ng.Status.UpgradedNodes = 0
		return ctrl.Result{}, r.updateStatus(ctx, &ng)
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
		log.Info("phase not yet implemented, will be handled in a future step", "phase", ng.Status.Phase)
		return ctrl.Result{}, nil
	}
}

// finalize lets the group's adapter release what it left behind (see
// provider.Abandoner), uncordons every node this group cordoned, then lets
// the group be deleted. Nodes are found by their CordonedByAnnotation rather than
// from the group's status, so a node that has since left spec.nodes is
// still released, and a node someone else cordoned is not.
func (r *NodeGroupUpgradeReconciler) finalize(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade) error {
	if !controllerutil.ContainsFinalizer(ng, nodeGroupUpgradeFinalizer) {
		return nil
	}
	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return fmt.Errorf("listing nodes to uncordon: %w", err)
	}
	if adapter, ok := r.adapterFor(ng); ok {
		uc := provider.UpgradeContext{
			Client: r.Client, Log: logf.FromContext(ctx), Group: ng,
			TargetVersion: ng.Spec.TargetVersion, RestConfig: r.RestConfig, APIReader: r.APIReader,
		}
		if err := provider.Abandon(ctx, adapter, uc); err != nil {
			return err
		}
	}
	owner := cordonOwner(ng)
	for i := range nodes.Items {
		node := &nodes.Items[i]
		if node.Annotations[k8sutil.CordonedByAnnotation] != owner {
			continue
		}
		if _, err := k8sutil.UncordonNode(ctx, r.Client, node, owner); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		logf.FromContext(ctx).Info("Uncordoned Node on deletion of its upgrade", "node", node.Name)
	}
	patch := client.MergeFromWithOptions(ng.DeepCopy(), client.MergeFromWithOptimisticLock{})
	controllerutil.RemoveFinalizer(ng, nodeGroupUpgradeFinalizer)
	return r.Patch(ctx, ng, patch)
}

func (r *NodeGroupUpgradeReconciler) adapterFor(ng *upgradev1alpha1.NodeGroupUpgrade) (provider.Adapter, bool) {
	if r.Adapters == nil {
		return nil, false
	}
	return r.Adapters.Get(ng.Spec.Provider)
}

// cordonOwner is the value a group records in k8sutil.CordonedByAnnotation
// on the nodes it cordons.
func cordonOwner(ng *upgradev1alpha1.NodeGroupUpgrade) string {
	return ng.Name
}

// event records an Event on the group. The events.k8s.io API rejects an
// Event without an action, so every call names what the controller was
// doing. Tests may leave Recorder unset.
func (r *NodeGroupUpgradeReconciler) event(ng *upgradev1alpha1.NodeGroupUpgrade, eventType, reason, action,
	note string, args ...any) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(ng, nil, eventType, reason, action, note, args...)
}

// updateStatus writes ng's status (see writeStatus) and records an event
// for each transition the write stored.
func (r *NodeGroupUpgradeReconciler) updateStatus(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade) error {
	return writeStatus(ctx, r.Client, ng, &ng.Status, func(previous upgradev1alpha1.NodeGroupUpgradeStatus) {
		r.recordTransitions(ng, previous)
	})
}

// recordTransitions records an event for each transition between previous
// and ng's stored status: the group starting, each stage, each node's
// progress, and the outcome. A clean upgrade then leaves a trail of what
// happened when, not only its failures.
func (r *NodeGroupUpgradeReconciler) recordTransitions(
	ng *upgradev1alpha1.NodeGroupUpgrade,
	previous upgradev1alpha1.NodeGroupUpgradeStatus,
) {
	current := &ng.Status
	starting := previous.Phase == "" || previous.Phase == upgradev1alpha1.NGPending
	if starting && current.Phase == upgradev1alpha1.NGDraining {
		r.event(ng, corev1.EventTypeNormal, "UpgradeStarted", "Upgrade",
			"Upgrading %d nodes to %s", len(ng.Spec.Nodes), ng.Spec.TargetVersion)
	}
	if becameTrue(current.Conditions, previous.Conditions, drainStuckConditionType) {
		cond := meta.FindStatusCondition(current.Conditions, drainStuckConditionType)
		r.event(ng, corev1.EventTypeWarning, "DrainBlocked", "Drain", "%s", cond.Message)
	}
	if current.Stage != previous.Stage && current.Stage != "" {
		r.event(ng, corev1.EventTypeNormal, "StageStarted", "Upgrade", "Started stage %s", current.Stage)
	}
	for _, np := range current.NodeProgress {
		was := ""
		if i := findNodeProgress(previous.NodeProgress, np.Name); i != -1 {
			was = previous.NodeProgress[i].Phase
		}
		if np.Phase != was {
			r.recordNodeTransition(ng, np)
		}
	}
	if current.Phase == previous.Phase {
		return
	}
	switch current.Phase {
	case upgradev1alpha1.NGComplete:
		r.event(ng, corev1.EventTypeNormal, "UpgradeCompleted", "Upgrade",
			"Upgraded %d nodes to %s", len(current.NodeProgress), ng.Spec.TargetVersion)
	case upgradev1alpha1.NGFailed:
		r.event(ng, corev1.EventTypeWarning, "UpgradeFailed", "Upgrade", "%s", current.Message)
	case upgradev1alpha1.NGPaused:
		r.event(ng, corev1.EventTypeWarning, "UpgradePaused", "Upgrade", "%s", current.Message)
	default:
		// The phases between start and outcome repeat for every batch; the
		// node events above already say what each batch did.
	}
}

func (r *NodeGroupUpgradeReconciler) recordNodeTransition(ng *upgradev1alpha1.NodeGroupUpgrade, np upgradev1alpha1.NodeProgress) {
	stage := ""
	if ng.Status.Stage != "" {
		stage = fmt.Sprintf(" (stage %s)", ng.Status.Stage)
	}
	switch np.Phase {
	case progressDraining:
		r.event(ng, corev1.EventTypeNormal, "NodeDraining", "Drain", "Draining node %s%s", np.Name, stage)
	case progressUpgrading:
		r.event(ng, corev1.EventTypeNormal, "NodeUpgrading", "Upgrade", "Upgrading node %s to %s%s",
			np.Name, np.ToVersion, stage)
	case progressUpgraded:
		r.event(ng, corev1.EventTypeNormal, "NodeUpgraded", "Upgrade", "Upgraded node %s to %s%s",
			np.Name, np.ToVersion, stage)
	case progressReady:
		r.event(ng, corev1.EventTypeNormal, "NodeReady", "Verify", "Node %s is healthy at %s%s",
			np.Name, np.ToVersion, stage)
	case progressFailed:
		r.event(ng, corev1.EventTypeWarning, "NodeFailed", "Upgrade", "Node %s failed%s: %s", np.Name, stage, np.Error)
	default:
		// Queued and Drained are steps between these, and joining or
		// leaving the group has its own events (see SyncMembership).
	}
}

// parentOf returns the KubernetesUpgrade that created the group, or why
// the group has none. Everything that keeps an upgrade safe around its
// groups happens in that KubernetesUpgrade: preflight on every node, the
// lease that keeps two upgrades apart, control plane before workers, and
// the version-skew checks. A group made by hand, or left behind by its
// upgrade, would skip all of it, so it is not run.
//
// The parent label must name the owner too: the watch that wakes a group
// when its upgrade is paused or resumed, and the wait for the control
// plane, find the upgrade and its groups by that label.
func (r *NodeGroupUpgradeReconciler) parentOf(ctx context.Context,
	ng *upgradev1alpha1.NodeGroupUpgrade) (*upgradev1alpha1.KubernetesUpgrade, string, error) {
	ref := metav1.GetControllerOf(ng)
	if ref == nil || ref.Kind != "KubernetesUpgrade" || ref.APIVersion != upgradev1alpha1.GroupVersion.String() {
		return nil, "No KubernetesUpgrade owns this group, and a group runs only as part of one, " +
			"which does the preflight, ordering and version-skew checks first. " +
			"Delete it and create a KubernetesUpgrade instead", nil
	}
	if label := ng.Labels[parentLabelKey]; label != ref.Name {
		return nil, fmt.Sprintf("The group is owned by KubernetesUpgrade %s but its %s label says %q",
			ref.Name, parentLabelKey, label), nil
	}
	var ku upgradev1alpha1.KubernetesUpgrade
	if err := r.Get(ctx, client.ObjectKey{Name: ref.Name}, &ku); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Sprintf("KubernetesUpgrade %s, which owned this group, no longer exists. "+
				"Delete the group to uncordon its nodes", ref.Name), nil
		}
		return nil, "", fmt.Errorf("getting KubernetesUpgrade %q: %w", ref.Name, err)
	}
	if ku.UID != ref.UID {
		return nil, fmt.Sprintf("KubernetesUpgrade %s, which owned this group, was deleted and created again. "+
			"Delete the group to uncordon its nodes", ref.Name), nil
	}
	return &ku, "", nil
}

// setOrphanedCondition sets the Orphaned condition while the group has no
// KubernetesUpgrade, and removes it otherwise, so a group that has one
// carries no condition about it.
func setOrphanedCondition(ng *upgradev1alpha1.NodeGroupUpgrade, orphaned string) bool {
	if orphaned == "" {
		return meta.RemoveStatusCondition(&ng.Status.Conditions, orphanedConditionType)
	}
	return meta.SetStatusCondition(&ng.Status.Conditions, metav1.Condition{
		Type:    orphanedConditionType,
		Status:  metav1.ConditionTrue,
		Reason:  "NoKubernetesUpgrade",
		Message: orphaned,
	})
}

// A group runs on its own once its parent releases its hold, so pausing
// the upgrade has to stop the groups too: otherwise the next node is
// drained and upgraded after someone paused because something looked
// wrong. pausedParent is the paused parent's name, or empty.
func setNGPausedCondition(ng *upgradev1alpha1.NodeGroupUpgrade, pausedParent string) bool {
	status := metav1.ConditionFalse
	reason := "NotPaused"
	message := "reflects spec.paused"
	switch {
	case ng.Spec.Paused:
		status = metav1.ConditionTrue
		reason = "UserRequested"
		if explanation, ok := ng.Annotations[pausedReasonAnnotation]; ok {
			reason = "HeuristicClassification"
			message = explanation
		}
	case pausedParent != "":
		status = metav1.ConditionTrue
		reason = "UpgradePaused"
		message = fmt.Sprintf("KubernetesUpgrade %s is paused", pausedParent)
	}
	return meta.SetStatusCondition(&ng.Status.Conditions, metav1.Condition{
		Type:    pausedConditionType,
		Status:  status,
		Reason:  reason,
		Message: message,
	})
}

func (r *NodeGroupUpgradeReconciler) reconcilePending(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade) (ctrl.Result, error) {
	// Picking a batch would otherwise fail on every pass, with nothing in
	// the group's status to say why.
	if ng.Spec.BatchSize == nil || *ng.Spec.BatchSize <= 0 {
		if err := upgrade.ValidateMaxUnavailable(ng.Spec.MaxUnavailable); err != nil {
			ng.Status.Phase = upgradev1alpha1.NGFailed
			ng.Status.Message = "spec: " + err.Error()
			return ctrl.Result{}, r.updateStatus(ctx, ng)
		}
	}
	// Nodes already at the target are marked finished here, before any
	// batch is picked: otherwise they are cordoned and drained, evicting
	// their workloads, only to be skipped once the upgrade step comes.
	progress, err := r.seedNodeProgress(ctx, ng.Spec.Nodes, ng.Spec.TargetVersion)
	if err != nil {
		return ctrl.Result{}, err
	}
	ng.Status.TotalNodes = int32(len(progress))
	ng.Status.NodeProgress = progress
	ng.Status.UpgradedNodes = 0
	ng.Status.Stage = ""
	ng.Status.WaitingSince = nil
	// Staging upgrades components and kubelets on the same nodes in turn;
	// a Replace group swaps whole nodes and has no such split.
	if ng.Spec.Role == upgradev1alpha1.RoleControlPlane && ng.Spec.Strategy == upgradev1alpha1.StrategyInPlace {
		if adapter, ok := r.Adapters.Get(ng.Spec.Provider); ok && provider.StagesControlPlane(adapter) {
			ng.Status.Stage = upgradev1alpha1.StageControlPlaneComponents
		}
	}
	ng.Status.Phase = upgradev1alpha1.NGDraining
	ng.Status.ObservedGeneration = ng.Generation
	return ctrl.Result{}, r.updateStatus(ctx, ng)
}

// needsReset reports whether a Complete child is stale relative to its own
// spec: seedNodeProgress sets every node's ToVersion uniformly from
// spec.targetVersion at the time a hop starts, so NodeProgress[0].ToVersion
// reflects whichever hop was last completed. A mismatch against the
// current spec.targetVersion means a new hop has begun.
func needsReset(ng *upgradev1alpha1.NodeGroupUpgrade) bool {
	if ng.Status.Phase != upgradev1alpha1.NGComplete {
		return false
	}
	if len(ng.Status.NodeProgress) == 0 {
		return false
	}
	return ng.Status.NodeProgress[0].ToVersion != ng.Spec.TargetVersion
}

// groupUIDIndex indexes NodeGroupUpgrades by UID, the value adapters put
// in provider.GroupUIDLabel on the Jobs they create.
const groupUIDIndex = "metadata.uid"

// SetupWithManager sets up the controller with the Manager.
func (r *NodeGroupUpgradeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &upgradev1alpha1.NodeGroupUpgrade{},
		groupUIDIndex, func(o client.Object) []string { return []string{string(o.GetUID())} }); err != nil {
		return fmt.Errorf("indexing NodeGroupUpgrades by UID: %w", err)
	}
	// A group waits on its executor Jobs (the upgrade itself, and the etcd
	// health checks of a control-plane precheck), and is reconciled the
	// moment one finishes. The periodic requeue stays as the fallback.
	// A group paused with its upgrade does not requeue at all, so the
	// upgrade being paused or resumed is what wakes it.
	return ctrl.NewControllerManagedBy(mgr).
		For(&upgradev1alpha1.NodeGroupUpgrade{}).
		Watches(&batchv1.Job{}, handler.EnqueueRequestsFromMapFunc(r.groupOfJob),
			builder.WithPredicates(jobFinished)).
		Watches(&upgradev1alpha1.KubernetesUpgrade{}, handler.EnqueueRequestsFromMapFunc(r.groupsOfUpgrade),
			builder.WithPredicates(pausedChanged)).
		Named("nodegroupupgrade").
		Complete(r)
}

// groupsOfUpgrade maps a KubernetesUpgrade to its NodeGroupUpgrades.
func (r *NodeGroupUpgradeReconciler) groupsOfUpgrade(ctx context.Context, obj client.Object) []reconcile.Request {
	var groups upgradev1alpha1.NodeGroupUpgradeList
	if err := r.List(ctx, &groups, client.InNamespace(obj.GetNamespace()),
		client.MatchingLabels{parentLabelKey: obj.GetName()}); err != nil {
		logf.FromContext(ctx).Error(err, "Could not list the NodeGroupUpgrades of a KubernetesUpgrade", "name", obj.GetName())
		return nil
	}
	requests := make([]reconcile.Request, 0, len(groups.Items))
	for i := range groups.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&groups.Items[i])})
	}
	return requests
}

// pausedChanged passes only the update that pauses or resumes an upgrade.
var pausedChanged = predicate.Funcs{
	CreateFunc:  func(event.CreateEvent) bool { return false },
	DeleteFunc:  func(event.DeleteEvent) bool { return false },
	GenericFunc: func(event.GenericEvent) bool { return false },
	UpdateFunc: func(e event.UpdateEvent) bool {
		before, ok1 := e.ObjectOld.(*upgradev1alpha1.KubernetesUpgrade)
		after, ok2 := e.ObjectNew.(*upgradev1alpha1.KubernetesUpgrade)
		return ok1 && ok2 && before.Spec.Paused != after.Spec.Paused
	},
}

// groupOfJob maps an executor Job to the group named by its
// provider.GroupUIDLabel, if that group still exists.
func (r *NodeGroupUpgradeReconciler) groupOfJob(ctx context.Context, obj client.Object) []reconcile.Request {
	uid := obj.GetLabels()[provider.GroupUIDLabel]
	if uid == "" {
		return nil
	}
	var groups upgradev1alpha1.NodeGroupUpgradeList
	if err := r.List(ctx, &groups, client.MatchingFields{groupUIDIndex: uid}); err != nil {
		logf.FromContext(ctx).Error(err, "Could not look up the NodeGroupUpgrade of a finished Job", "job", obj.GetName())
		return nil
	}
	requests := make([]reconcile.Request, 0, len(groups.Items))
	for i := range groups.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&groups.Items[i])})
	}
	return requests
}

// jobFinished passes only the update in which a Job completes or fails.
// Creation is left out: a group creates its own Jobs, and after a restart
// every group is reconciled anyway.
var jobFinished = predicate.Funcs{
	CreateFunc:  func(event.CreateEvent) bool { return false },
	DeleteFunc:  func(event.DeleteEvent) bool { return false },
	GenericFunc: func(event.GenericEvent) bool { return false },
	UpdateFunc: func(e event.UpdateEvent) bool {
		oldJob, okOld := e.ObjectOld.(*batchv1.Job)
		newJob, okNew := e.ObjectNew.(*batchv1.Job)
		return okOld && okNew && !jobDone(oldJob) && jobDone(newJob)
	},
}

// jobDone reports whether a Job has reached Complete or Failed.
func jobDone(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if c.Status == corev1.ConditionTrue && (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) {
			return true
		}
	}
	return false
}

// Fallbacks for groups created before the CRD defaulted these fields.
const (
	defaultNodeReadyTimeout          = 10 * time.Minute
	defaultControlPlaneHealthTimeout = 15 * time.Minute
)

func nodeReadyTimeout(ng *upgradev1alpha1.NodeGroupUpgrade) time.Duration {
	return secondsOr(ng.Spec.NodeReadyTimeoutSeconds, defaultNodeReadyTimeout)
}

func controlPlaneHealthTimeout(ng *upgradev1alpha1.NodeGroupUpgrade) time.Duration {
	return secondsOr(ng.Spec.ControlPlaneHealthTimeoutSeconds, defaultControlPlaneHealthTimeout)
}

func secondsOr(v *int32, fallback time.Duration) time.Duration {
	if v == nil || *v <= 0 {
		return fallback
	}
	return time.Duration(*v) * time.Second
}

// Polling intervals for waits nothing watched can end: a drain waiting for
// evicted pods to go, and a batch waiting for its system pods (pods are not
// cached, see ClientOptions). Both usually end within seconds, so they are
// looked at often at first. One that lasts, behind a PodDisruptionBudget or
// on a node slow to come back, is looked at less often, as each look lists
// pods and retries evictions against the API server.
const (
	fastPoll       = 5 * time.Second
	fastPollWindow = time.Minute
	slowPoll       = 15 * time.Second
)

// pollAfter is when to look again at a wait that began at since.
func pollAfter(since *metav1.Time) time.Duration {
	if since != nil && time.Since(since.Time) < fastPollWindow {
		return fastPoll
	}
	return slowPoll
}

// trackWait records the start of a wait the first time it is called and
// reports whether the wait has now lasted longer than limit. started is
// true when this call began the wait, so the caller knows status changed
// and must be persisted for the clock to survive a restart.
func (r *NodeGroupUpgradeReconciler) trackWait(ng *upgradev1alpha1.NodeGroupUpgrade, limit time.Duration) (expired, started bool, waited time.Duration) {
	now := r.now()
	if ng.Status.WaitingSince == nil {
		started = true
		ng.Status.WaitingSince = &metav1.Time{Time: now}
	}
	waited = r.waits.Since("wait/"+string(ng.UID), ng.Status.WaitingSince.Time, now)
	return waited > limit, started, waited
}

// endWait clears the wait clock; it reports whether status changed.
func endWait(ng *upgradev1alpha1.NodeGroupUpgrade) bool {
	if ng.Status.WaitingSince == nil {
		return false
	}
	ng.Status.WaitingSince = nil
	return true
}
