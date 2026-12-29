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
	"errors"
	"fmt"
	"time"

	"golang.org/x/time/rate"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

// maxErrorBackoff caps how long a reconcile that keeps failing waits before
// it is retried. controller-runtime's default grows to over 16 minutes,
// longer than leaseDuration: an active upgrade whose reconciles failed for
// a while would stop renewing the upgrade lease, and a queued upgrade
// could take it and start alongside it.
const maxErrorBackoff = time.Minute

// rateLimiter is controller-runtime's default rate limiter with its
// per-item backoff capped at maxErrorBackoff.
func rateLimiter() workqueue.TypedRateLimiter[reconcile.Request] {
	return workqueue.NewTypedMaxOfRateLimiter(
		workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](5*time.Millisecond, maxErrorBackoff),
		&workqueue.TypedBucketRateLimiter[reconcile.Request]{Limiter: rate.NewLimiter(rate.Limit(10), 100)},
	)
}

// MaxReconcileTimeout is the longest a reconcile pass may be allowed to
// run. The active upgrade renews its lease on every pass, so a pass held up
// for longer than leaseDuration would let a queued upgrade take the lease
// and start alongside it; half of it leaves room for the retry.
const MaxReconcileTimeout = leaseDuration / 2

// runPass runs one reconcile pass, cut off after timeout when one is set,
// so that a request that never returns, such as one to an API server that
// stopped answering, holds up the object's reconciles only that long. The
// pass is then retried like any that failed.
func runPass(ctx context.Context, timeout time.Duration,
	pass func(context.Context) (ctrl.Result, error)) (ctrl.Result, error) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	result, err := pass(ctx)
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		err = fmt.Errorf("reconcile cut off after %s: %w", timeout, err)
	}
	return requeueOnConflict(ctx, result, err)
}

// controllerOptions are the options both controllers are built with.
func controllerOptions(maxConcurrentReconciles int) controller.Options {
	return controller.Options{RateLimiter: rateLimiter(), MaxConcurrentReconciles: maxConcurrentReconciles}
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

// Condition types every KubernetesUpgrade and NodeGroupUpgrade carries, in
// the convention kstatus reads (Flux, Config Sync, kpt), so those tools and
// kubectl wait --for=condition=Ready can tell when an upgrade is done.
const (
	// readyConditionType is True once the object has finished; False with
	// the reason it has not.
	readyConditionType = "Ready"
	// reconcilingConditionType is True while the object works towards
	// Ready on its own.
	reconcilingConditionType = "Reconciling"
	// stalledConditionType is True while the object cannot go on without
	// a person: it failed, or it waits for someone to confirm or change
	// something.
	stalledConditionType = "Stalled"
)

// standing is where an object stands, as its Ready, Reconciling and
// Stalled conditions summarize it.
type standing int

const (
	// standingWorking: under way, going on by itself.
	standingWorking standing = iota
	// standingDone: finished.
	standingDone
	// standingStalled: cannot go on without a person.
	standingStalled
	// standingHeld: paused by a person, and goes on once they unpause it.
	standingHeld
)

// unknownPhaseReason is the Stalled reason for an object whose stored phase
// this version of the operator does not know. The CRD admits only the
// phases of the version installed with it, so another version wrote it, as
// when the operator is rolled back past the release that added the phase.
// The object is left as it is for that version to carry on with: failing
// it would end an upgrade that version could finish.
const unknownPhaseReason = "UnknownPhase"

func unknownPhaseMessage(phase string) string {
	return fmt.Sprintf("status.phase %q is not a phase this version of the operator knows; "+
		"it changes nothing until a version that knows it runs", phase)
}

// setSummaryConditions sets Ready, Reconciling and Stalled for s, each with
// reason and message. Reconciling and Stalled are present only while True,
// which is how kstatus reads them. Returns whether anything changed.
func setSummaryConditions(conditions *[]metav1.Condition, generation int64, s standing, reason, message string) bool {
	condition := func(condType string, status metav1.ConditionStatus) metav1.Condition {
		return metav1.Condition{Type: condType, Status: status, Reason: reason, Message: message,
			ObservedGeneration: generation}
	}
	ready := metav1.ConditionFalse
	if s == standingDone {
		ready = metav1.ConditionTrue
	}
	changed := meta.SetStatusCondition(conditions, condition(readyConditionType, ready))
	for condType, on := range map[string]bool{
		reconcilingConditionType: s == standingWorking,
		stalledConditionType:     s == standingStalled,
	} {
		if on {
			changed = meta.SetStatusCondition(conditions, condition(condType, metav1.ConditionTrue)) || changed
		} else {
			changed = meta.RemoveStatusCondition(conditions, condType) || changed
		}
	}
	return changed
}

// haltedForAPerson reports whether conditions hold a Halted condition that
// only a person can lift: a deadline that has passed, or a maintenance
// window that cannot be used. Outside a window, the object goes on by
// itself once the window opens.
func haltedForAPerson(conditions []metav1.Condition) (*metav1.Condition, bool) {
	c := meta.FindStatusCondition(conditions, haltedConditionType)
	if c == nil || c.Status != metav1.ConditionTrue {
		return nil, false
	}
	return c, c.Reason == upgrade.DeadlinePassedReason || c.Reason == upgrade.InvalidMaintenanceWindowReason
}
