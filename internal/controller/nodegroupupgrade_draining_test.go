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
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

func newDrainingTestReconciler(objs ...client.Object) *NodeGroupUpgradeReconciler {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	return &NodeGroupUpgradeReconciler{Client: c}
}

func ngWithStartedNode(startedAt time.Time, force bool, timeoutSeconds *int32) *upgradev1alpha1.NodeGroupUpgrade {
	started := metav1.NewTime(startedAt)
	return &upgradev1alpha1.NodeGroupUpgrade{
		Name: "ng-1",
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
			Drain: upgradev1alpha1.DrainPolicy{
				Force:          force,
				TimeoutSeconds: timeoutSeconds,
			},
		},
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{
			NodeProgress: []upgradev1alpha1.NodeProgress{
				{Name: "node-1", StartedAt: &started},
			},
		},
	}
}

// seenThenTimedOut calls handleStuckDrain once, when the drain is first
// seen, and again after its timeout has passed by the reconciler's clock.
func seenThenTimedOut(t *testing.T, r *NodeGroupUpgradeReconciler, ng *upgradev1alpha1.NodeGroupUpgrade, result k8sutil.DrainResult) {
	t.Helper()
	now := time.Now()
	r.clock = func() time.Time { return now }
	for range 2 {
		if err := r.handleStuckDrain(context.Background(), ng, "node-1", result); err != nil {
			t.Fatalf("handleStuckDrain: %v", err)
		}
		now = now.Add(time.Duration(*ng.Spec.Drain.TimeoutSeconds)*time.Second + time.Second)
	}
}

func TestHandleStuckDrain_NotYetTimedOut(t *testing.T) {
	r := newDrainingTestReconciler()
	ng := ngWithStartedNode(time.Now(), false, nil) // just started, default 10m timeout

	result := k8sutil.DrainResult{Pods: []k8sutil.PodStatus{{Namespace: "default", Name: "app-1", State: k8sutil.PodDrainBlocked}}}
	if err := r.handleStuckDrain(context.Background(), ng, "node-1", result); err != nil {
		t.Fatalf("handleStuckDrain: %v", err)
	}

	for _, c := range ng.Status.Conditions {
		if c.Type == "DrainStuck" {
			t.Errorf("expected no DrainStuck condition before the timeout elapses, got %+v", c)
		}
	}
}

func TestHandleStuckDrain_TimedOutWithoutForce_SetsCondition(t *testing.T) {
	pod := &corev1.Pod{Namespace: "default", Name: "app-1"}
	r := newDrainingTestReconciler(pod)
	timeout := int32(1)
	ng := ngWithStartedNode(time.Now().Add(-5*time.Second), false, &timeout)

	result := k8sutil.DrainResult{Pods: []k8sutil.PodStatus{{Namespace: "default", Name: "app-1", State: k8sutil.PodDrainBlocked}}}
	seenThenTimedOut(t, r, ng, result)

	found := false
	for _, c := range ng.Status.Conditions {
		if c.Type == "DrainStuck" {
			found = true
			if c.Status != metav1.ConditionTrue {
				t.Errorf("expected DrainStuck=True, got %v", c.Status)
			}
		}
	}
	if !found {
		t.Errorf("expected a DrainStuck condition to be set")
	}

	// Force was false: the pod must NOT have been deleted.
	var got corev1.Pod
	if err := r.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "app-1"}, &got); err != nil {
		t.Fatalf("expected pod to still exist (force=false), got err: %v", err)
	}
}

func TestHandleStuckDrain_TimedOutWithForce_DeletesBlockedPods(t *testing.T) {
	pod := &corev1.Pod{Namespace: "default", Name: "app-1"}
	r := newDrainingTestReconciler(pod)
	timeout := int32(1)
	ng := ngWithStartedNode(time.Now().Add(-5*time.Second), true, &timeout)

	result := k8sutil.DrainResult{Pods: []k8sutil.PodStatus{{Namespace: "default", Name: "app-1", State: k8sutil.PodDrainBlocked}}}
	seenThenTimedOut(t, r, ng, result)

	err := r.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "app-1"}, &corev1.Pod{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("expected the blocked pod to be force-deleted, got err: %v", err)
	}
}

// TestHandleStuckDrain_ForceReportsPodsThatNeverFinishTerminating: with
// force on, a drain left waiting only on terminating pods, such as one a
// finalizer holds, has nothing to force. It must still be reported stuck,
// naming the pods, rather than wait in Draining with nothing in status.
func TestHandleStuckDrain_ForceReportsPodsThatNeverFinishTerminating(t *testing.T) {
	r := newDrainingTestReconciler()
	timeout := int32(1)
	ng := ngWithStartedNode(time.Now().Add(-5*time.Second), true, &timeout)

	result := k8sutil.DrainResult{Pods: []k8sutil.PodStatus{{Namespace: "default", Name: "finalized",
		State: k8sutil.PodDrainEvicting, Reason: "eviction already in progress"}}}
	seenThenTimedOut(t, r, ng, result)

	cond := meta.FindStatusCondition(ng.Status.Conditions, drainStuckConditionType)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "PodsTerminating" ||
		!strings.Contains(cond.Message, "pod default/finalized") {
		t.Errorf("DrainStuck = %+v, want PodsTerminating naming default/finalized", cond)
	}
}

// TestHandleStuckDrain_ForceLeavesPodsThePolicyHoldsBack: forcing a drain
// past its timeout deletes what a PodDisruptionBudget blocks, but never a
// pod the drain policy holds back, such as one no controller manages:
// deleting it is what the policy is there to prevent. The drain is
// reported stuck on that pod instead.
func TestHandleStuckDrain_ForceLeavesPodsThePolicyHoldsBack(t *testing.T) {
	guarded := &corev1.Pod{Namespace: "default", Name: "guarded"}
	bare := &corev1.Pod{Namespace: "default", Name: "bare"}
	r := newDrainingTestReconciler(guarded, bare)
	timeout := int32(1)
	ng := ngWithStartedNode(time.Now().Add(-5*time.Second), true, &timeout)

	result := k8sutil.DrainResult{Pods: []k8sutil.PodStatus{
		{Namespace: "default", Name: "guarded", State: k8sutil.PodDrainBlocked, Reason: "disruption budget"},
		{Namespace: "default", Name: "bare", State: k8sutil.PodDrainBlocked, Reason: "no controller", ByPolicy: true},
	}}
	seenThenTimedOut(t, r, ng, result)

	ctx := context.Background()
	if err := r.Get(ctx, client.ObjectKeyFromObject(guarded), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Errorf("the pod a budget blocked was not force-deleted: %v", err)
	}
	if err := r.Get(ctx, client.ObjectKeyFromObject(bare), &corev1.Pod{}); err != nil {
		t.Errorf("the pod the policy holds back was deleted: %v", err)
	}
	cond := meta.FindStatusCondition(ng.Status.Conditions, drainStuckConditionType)
	if cond == nil || cond.Reason != "HeldByPolicy" || !strings.Contains(cond.Message, "default/bare") ||
		strings.Contains(cond.Message, "default/guarded") {
		t.Errorf("DrainStuck = %+v, want HeldByPolicy naming only default/bare", cond)
	}
}

// TestHandleStuckDrain_ClockStepDoesNotForceEarly: the drain's start reads
// 20 minutes old, but this process has only just seen it, as when the
// operator's node clock steps forward or a replica whose clock runs ahead
// takes over. The pods a PodDisruptionBudget protects are force-deleted
// only once the timeout has passed as this process measures it.
func TestHandleStuckDrain_ClockStepDoesNotForceEarly(t *testing.T) {
	pod := &corev1.Pod{Namespace: "default", Name: "app-1"}
	r := newDrainingTestReconciler(pod)
	now := time.Now()
	r.clock = func() time.Time { return now }
	timeout := int32(600)
	ng := ngWithStartedNode(now.Add(-20*time.Minute), true, &timeout)
	result := k8sutil.DrainResult{Pods: []k8sutil.PodStatus{{Namespace: "default", Name: "app-1", State: k8sutil.PodDrainBlocked}}}
	exists := func() bool {
		t.Helper()
		if err := r.handleStuckDrain(context.Background(), ng, "node-1", result); err != nil {
			t.Fatalf("handleStuckDrain: %v", err)
		}
		return r.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "app-1"}, &corev1.Pod{}) == nil
	}

	if !exists() {
		t.Fatal("protected pod force-deleted the moment the drain was seen")
	}
	now = now.Add(9 * time.Minute)
	if !exists() {
		t.Fatal("protected pod force-deleted 9m into a 10m timeout")
	}
	now = now.Add(2 * time.Minute)
	if exists() {
		t.Error("protected pod still there 11m into a 10m timeout")
	}
}

func TestHandleStuckDrain_AlreadyDeletedPodIsNotAnError(t *testing.T) {
	r := newDrainingTestReconciler() // no pod created at all
	timeout := int32(1)
	ng := ngWithStartedNode(time.Now().Add(-5*time.Second), true, &timeout)

	result := k8sutil.DrainResult{Pods: []k8sutil.PodStatus{{Namespace: "default", Name: "already-gone", State: k8sutil.PodDrainBlocked}}}
	seenThenTimedOut(t, r, ng, result)
}

func TestHandleStuckDrain_NoNodeProgressEntryIsNoOp(t *testing.T) {
	r := newDrainingTestReconciler()
	ng := &upgradev1alpha1.NodeGroupUpgrade{
		Name: "ng-1",
	}
	if err := r.handleStuckDrain(context.Background(), ng, "missing-node", k8sutil.DrainResult{}); err != nil {
		t.Fatalf("expected no error when there's no matching NodeProgress entry: %v", err)
	}
}

// stagedSimAdapter simulates a provider that upgrades control-plane groups
// in two stages. It records every BeginBatch with the state of the cluster
// at that moment, and finishes the work on the first poll: the components
// stage marks the node's components upgraded, the kubelet stage sets the
// node's kubelet version.
type stagedSimAdapter struct {
	target     string
	staged     bool
	components map[string]bool
	events     []string
	violations []string
}

func (s *stagedSimAdapter) Type() upgradev1alpha1.ProviderType {
	return upgradev1alpha1.ProviderKubeadm
}
func (s *stagedSimAdapter) SupportsStrategy(upgradev1alpha1.NodeGroupStrategy) bool {
	return true
}
func (s *stagedSimAdapter) StagesControlPlane() bool { return s.staged }
func (s *stagedSimAdapter) Precheck(context.Context, provider.UpgradeContext) (bool, string, error) {
	return true, "", nil
}

func (s *stagedSimAdapter) BeginBatch(ctx context.Context, uc provider.UpgradeContext, batch []corev1.Node) error {
	stage := uc.Group.Status.Stage
	for _, n := range batch {
		var node corev1.Node
		if err := uc.Client.Get(ctx, client.ObjectKey{Name: n.Name}, &node); err != nil {
			return err
		}
		s.events = append(s.events, fmt.Sprintf("%s:%s", stage, n.Name))
		switch stage {
		case upgradev1alpha1.StageControlPlaneComponents:
			if node.Spec.Unschedulable {
				s.violations = append(s.violations, n.Name+" was cordoned for the components stage")
			}
		case upgradev1alpha1.StageKubelet:
			for _, name := range uc.Group.Spec.Nodes {
				if !s.components[name] {
					s.violations = append(s.violations, fmt.Sprintf("kubelet on %s upgraded while %s still ran old components", n.Name, name))
				}
			}
			if !node.Spec.Unschedulable {
				s.violations = append(s.violations, n.Name+" was not cordoned before its kubelet upgrade")
			}
		}
	}
	return nil
}

func (s *stagedSimAdapter) PollBatch(ctx context.Context, uc provider.UpgradeContext, batch []corev1.Node) ([]provider.NodeResult, error) {
	results := make([]provider.NodeResult, 0, len(batch))
	for _, n := range batch {
		switch uc.Group.Status.Stage {
		case upgradev1alpha1.StageControlPlaneComponents:
			s.components[n.Name] = true
		default:
			var node corev1.Node
			if err := uc.Client.Get(ctx, client.ObjectKey{Name: n.Name}, &node); err != nil {
				return nil, err
			}
			node.Status.NodeInfo.KubeletVersion = s.target
			if err := uc.Client.Status().Update(ctx, &node); err != nil {
				return nil, err
			}
		}
		results = append(results, provider.NodeResult{NodeName: n.Name, Phase: provider.NodePhaseUpgraded})
	}
	return results, nil
}

func (s *stagedSimAdapter) Verify(context.Context, provider.UpgradeContext) (bool, string, error) {
	return true, "", nil
}

func readyNode(name, version string) *corev1.Node {
	return &corev1.Node{
		Name: name,
		Status: corev1.NodeStatus{
			NodeInfo:   corev1.NodeSystemInfo{KubeletVersion: version},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
}

// runGroupToCompletion reconciles a group of fresh v1.30.14 nodes until it
// is Complete or Failed.
func runGroupToCompletion(t *testing.T, adapter provider.Adapter, role upgradev1alpha1.NodeGroupRole, nodes ...string) (*NodeGroupUpgradeReconciler, *upgradev1alpha1.NodeGroupUpgrade) {
	t.Helper()
	objs := make([]*corev1.Node, 0, len(nodes))
	for _, n := range nodes {
		objs = append(objs, readyNode(n, "v1.30.14"))
	}
	r, ng := newGroupHarness(t, adapter, role, objs...)
	return r, reconcileUntilDone(t, r, ng)
}

// newGroupHarness builds a reconciler over a fake cluster holding nodes and
// a NodeGroupUpgrade targeting v1.31.0 that covers all of them.
func newGroupHarness(t *testing.T, adapter provider.Adapter, role upgradev1alpha1.NodeGroupRole, nodes ...*corev1.Node) (*NodeGroupUpgradeReconciler, *upgradev1alpha1.NodeGroupUpgrade) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := upgradev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := coordinationv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	batchSize := int32(1)
	ng := &upgradev1alpha1.NodeGroupUpgrade{
		Name: "control-plane",
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
			TargetVersion: "v1.31.0",
			Role:          role,
			Provider:      upgradev1alpha1.ProviderKubeadm,
			Strategy:      upgradev1alpha1.StrategyInPlace,
			BatchSize:     &batchSize,
		},
	}
	objs := make([]client.Object, 0, 1+len(nodes))
	objs = append(objs, ng)
	for _, n := range nodes {
		ng.Spec.Nodes = append(ng.Spec.Nodes, n.Name)
		objs = append(objs, n)
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&upgradev1alpha1.NodeGroupUpgrade{}, &corev1.Node{}).
		WithIndex(&corev1.Pod{}, k8sutil.NodeNameIndexField, k8sutil.PodNodeName).
		WithObjects(withParents(objs...)...).
		Build()
	registry := provider.NewRegistry()
	registry.Register(adapter)
	return &NodeGroupUpgradeReconciler{Client: c, Adapters: registry}, ng
}

func reconcileUntilDone(t *testing.T, r *NodeGroupUpgradeReconciler, ng *upgradev1alpha1.NodeGroupUpgrade) *upgradev1alpha1.NodeGroupUpgrade {
	t.Helper()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
	for i := range 200 {
		if _, err := r.Reconcile(context.Background(), req); err != nil {
			t.Fatalf("reconcile %d: %v", i, err)
		}
		if err := r.Get(context.Background(), req.NamespacedName, ng); err != nil {
			t.Fatal(err)
		}
		if ng.Status.Phase == upgradev1alpha1.NGComplete || ng.Status.Phase == upgradev1alpha1.NGFailed {
			return ng
		}
	}
	t.Fatalf("group never finished; phase %q stage %q progress %+v", ng.Status.Phase, ng.Status.Stage, ng.Status.NodeProgress)
	return nil
}

// TestFailedUpgrade_HaltsItsOtherGroups: once the upgrade, or another of
// its groups, has failed, a group finishes the batch it has under way, so
// those nodes are not left drained and cordoned partway, but starts no
// other: a failure the target version causes would otherwise go on to
// every remaining node.
func TestFailedUpgrade_HaltsItsOtherGroups(t *testing.T) {
	for _, failed := range []string{"the upgrade", "another group"} {
		t.Run(failed, func(t *testing.T) {
			adapter := &stagedSimAdapter{target: "v1.31.0", components: map[string]bool{}}
			r, ng := newGroupHarness(t, adapter, upgradev1alpha1.RoleWorker,
				readyNode("w1", "v1.30.14"), readyNode("w2", "v1.30.14"), readyNode("w3", "v1.30.14"))
			ctx := context.Background()
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
			reconcile := func() {
				t.Helper()
				if _, err := r.Reconcile(ctx, req); err != nil {
					t.Fatal(err)
				}
				if err := r.Get(ctx, req.NamespacedName, ng); err != nil {
					t.Fatal(err)
				}
			}
			for i := 0; len(adapter.events) == 0; i++ {
				if i == 50 {
					t.Fatalf("no batch began; phase %q", ng.Status.Phase)
				}
				reconcile()
			}

			var parent upgradev1alpha1.KubernetesUpgrade
			if err := r.Get(ctx, client.ObjectKey{Name: "upgrade-of-" + ng.Name}, &parent); err != nil {
				t.Fatal(err)
			}
			if failed == "the upgrade" {
				parent.Status.Phase = upgradev1alpha1.PhaseFailed
				parent.Status.Message = "Worker group \"other\" failed"
				if err := r.Update(ctx, &parent); err != nil {
					t.Fatal(err)
				}
			} else {
				other := &upgradev1alpha1.NodeGroupUpgrade{Name: "other"}
				setParent(other, &parent)
				if err := r.Create(ctx, other); err != nil {
					t.Fatal(err)
				}
				other.Status.Phase = upgradev1alpha1.NGFailed
				other.Status.Message = "kubelet did not start"
				if err := r.Status().Update(ctx, other); err != nil {
					t.Fatal(err)
				}
			}

			for range 50 {
				reconcile()
			}
			if len(adapter.events) != 1 {
				t.Errorf("batches begun = %v, want only the one under way when the upgrade failed", adapter.events)
			}
			if got := activeBatch(ng.Status.NodeProgress); len(got) != 0 {
				t.Errorf("batch under way never finished: %v", got)
			}
			first := strings.TrimPrefix(adapter.events[0], string(ng.Status.Stage)+":")
			if node, err := k8sutil.GetNode(ctx, r.Client, first); err != nil || node.Spec.Unschedulable {
				t.Errorf("%s left cordoned after its batch finished (err %v)", first, err)
			}
			cond := meta.FindStatusCondition(ng.Status.Conditions, haltedConditionType)
			if ng.Status.Phase == upgradev1alpha1.NGComplete || cond == nil || cond.Status != metav1.ConditionTrue {
				t.Errorf("phase %q halted %+v; want the group halted short of Complete", ng.Status.Phase, cond)
			}
		})
	}
}

// TestGroup_StartsNoBatchWithoutItsUpgradesLease: the upgrade lease keeps
// two upgrades off the cluster at once, so a group whose upgrade does not
// hold it, for example after another upgrade took it while this one's
// reconciles kept failing, waits rather than change another node.
func TestGroup_StartsNoBatchWithoutItsUpgradesLease(t *testing.T) {
	adapter := &stagedSimAdapter{target: "v1.31.0", components: map[string]bool{}}
	r, ng := newGroupHarness(t, adapter, upgradev1alpha1.RoleWorker, readyNode("w1", "v1.30.14"))
	r.LeaseNamespace = "operator-ns"
	ctx := context.Background()
	lease := &coordinationv1.Lease{
		Name: UpgradeLeaseName, Namespace: r.LeaseNamespace,
		Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("another-upgrade")},
	}
	if err := r.Create(ctx, lease); err != nil {
		t.Fatal(err)
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
	reconcile := func() {
		t.Helper()
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		if err := r.Get(ctx, req.NamespacedName, ng); err != nil {
			t.Fatal(err)
		}
	}

	for range 10 {
		reconcile()
	}
	cond := meta.FindStatusCondition(ng.Status.Conditions, haltedConditionType)
	if len(adapter.events) != 0 || cond == nil || cond.Reason != "LeaseNotHeld" ||
		!strings.Contains(cond.Message, "another-upgrade") {
		t.Fatalf("batches %v, halted %+v; want no batch and a LeaseNotHeld halt naming the holder", adapter.events, cond)
	}
	if node, err := k8sutil.GetNode(ctx, r.Client, "w1"); err != nil || node.Spec.Unschedulable {
		t.Errorf("w1 cordoned while the group waited for the lease (err %v)", err)
	}

	// An earlier upgrade of the same name is not this group's upgrade.
	lease.Spec.HolderIdentity = ptr.To("upgrade-of-" + ng.Name + "/uid-earlier")
	if err := r.Update(ctx, lease); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		reconcile()
	}
	cond = meta.FindStatusCondition(ng.Status.Conditions, haltedConditionType)
	if len(adapter.events) != 0 || cond == nil || cond.Reason != "LeaseNotHeld" ||
		!strings.Contains(cond.Message, "an earlier KubernetesUpgrade named upgrade-of-"+ng.Name) {
		t.Fatalf("batches %v, halted %+v; want no batch while an earlier upgrade of the same name holds the lease",
			adapter.events, cond)
	}

	lease.Spec.HolderIdentity = ptr.To("upgrade-of-" + ng.Name + "/uid-upgrade-of-" + ng.Name)
	if err := r.Update(ctx, lease); err != nil {
		t.Fatal(err)
	}
	ng = reconcileUntilDone(t, r, ng)
	if ng.Status.Phase != upgradev1alpha1.NGComplete || len(adapter.events) != 1 {
		t.Errorf("phase %q batches %v; want Complete once the upgrade holds the lease", ng.Status.Phase, adapter.events)
	}
	if meta.FindStatusCondition(ng.Status.Conditions, haltedConditionType) != nil {
		t.Errorf("Halted left on the group after it went on: %+v", ng.Status.Conditions)
	}
}

// TestGroup_StartsNoBatchPastItsDeadlineOrOutsideItsWindow: a deadline
// or maintenance window keeps the nodes still to come untouched, while the
// batch under way finishes, so nothing is left cordoned; the group goes on
// once the deadline moves or the window opens, and wakes for the opening
// by itself, since nothing else changes then.
func TestGroup_StartsNoBatchPastItsDeadlineOrOutsideItsWindow(t *testing.T) {
	adapter := &stagedSimAdapter{target: "v1.31.0", components: map[string]bool{}}
	r, ng := newGroupHarness(t, adapter, upgradev1alpha1.RoleWorker,
		readyNode("w1", "v1.30.14"), readyNode("w2", "v1.30.14"))
	// 2026-12-14 is a Monday.
	now := time.Date(2026, 12, 14, 22, 10, 0, 0, time.UTC)
	r.clock = func() time.Time { return now }
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
	reconcile := func() ctrl.Result {
		t.Helper()
		res, err := r.Reconcile(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Get(ctx, req.NamespacedName, ng); err != nil {
			t.Fatal(err)
		}
		return res
	}
	var parent upgradev1alpha1.KubernetesUpgrade
	editParent := func(edit func(*upgradev1alpha1.KubernetesUpgradeSpec)) {
		t.Helper()
		if err := r.Get(ctx, client.ObjectKey{Name: "upgrade-of-" + ng.Name}, &parent); err != nil {
			t.Fatal(err)
		}
		edit(&parent.Spec)
		if err := r.Update(ctx, &parent); err != nil {
			t.Fatal(err)
		}
	}
	halted := func(reason string) {
		t.Helper()
		cond := meta.FindStatusCondition(ng.Status.Conditions, haltedConditionType)
		if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != reason {
			t.Fatalf("halted %+v, want reason %s", cond, reason)
		}
	}
	editParent(func(s *upgradev1alpha1.KubernetesUpgradeSpec) {
		s.MaintenanceWindow = &upgradev1alpha1.MaintenanceWindow{Windows: []upgradev1alpha1.TimeWindow{{
			Days: []upgradev1alpha1.Weekday{"Mon"}, Start: "22:00", DurationMinutes: 60,
		}}}
	})

	for i := 0; len(adapter.events) == 0; i++ {
		if i == 50 {
			t.Fatalf("no batch began inside the window; phase %q", ng.Status.Phase)
		}
		reconcile()
	}
	editParent(func(s *upgradev1alpha1.KubernetesUpgradeSpec) {
		s.Deadline = &metav1.Time{Time: now.Add(-time.Minute)}
	})
	for range 50 {
		reconcile()
	}
	halted(upgrade.DeadlinePassedReason)
	if len(adapter.events) != 1 || ng.Status.Phase == upgradev1alpha1.NGComplete {
		t.Fatalf("phase %q batches %v; want only the batch under way when the deadline passed",
			ng.Status.Phase, adapter.events)
	}
	if got := activeBatch(ng.Status.NodeProgress); len(got) != 0 {
		t.Errorf("batch under way never finished: %v", got)
	}
	for _, n := range []string{"w1", "w2"} {
		if node, err := k8sutil.GetNode(ctx, r.Client, n); err != nil || node.Spec.Unschedulable {
			t.Errorf("%s cordoned while the group was held (err %v)", n, err)
		}
	}

	editParent(func(s *upgradev1alpha1.KubernetesUpgradeSpec) { s.Deadline = nil })
	now = time.Date(2026, 12, 14, 23, 30, 0, 0, time.UTC)
	res := reconcile()
	halted(upgrade.OutsideMaintenanceWindowReason)
	if want := 6*24*time.Hour + 22*time.Hour + 30*time.Minute; res.RequeueAfter != want {
		t.Errorf("requeue after %s, want %s, when the window next opens", res.RequeueAfter, want)
	}
	for range 10 {
		reconcile()
	}
	if len(adapter.events) != 1 {
		t.Fatalf("batches %v; want none started outside the window", adapter.events)
	}

	now = time.Date(2026, 12, 21, 22, 0, 0, 0, time.UTC)
	ng = reconcileUntilDone(t, r, ng)
	if ng.Status.Phase != upgradev1alpha1.NGComplete || len(adapter.events) != 2 {
		t.Errorf("phase %q batches %v; want Complete once the window opened", ng.Status.Phase, adapter.events)
	}
	if meta.FindStatusCondition(ng.Status.Conditions, haltedConditionType) != nil {
		t.Errorf("Halted left on the group after it went on: %+v", ng.Status.Conditions)
	}
}

// TestStagedControlPlane_AllComponentsBeforeAnyKubelet: a kubelet must never
// be newer than any API server it can reach, and a control-plane kubelet
// reaches all of them through the load balancer. So no control-plane
// kubelet may be upgraded until every control-plane node runs the new
// components, nodes stay schedulable for the components stage, and each is
// drained before its kubelet is upgraded.
func TestStagedControlPlane_AllComponentsBeforeAnyKubelet(t *testing.T) {
	adapter := &stagedSimAdapter{target: "v1.31.0", staged: true, components: map[string]bool{}}
	r, ng := runGroupToCompletion(t, adapter, upgradev1alpha1.RoleControlPlane, "cp1", "cp2", "cp3")

	if ng.Status.Phase != upgradev1alpha1.NGComplete {
		t.Fatalf("expected Complete, got %q: %s", ng.Status.Phase, ng.Status.Message)
	}
	for _, v := range adapter.violations {
		t.Error(v)
	}
	want := []string{
		"ControlPlaneComponents:cp1", "ControlPlaneComponents:cp2", "ControlPlaneComponents:cp3",
		"Kubelet:cp1", "Kubelet:cp2", "Kubelet:cp3",
	}
	if fmt.Sprint(adapter.events) != fmt.Sprint(want) {
		t.Errorf("BeginBatch order = %v, want %v", adapter.events, want)
	}
	if ng.Status.UpgradedNodes != 3 {
		t.Errorf("UpgradedNodes = %d, want 3", ng.Status.UpgradedNodes)
	}
	for _, name := range ng.Spec.Nodes {
		node, err := k8sutil.GetNode(context.Background(), r.Client, name)
		if err != nil {
			t.Fatal(err)
		}
		if node.Spec.Unschedulable {
			t.Errorf("%s left cordoned after the upgrade", name)
		}
		if node.Status.NodeInfo.KubeletVersion != "v1.31.0" {
			t.Errorf("%s kubelet = %s, want v1.31.0", name, node.Status.NodeInfo.KubeletVersion)
		}
	}
}

// TestStagedControlPlane_NodeJoiningDuringKubeletStage: a control-plane node
// that joins once the components stage is over gets its components
// upgraded before any further kubelet, as its old API server is now one the
// others' kubelets can reach. Nodes that already ran a stage do not run it
// again, and the one whose kubelet is done is not drained a second time.
func TestStagedControlPlane_NodeJoiningDuringKubeletStage(t *testing.T) {
	ctx := context.Background()
	adapter := &stagedSimAdapter{target: "v1.31.0", staged: true, components: map[string]bool{}}
	r, ng := newGroupHarness(t, adapter, upgradev1alpha1.RoleControlPlane,
		readyNode("cp1", "v1.30.14"), readyNode("cp2", "v1.30.14"))
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
	for i := 0; ; i++ {
		if i == 100 {
			t.Fatalf("cp1 never finished its kubelet stage; events %v", adapter.events)
		}
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		if err := r.Get(ctx, req.NamespacedName, ng); err != nil {
			t.Fatal(err)
		}
		if ng.Status.Stage == upgradev1alpha1.StageKubelet && ng.Status.NodeProgress[0].CompletedAt != nil {
			break
		}
	}

	if err := r.Create(ctx, readyNode("cp3", "v1.30.14")); err != nil {
		t.Fatal(err)
	}
	ng.Spec.Nodes = append(ng.Spec.Nodes, "cp3")
	if err := r.Update(ctx, ng); err != nil {
		t.Fatal(err)
	}
	ng = reconcileUntilDone(t, r, ng)

	if ng.Status.Phase != upgradev1alpha1.NGComplete {
		t.Fatalf("expected Complete, got %q: %s", ng.Status.Phase, ng.Status.Message)
	}
	for _, v := range adapter.violations {
		t.Error(v)
	}
	want := []string{
		"ControlPlaneComponents:cp1", "ControlPlaneComponents:cp2", "Kubelet:cp1",
		"ControlPlaneComponents:cp3", "Kubelet:cp2", "Kubelet:cp3",
	}
	if fmt.Sprint(adapter.events) != fmt.Sprint(want) {
		t.Errorf("BeginBatch order = %v, want %v", adapter.events, want)
	}
	for _, name := range ng.Spec.Nodes {
		node, err := k8sutil.GetNode(ctx, r.Client, name)
		if err != nil {
			t.Fatal(err)
		}
		if node.Spec.Unschedulable || node.Status.NodeInfo.KubeletVersion != "v1.31.0" {
			t.Errorf("%s: unschedulable=%v kubelet=%s, want schedulable at v1.31.0",
				name, node.Spec.Unschedulable, node.Status.NodeInfo.KubeletVersion)
		}
	}
}

// TestStagedControlPlane_WorkersAndUnstagedAdaptersStaySinglePass: only
// InPlace control-plane groups of a staging adapter take two passes.
func TestStagedControlPlane_WorkersAndUnstagedAdaptersStaySinglePass(t *testing.T) {
	cases := []struct {
		name     string
		staged   bool
		role     upgradev1alpha1.NodeGroupRole
		strategy upgradev1alpha1.NodeGroupStrategy
	}{
		{"worker group of a staging adapter", true, upgradev1alpha1.RoleWorker, upgradev1alpha1.StrategyInPlace},
		{"control-plane group of a single-pass adapter", false, upgradev1alpha1.RoleControlPlane, upgradev1alpha1.StrategyInPlace},
		{"Replace control-plane group of a staging adapter", true, upgradev1alpha1.RoleControlPlane, upgradev1alpha1.StrategyReplace},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			adapter := &stagedSimAdapter{target: "v1.31.0", staged: tc.staged, components: map[string]bool{}}
			r, ng := newGroupHarness(t, adapter, tc.role, readyNode("n1", "v1.30.14"), readyNode("n2", "v1.30.14"))
			ng.Spec.Strategy = tc.strategy
			if err := r.Update(context.Background(), ng); err != nil {
				t.Fatal(err)
			}
			ng = reconcileUntilDone(t, r, ng)
			if ng.Status.Phase != upgradev1alpha1.NGComplete {
				t.Fatalf("expected Complete, got %q: %s", ng.Status.Phase, ng.Status.Message)
			}
			if ng.Status.Stage != "" {
				t.Errorf("stage = %q, want empty", ng.Status.Stage)
			}
			if want := []string{":n1", ":n2"}; fmt.Sprint(adapter.events) != fmt.Sprint(want) {
				t.Errorf("BeginBatch order = %v, want %v", adapter.events, want)
			}
		})
	}
}

// TestAlreadyAtTarget_NodeIsNeverCordonedOrUpgraded: a node whose kubelet
// is already at the group's target, as after a recreated upgrade or a node
// replaced at the new version, has no kubelet to upgrade. Cordoning and
// draining it anyway would evict its workloads for nothing. On a staged
// control plane its components still go through the components stage,
// which cordons nothing: its kubelet says nothing about its static pods,
// which may be older, and kubeadm leaves those already at the target alone.
// A control plane whose kubelets are all at the target has finished its
// components stage, which always comes first, so nothing runs at all.
func TestAlreadyAtTarget_NodeIsNeverCordonedOrUpgraded(t *testing.T) {
	cases := []struct {
		name string
		role upgradev1alpha1.NodeGroupRole
		n2   string
		want []string
	}{
		{"staged control plane", upgradev1alpha1.RoleControlPlane, "v1.30.14",
			[]string{"ControlPlaneComponents:n1", "ControlPlaneComponents:n2", "Kubelet:n2"}},
		{"staged control plane already upgraded", upgradev1alpha1.RoleControlPlane, "v1.31.0", nil},
		{"workers", upgradev1alpha1.RoleWorker, "v1.30.14", []string{":n2"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			adapter := &stagedSimAdapter{target: "v1.31.0", staged: true, components: map[string]bool{}}
			r, ng := newGroupHarness(t, adapter, tc.role, readyNode("n1", "v1.31.0"), readyNode("n2", tc.n2))
			var cordoned []string
			inner, ok := r.Client.(client.WithWatch)
			if !ok {
				t.Fatalf("harness client %T does not support watches", r.Client)
			}
			r.Client = interceptor.NewClient(inner, interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if node, ok := obj.(*corev1.Node); ok && node.Spec.Unschedulable {
						cordoned = append(cordoned, node.Name)
					}
					return c.Patch(ctx, obj, patch, opts...)
				},
			})

			ng = reconcileUntilDone(t, r, ng)
			if ng.Status.Phase != upgradev1alpha1.NGComplete {
				t.Fatalf("expected Complete, got %q: %s", ng.Status.Phase, ng.Status.Message)
			}
			if fmt.Sprint(adapter.events) != fmt.Sprint(tc.want) {
				t.Errorf("BeginBatch order = %v, want %v", adapter.events, tc.want)
			}
			for _, name := range cordoned {
				if name == "n1" {
					t.Errorf("n1 was cordoned although it was already at the target")
				}
			}
			if idx := findNodeProgress(ng.Status.NodeProgress, "n1"); idx == -1 ||
				ng.Status.NodeProgress[idx].Phase != progressAlreadyAtTarget {
				t.Errorf("n1 progress = %+v, want %s", ng.Status.NodeProgress, progressAlreadyAtTarget)
			}
		})
	}
}

// TestNewNodeProgress_ComponentsStage: a kubelet at the target marks a
// node done except in a components stage, where it says nothing about the
// node's static pods. A kubelet past the target marks it done in both: an
// older kubeadm must not run over newer components.
func TestNewNodeProgress_ComponentsStage(t *testing.T) {
	now := metav1.Now()
	for _, tc := range []struct {
		kubelet    string
		components bool
		want       string
	}{
		{"v1.30.14", false, ""},
		{"v1.30.14", true, ""},
		{"v1.31.0", false, progressAlreadyAtTarget},
		{"v1.31.0", true, ""},
		{"v1.31.2", false, progressAlreadyAtTarget},
		{"v1.31.2", true, progressAlreadyAtTarget},
	} {
		node := readyNode("n1", tc.kubelet)
		np, err := newNodeProgress(node, "v1.31.0", now, tc.components)
		if err != nil {
			t.Fatal(err)
		}
		if np.Phase != tc.want {
			t.Errorf("kubelet %s, components stage %v: phase %q, want %q", tc.kubelet, tc.components, np.Phase, tc.want)
		}
	}
}

// TestCordon_NodeCordonedBeforeTheUpgradeStaysCordoned: someone cordoned
// n1 for their own reasons. The upgrade still drains and upgrades it, but
// must not hand it back to the scheduler afterwards; n2, which the upgrade
// itself cordoned, is uncordoned as usual.
func TestCordon_NodeCordonedBeforeTheUpgradeStaysCordoned(t *testing.T) {
	adapter := &stagedSimAdapter{target: "v1.31.0", components: map[string]bool{}}
	preCordoned := readyNode("n1", "v1.30.14")
	preCordoned.Spec.Unschedulable = true
	r, ng := newGroupHarness(t, adapter, upgradev1alpha1.RoleWorker, preCordoned, readyNode("n2", "v1.30.14"))

	ng = reconcileUntilDone(t, r, ng)
	if ng.Status.Phase != upgradev1alpha1.NGComplete {
		t.Fatalf("expected Complete, got %q: %s", ng.Status.Phase, ng.Status.Message)
	}
	for name, wantCordoned := range map[string]bool{"n1": true, "n2": false} {
		node, err := k8sutil.GetNode(context.Background(), r.Client, name)
		if err != nil {
			t.Fatal(err)
		}
		if node.Spec.Unschedulable != wantCordoned {
			t.Errorf("%s unschedulable = %v, want %v", name, node.Spec.Unschedulable, wantCordoned)
		}
		if v, ok := node.Annotations[k8sutil.CordonedByAnnotation]; ok {
			t.Errorf("%s still carries %s=%q", name, k8sutil.CordonedByAnnotation, v)
		}
	}
}

// abandoningSimAdapter is a stagedSimAdapter whose Abandon reports an
// upgrade still running on the nodes in running.
type abandoningSimAdapter struct {
	stagedSimAdapter
	running []string
}

func (a *abandoningSimAdapter) Abandon(context.Context, provider.UpgradeContext) ([]string, error) {
	return a.running, nil
}

// holdingSimAdapter is a stagedSimAdapter whose upgrades keep running, as
// a real one does for minutes, until hold is cleared.
type holdingSimAdapter struct {
	stagedSimAdapter
	hold bool
}

func (h *holdingSimAdapter) PollBatch(ctx context.Context, uc provider.UpgradeContext, batch []corev1.Node) ([]provider.NodeResult, error) {
	if !h.hold {
		return h.stagedSimAdapter.PollBatch(ctx, uc, batch)
	}
	results := make([]provider.NodeResult, 0, len(batch))
	for _, n := range batch {
		results = append(results, provider.NodeResult{NodeName: n.Name, Phase: provider.NodePhaseInProgress})
	}
	return results, nil
}

// TestFinalize_KeepsANodeCordonedWhileItsUpgradeRuns: deleting a group
// leaves an upgrade Job running on a live node to finish (see
// provider.Abandoner). That node must stay cordoned, and the group with
// it, until the upgrade ends: workloads scheduled there now would be
// stopped again when its kubelet is replaced.
func TestFinalize_KeepsANodeCordonedWhileItsUpgradeRuns(t *testing.T) {
	ctx := context.Background()
	adapter := &abandoningSimAdapter{running: []string{"upgrading"}}
	adapter.target, adapter.components = "v1.31.0", map[string]bool{}
	cordoned := func(name string) *corev1.Node {
		n := readyNode(name, "v1.30.14")
		n.Spec.Unschedulable = true
		n.Annotations = map[string]string{k8sutil.CordonedByAnnotation: "control-plane"}
		return n
	}
	r, ng := newGroupHarness(t, adapter, upgradev1alpha1.RoleWorker, cordoned("upgrading"), cordoned("drained"))
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(ctx, req.NamespacedName, ng); err != nil {
		t.Fatal(err)
	}
	if err := r.Delete(ctx, ng); err != nil {
		t.Fatal(err)
	}
	cordonedNow := func(name string) bool {
		t.Helper()
		node, err := k8sutil.GetNode(ctx, r.Client, name)
		if err != nil {
			t.Fatal(err)
		}
		return node.Spec.Unschedulable
	}

	result, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if !cordonedNow("upgrading") || cordonedNow("drained") {
		t.Errorf("upgrading cordoned=%v, drained cordoned=%v; want only the node still upgrading kept cordoned",
			cordonedNow("upgrading"), cordonedNow("drained"))
	}
	if err := r.Get(ctx, req.NamespacedName, ng); err != nil || result.RequeueAfter == 0 {
		t.Fatalf("group gone or not requeued (err %v, result %+v) while an upgrade still runs on its node", err, result)
	}

	adapter.running = nil
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if cordonedNow("upgrading") {
		t.Error("upgrading still cordoned after its upgrade ended")
	}
	if err := r.Get(ctx, req.NamespacedName, ng); !apierrors.IsNotFound(err) {
		t.Errorf("group still present after its last upgrade ended (err %v)", err)
	}
}

// TestMembership_NodeLeavingMidUpgradeStaysUntilVerified: a node that
// leaves the group, by a label change or a scope edit, after its upgrade
// was dispatched has that upgrade running on the host. It must not be
// uncordoned then, nor dropped unverified: it stays in its batch until the
// upgrade is checked, and is uncordoned as usual after.
func TestMembership_NodeLeavingMidUpgradeStaysUntilVerified(t *testing.T) {
	ctx := context.Background()
	adapter := &holdingSimAdapter{hold: true}
	adapter.target, adapter.components = "v1.31.0", map[string]bool{}
	r, ng := newGroupHarness(t, adapter, upgradev1alpha1.RoleWorker,
		readyNode("leaving", "v1.30.14"), readyNode("staying", "v1.30.14"))
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
	reconcile := func() {
		t.Helper()
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		if err := r.Get(ctx, req.NamespacedName, ng); err != nil {
			t.Fatal(err)
		}
	}
	handedOver := func() bool {
		idx := findNodeProgress(ng.Status.NodeProgress, "leaving")
		return idx != -1 && ng.Status.NodeProgress[idx].Phase == progressUpgrading
	}
	for i := 0; !handedOver(); i++ {
		if i == 50 {
			t.Fatalf("leaving's upgrade never began; phase %q, events %v", ng.Status.Phase, adapter.events)
		}
		reconcile()
	}
	if node, err := k8sutil.GetNode(ctx, r.Client, "leaving"); err != nil || node.Status.NodeInfo.KubeletVersion != "v1.30.14" {
		t.Fatalf("leaving's upgrade should still be running (err %v)", err)
	}

	ng.Spec.Nodes = []string{"staying"}
	if err := r.Update(ctx, ng); err != nil {
		t.Fatal(err)
	}
	reconcile()
	if node, err := k8sutil.GetNode(ctx, r.Client, "leaving"); err != nil || !node.Spec.Unschedulable {
		t.Fatalf("leaving uncordoned while its upgrade was running (err %v)", err)
	}

	adapter.hold = false
	ng = reconcileUntilDone(t, r, ng)
	if ng.Status.Phase != upgradev1alpha1.NGComplete {
		t.Fatalf("phase %q: %s", ng.Status.Phase, ng.Status.Message)
	}
	node, err := k8sutil.GetNode(ctx, r.Client, "leaving")
	if err != nil || node.Spec.Unschedulable || node.Status.NodeInfo.KubeletVersion != "v1.31.0" {
		t.Errorf("leaving: err %v, cordoned %v, kubelet %s; want its upgrade seen through and the node uncordoned",
			err, node.Spec.Unschedulable, node.Status.NodeInfo.KubeletVersion)
	}
}

// TestFinalize_DeletingAGroupUncordonsOnlyItsOwnNodes: deleting a group
// mid-upgrade (typically a Failed one) releases the nodes it cordoned and
// leaves alone nodes that were cordoned by someone else or by another
// group.
func TestFinalize_DeletingAGroupUncordonsOnlyItsOwnNodes(t *testing.T) {
	ctx := context.Background()
	adapter := &stagedSimAdapter{target: "v1.31.0", components: map[string]bool{}}
	cordoned := func(name, owner string) *corev1.Node {
		n := readyNode(name, "v1.30.14")
		n.Spec.Unschedulable = true
		if owner != "" {
			n.Annotations = map[string]string{k8sutil.CordonedByAnnotation: owner}
		}
		return n
	}
	r, ng := newGroupHarness(t, adapter, upgradev1alpha1.RoleWorker,
		cordoned("ours", "control-plane"),
		cordoned("human", ""),
		cordoned("other-group", "workers"),
		readyNode("untouched", "v1.30.14"),
	)
	// A node that left spec.nodes after being cordoned is still released.
	left := cordoned("left-the-group", "control-plane")
	if err := r.Create(ctx, left); err != nil {
		t.Fatal(err)
	}

	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(ctx, req.NamespacedName, ng); err != nil {
		t.Fatal(err)
	}
	if !controllerutil.ContainsFinalizer(ng, nodeGroupUpgradeFinalizer) {
		t.Fatalf("finalizer not added; finalizers = %v", ng.Finalizers)
	}

	if err := r.Delete(ctx, ng); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(ctx, req.NamespacedName, ng); !apierrors.IsNotFound(err) {
		t.Fatalf("group still present after finalizing (err %v, finalizers %v)", err, ng.Finalizers)
	}

	want := map[string]bool{"ours": false, "left-the-group": false, "human": true, "other-group": true, "untouched": false}
	for name, wantCordoned := range want {
		node, err := k8sutil.GetNode(ctx, r.Client, name)
		if err != nil {
			t.Fatal(err)
		}
		if node.Spec.Unschedulable != wantCordoned {
			t.Errorf("%s unschedulable = %v, want %v", name, node.Spec.Unschedulable, wantCordoned)
		}
	}
	other, _ := k8sutil.GetNode(ctx, r.Client, "other-group")
	if other.Annotations[k8sutil.CordonedByAnnotation] != "workers" {
		t.Errorf("another group's cordon annotation was touched: %v", other.Annotations)
	}
}

// TestGroup_UpgradesANodeSomeoneElseCordonedAndLeavesItCordoned: a node
// cordoned before the upgrade, for a disk replacement or an investigation,
// is drained and upgraded like the rest, since it is part of the group and
// would otherwise be left behind the control plane, but its cordon is not
// the operator's to lift. It stays cordoned, without the operator's mark,
// and an event says so; a node the group cordoned itself is uncordoned.
func TestGroup_UpgradesANodeSomeoneElseCordonedAndLeavesItCordoned(t *testing.T) {
	ctx := context.Background()
	adapter := &stagedSimAdapter{target: "v1.31.0", components: map[string]bool{}}
	human := readyNode("human", "v1.30.14")
	human.Spec.Unschedulable = true
	r, ng := newGroupHarness(t, adapter, upgradev1alpha1.RoleWorker, human, readyNode("plain", "v1.30.14"))
	recorder := events.NewFakeRecorder(500)
	r.Recorder = recorder

	ng = reconcileUntilDone(t, r, ng)
	if ng.Status.Phase != upgradev1alpha1.NGComplete || ng.Status.UpgradedNodes != 2 {
		t.Fatalf("phase %q, upgraded %d; want Complete with both nodes upgraded", ng.Status.Phase, ng.Status.UpgradedNodes)
	}
	for name, wantCordoned := range map[string]bool{"human": true, "plain": false} {
		node, err := k8sutil.GetNode(ctx, r.Client, name)
		if err != nil {
			t.Fatal(err)
		}
		if node.Status.NodeInfo.KubeletVersion != "v1.31.0" || node.Spec.Unschedulable != wantCordoned {
			t.Errorf("%s: kubelet %s, cordoned %v; want v1.31.0, cordoned %v",
				name, node.Status.NodeInfo.KubeletVersion, node.Spec.Unschedulable, wantCordoned)
		}
		if _, marked := node.Annotations[k8sutil.CordonedByAnnotation]; marked {
			t.Errorf("%s still carries the operator's cordon mark: %v", name, node.Annotations)
		}
	}
	var left []string
	for _, e := range drainEvents(recorder) {
		if strings.Contains(e, " NodeLeftCordoned ") {
			left = append(left, e)
		}
	}
	if len(left) != 1 || !strings.Contains(left[0], "Node human was cordoned before the upgrade") {
		t.Errorf("NodeLeftCordoned events %q, want one naming human", left)
	}
}

// TestFinalize_ReadsNodesWithoutCopyingTheCache: the cache holds every Node
// in the cluster and groups are deleted several at a time, so finalizing
// lists Nodes without copying them. Those are the cache's own objects, so
// the Nodes it uncordons are written from copies, and the cache is left
// as it was.
func TestFinalize_ReadsNodesWithoutCopyingTheCache(t *testing.T) {
	ctx := context.Background()
	adapter := &stagedSimAdapter{target: "v1.31.0", components: map[string]bool{}}
	n := readyNode("ours", "v1.30.14")
	n.Spec.Unschedulable = true
	n.Annotations = map[string]string{k8sutil.CordonedByAnnotation: "control-plane"}
	r, ng := newGroupHarness(t, adapter, upgradev1alpha1.RoleWorker, n)
	cache := shareNodeLists(t, r)

	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := r.Delete(ctx, ng); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	node, err := k8sutil.GetNode(ctx, r.Client, "ours")
	if err != nil {
		t.Fatal(err)
	}
	if node.Spec.Unschedulable {
		t.Error("the group's node is still cordoned")
	}
	if cache.copied > 0 {
		t.Errorf("finalizing copied every Node %d times", cache.copied)
	}
	if got := cache.annotations["ours"][k8sutil.CordonedByAnnotation]; got != "control-plane" {
		t.Errorf("uncordoning wrote to the cache's own Node: its annotation is %q", got)
	}
}

// sharedNodeLists is what shareNodeLists records.
type sharedNodeLists struct {
	copied      int
	annotations map[string]map[string]string
}

// shareNodeLists makes r's client list Nodes as the manager's cache does:
// a list without client.UnsafeDisableDeepCopy copies every Node, which it
// counts, and one with it hands out the cache's own objects, here their
// annotation maps, the same each time, so writing to them shows.
func shareNodeLists(t *testing.T, r *NodeGroupUpgradeReconciler) *sharedNodeLists {
	t.Helper()
	inner, ok := r.Client.(client.WithWatch)
	if !ok {
		t.Fatalf("client %T cannot be intercepted", r.Client)
	}
	shared := &sharedNodeLists{annotations: map[string]map[string]string{}}
	r.Client = interceptor.NewClient(inner, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			nodes, isNodes := list.(*corev1.NodeList)
			if !isNodes {
				return c.List(ctx, list, opts...)
			}
			if !slices.Contains(opts, client.ListOption(client.UnsafeDisableDeepCopy)) {
				shared.copied++
				return c.List(ctx, list, opts...)
			}
			if err := c.List(ctx, nodes, opts...); err != nil {
				return err
			}
			for i := range nodes.Items {
				name := nodes.Items[i].Name
				if _, seen := shared.annotations[name]; !seen {
					shared.annotations[name] = nodes.Items[i].Annotations
				}
				nodes.Items[i].Annotations = shared.annotations[name]
			}
			return nil
		},
	})
	return shared
}

// TestDrainStuck_ReportedWithThePodAndClearedOnceThrough: a drain blocked
// past its timeout says which pod blocks it and why, in a condition, the
// group's message and a Warning event; once evictions go through, the
// group finishes and the marker is gone instead of claiming a drain still
// stuck. An eviction the API refuses for another reason than a budget,
// such as a pod two budgets cover, is reported the same way rather than
// failing every pass with nothing in status.
func TestDrainStuck_ReportedWithThePodAndClearedOnceThrough(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refusal error
		reason  string
	}{{
		name:    "a PodDisruptionBudget",
		refusal: apierrors.NewTooManyRequests("Cannot evict pod as it would violate the pod's disruption budget.", 0),
		reason:  "disruption budget",
	}, {
		name: "two PodDisruptionBudgets",
		refusal: apierrors.NewInternalError(errors.New(
			"This pod has more than one PodDisruptionBudget, which the eviction subresource does not support.")),
		reason: "more than one PodDisruptionBudget",
	}} {
		t.Run(tc.name, func(t *testing.T) { testDrainStuckReported(t, tc.refusal, tc.reason) })
	}
}

func testDrainStuckReported(t *testing.T, refusal error, reason string) {
	adapter := &stagedSimAdapter{target: "v1.31.0", components: map[string]bool{}}
	r, ng := newGroupHarness(t, adapter, upgradev1alpha1.RoleWorker, readyNode("n1", "v1.30.14"))
	ctx := context.Background()
	pod := &corev1.Pod{
		Name: "web-1", Namespace: "demo",
		OwnerReferences: []metav1.OwnerReference{
			{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web", UID: "rs", Controller: ptr.To(true)},
		},
		Spec:   corev1.PodSpec{NodeName: "n1"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if err := r.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(ctx, client.ObjectKeyFromObject(ng), ng); err != nil {
		t.Fatal(err)
	}
	immediately := int32(0)
	ng.Spec.Drain.TimeoutSeconds = &immediately
	if err := r.Update(ctx, ng); err != nil {
		t.Fatal(err)
	}

	blocking := true
	inner, ok := r.Client.(client.WithWatch)
	if !ok {
		t.Fatalf("harness client %T does not support watches", r.Client)
	}
	r.Client = interceptor.NewClient(inner, interceptor.Funcs{
		SubResourceCreate: func(ctx context.Context, c client.Client, sub string, obj, subObj client.Object,
			opts ...client.SubResourceCreateOption) error {
			if sub == "eviction" && blocking {
				return refusal
			}
			if sub == "eviction" {
				return c.Delete(ctx, obj)
			}
			return c.SubResource(sub).Create(ctx, obj, subObj, opts...)
		},
	})
	recorder := events.NewFakeRecorder(50)
	r.Recorder = recorder

	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
	for i := 0; i < 20 && !meta.IsStatusConditionTrue(ng.Status.Conditions, drainStuckConditionType); i++ {
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		if err := r.Get(ctx, req.NamespacedName, ng); err != nil {
			t.Fatal(err)
		}
	}
	cond := meta.FindStatusCondition(ng.Status.Conditions, drainStuckConditionType)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("conditions = %+v, want DrainStuck=True", ng.Status.Conditions)
	}
	if !strings.Contains(cond.Message, "pod demo/web-1") || !strings.Contains(cond.Message, reason) ||
		ng.Status.Message != cond.Message {
		t.Errorf("DrainStuck message = %q, group message = %q; want both to name demo/web-1 and %q",
			cond.Message, ng.Status.Message, reason)
	}
	if got := drainEvents(recorder); !slices.ContainsFunc(got, func(e string) bool {
		return strings.HasPrefix(e, "Warning DrainBlocked") && strings.Contains(e, "demo/web-1")
	}) {
		t.Errorf("events = %q, want a Warning DrainBlocked naming demo/web-1", got)
	}

	blocking = false
	ng = reconcileUntilDone(t, r, ng)
	if ng.Status.Phase != upgradev1alpha1.NGComplete {
		t.Fatalf("expected Complete, got %q: %s", ng.Status.Phase, ng.Status.Message)
	}
	if meta.FindStatusCondition(ng.Status.Conditions, drainStuckConditionType) != nil || strings.Contains(ng.Status.Message, "blocked") {
		t.Errorf("after the drain went through: conditions = %+v, message = %q; want no DrainStuck",
			ng.Status.Conditions, ng.Status.Message)
	}
}

// TestDrainStuck_ShownOnTheUpgrade: a worker group's blocked drain shows on
// its KubernetesUpgrade too (condition, message and a Warning event), and
// goes away there once the group gets through.
func TestDrainStuck_ShownOnTheUpgrade(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = upgradev1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
	stuck := "Draining node \"w1\" has been blocked for over 2m0s by pod demo/web-1 (budget)"
	ku := &upgradev1alpha1.KubernetesUpgrade{
		Name: "up",
		Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.31.0"},
		Status: upgradev1alpha1.KubernetesUpgradeStatus{
			Phase:    upgradev1alpha1.PhaseWorkersUpgrade,
			StepPlan: []upgradev1alpha1.UpgradeStep{{FromVersion: "v1.30.0", ToVersion: "v1.31.0"}},
		},
	}
	child := &upgradev1alpha1.NodeGroupUpgrade{
		Name:   "up-workers",
		Labels: map[string]string{parentLabelKey: "up"},
		Spec:   upgradev1alpha1.NodeGroupUpgradeSpec{Role: upgradev1alpha1.RoleWorker},
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{
			Phase: upgradev1alpha1.NGDraining,
			Conditions: []metav1.Condition{{
				Type: drainStuckConditionType, Status: metav1.ConditionTrue, Reason: "TimeoutExceeded",
				Message: stuck, LastTransitionTime: metav1.Now(),
			}},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ku, child).
		WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{}, &upgradev1alpha1.NodeGroupUpgrade{}).Build()
	recorder := events.NewFakeRecorder(10)
	r := &KubernetesUpgradeReconciler{Client: c, Recorder: recorder}
	ctx := context.Background()
	reconcileOnce := func() *upgradev1alpha1.KubernetesUpgrade {
		t.Helper()
		var got upgradev1alpha1.KubernetesUpgrade
		if err := c.Get(ctx, client.ObjectKeyFromObject(ku), &got); err != nil {
			t.Fatal(err)
		}
		if _, err := r.reconcileWorkersUpgrade(withPassStatus(ctx, *got.Status.DeepCopy()), &got); err != nil {
			t.Fatalf("reconcileWorkersUpgrade: %v", err)
		}
		if err := c.Get(ctx, client.ObjectKeyFromObject(ku), &got); err != nil {
			t.Fatal(err)
		}
		return &got
	}

	got := reconcileOnce()
	if !meta.IsStatusConditionTrue(got.Status.Conditions, drainStuckConditionType) || !strings.Contains(got.Status.Message, stuck) {
		t.Fatalf("upgrade conditions = %+v, message = %q; want DrainStuck carrying the group's message",
			got.Status.Conditions, got.Status.Message)
	}
	if ev := drainEvents(recorder); len(ev) != 1 || !strings.HasPrefix(ev[0], "Warning DrainBlocked") {
		t.Errorf("events = %q, want one Warning DrainBlocked", ev)
	}

	if err := c.Get(ctx, client.ObjectKeyFromObject(child), child); err != nil {
		t.Fatal(err)
	}
	child.Status.Conditions = nil
	child.Status.Phase = upgradev1alpha1.NGComplete
	child.Status.ObservedGeneration = child.Generation
	if err := c.Status().Update(ctx, child); err != nil {
		t.Fatal(err)
	}
	got = reconcileOnce()
	if meta.FindStatusCondition(got.Status.Conditions, drainStuckConditionType) != nil || got.Status.Message != "" {
		t.Errorf("after the group finished: conditions = %+v, message = %q; want no DrainStuck",
			got.Status.Conditions, got.Status.Message)
	}
}

// TestClientOptions_LargeOrChurningTypesAreReadLive: Pods, Leases,
// DaemonSets and Deployments are never cached (see ClientOptions), so the
// operator's memory does not grow with the number of pods or nodes in the
// cluster, and it needs only get access to the one Deployment it reads.
// Only Jobs in the executor namespace are cached, without most of their
// pod template.
func TestClientOptions_LargeOrChurningTypesAreReadLive(t *testing.T) {
	live := map[string]bool{}
	for _, obj := range ClientOptions().Cache.DisableFor {
		live[fmt.Sprintf("%T", obj)] = true
	}
	for _, want := range []client.Object{
		&corev1.Pod{}, &coordinationv1.Lease{}, &appsv1.DaemonSet{}, &appsv1.Deployment{},
	} {
		if !live[fmt.Sprintf("%T", want)] {
			t.Errorf("%T is cached, want it read live", want)
		}
	}

	opts := CacheOptions("executor-ns")
	for obj, by := range opts.ByObject {
		if _, ok := obj.(*batchv1.Job); ok {
			if _, scoped := by.Namespaces["executor-ns"]; !scoped || len(by.Namespaces) != 1 {
				t.Errorf("Jobs cached in %v, want only executor-ns", by.Namespaces)
			}
			if by.Transform == nil {
				t.Fatalf("Jobs cached whole, want their pod template dropped")
			}
			job := &batchv1.Job{Name: "j"}
			job.Spec.Template.Spec = corev1.PodSpec{NodeName: "n", Containers: []corev1.Container{{
				Name: "c", Env: []corev1.EnvVar{{Name: "KUBEADM_SHA256", Value: "abc"}},
			}}}
			out, err := by.Transform(job)
			if err != nil {
				t.Fatal(err)
			}
			slimJob, ok := out.(*batchv1.Job)
			if !ok {
				t.Fatalf("transform returned %T", out)
			}
			if pod := slimJob.Spec.Template.Spec; pod.NodeName != "n" || len(pod.Containers) != 1 ||
				pod.Containers[0].Env != nil {
				t.Errorf("cached Job's pod %+v, want only its node and container names", pod)
			}
		}
		if _, ok := obj.(*corev1.Node); ok {
			read := corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				Addresses:  []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.0.1"}},
				NodeInfo: corev1.NodeSystemInfo{
					KubeletVersion: "v1.31.0", OperatingSystem: "linux", Architecture: "amd64",
				},
			}
			full := read
			full.Images = []corev1.ContainerImage{{Names: []string{"registry.example/app:v1"}}}
			full.Capacity = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")}
			full.Allocatable = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("7")}
			full.VolumesInUse = []corev1.UniqueVolumeName{"kubernetes.io/csi/ebs^vol-1"}
			full.VolumesAttached = []corev1.AttachedVolume{{Name: "kubernetes.io/csi/ebs^vol-1"}}
			full.DaemonEndpoints = corev1.NodeDaemonEndpoints{KubeletEndpoint: corev1.DaemonEndpoint{Port: 10250}}
			node := &corev1.Node{
				Name: "n", Labels: map[string]string{"pool": "a"},
				ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
				Spec:          corev1.NodeSpec{Unschedulable: true},
				Status:        full,
			}
			out, err := by.Transform(node)
			if err != nil {
				t.Fatal(err)
			}
			slim, ok := out.(*corev1.Node)
			if !ok {
				t.Fatalf("transform returned %T", out)
			}
			if slim.ManagedFields != nil {
				t.Errorf("cached Node keeps managed fields %v", slim.ManagedFields)
			}
			if !equality.Semantic.DeepEqual(slim.Status, read) {
				t.Errorf("cached Node status = %+v, want only what the operator reads: %+v", slim.Status, read)
			}
			if !slim.Spec.Unschedulable || slim.Labels["pool"] != "a" {
				t.Errorf("cached Node lost its spec or labels: %+v", slim)
			}
		}
	}
}

func TestPollAfter_FastAtFirstThenSlow(t *testing.T) {
	ago := func(d time.Duration) *metav1.Time { at := metav1.NewTime(time.Now().Add(-d)); return &at }
	for _, tc := range []struct {
		name  string
		since *metav1.Time
		want  time.Duration
	}{
		{"just started", ago(time.Second), fastPoll},
		{"lasting", ago(fastPollWindow + time.Second), slowPoll},
		{"start unknown", nil, slowPoll},
	} {
		if got := pollAfter(tc.since); got != tc.want {
			t.Errorf("%s: pollAfter = %s, want %s", tc.name, got, tc.want)
		}
	}

	ng := &upgradev1alpha1.NodeGroupUpgrade{}
	ng.Status.NodeProgress = []upgradev1alpha1.NodeProgress{
		{Name: "a", StartedAt: ago(30 * time.Second)},
		{Name: "b", StartedAt: ago(2 * time.Minute)},
		{Name: "c"},
	}
	if got := batchStartedAt(ng, []string{"a", "b", "c", "gone"}); got == nil || !got.Equal(ng.Status.NodeProgress[1].StartedAt) {
		t.Errorf("batchStartedAt = %v, want the earliest start, b's", got)
	}
	if got := batchStartedAt(ng, []string{"c"}); got != nil {
		t.Errorf("batchStartedAt of an unstarted node = %v, want nil", got)
	}
}
