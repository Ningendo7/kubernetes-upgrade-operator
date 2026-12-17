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
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	crevent "sigs.k8s.io/controller-runtime/pkg/event"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

func newUpgradingTestReconciler(t *testing.T, ng *upgradev1alpha1.NodeGroupUpgrade, recorder events.EventRecorder) *NodeGroupUpgradeReconciler {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := upgradev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&upgradev1alpha1.NodeGroupUpgrade{}).
		WithObjects(ng).
		Build()
	return &NodeGroupUpgradeReconciler{Client: c, Recorder: recorder}
}

func TestHandleAdapterError_NotImplemented_PausesAndEmitsEvent(t *testing.T) {
	ng := &upgradev1alpha1.NodeGroupUpgrade{
		Name: "ng-1",
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Provider: upgradev1alpha1.ProviderAWSEKSManagedNodeGroup},
	}
	recorder := events.NewFakeRecorder(10)
	r := newUpgradingTestReconciler(t, ng, recorder)

	// Wrapped, not the bare sentinel - confirms errors.Is() sees through
	// wrapping the way a real adapter's error would be wrapped.
	wrapped := fmt.Errorf("calling BeginBatch: %w", provider.ErrNotImplemented)
	if _, err := r.handleAdapterError(context.Background(), ng, "BeginBatch", wrapped); err != nil {
		t.Fatalf("handleAdapterError: %v", err)
	}

	if ng.Status.Phase != upgradev1alpha1.NGPaused {
		t.Errorf("expected phase Paused, got %v", ng.Status.Phase)
	}

	select {
	case event := <-recorder.Events:
		if event == "" {
			t.Errorf("expected a non-empty event")
		}
	default:
		t.Errorf("expected an Event to be recorded for ErrNotImplemented")
	}
}

func TestHandleAdapterError_NotImplemented_NilRecorderDoesNotPanic(t *testing.T) {
	ng := &upgradev1alpha1.NodeGroupUpgrade{
		Name: "ng-1",
	}
	r := newUpgradingTestReconciler(t, ng, nil)

	if _, err := r.handleAdapterError(context.Background(), ng, "Precheck", provider.ErrNotImplemented); err != nil {
		t.Fatalf("handleAdapterError: %v", err)
	}
	if ng.Status.Phase != upgradev1alpha1.NGPaused {
		t.Errorf("expected phase Paused, got %v", ng.Status.Phase)
	}
}

func TestHandleAdapterError_GenericError_Fails(t *testing.T) {
	ng := &upgradev1alpha1.NodeGroupUpgrade{
		Name: "ng-1",
	}
	r := newUpgradingTestReconciler(t, ng, nil)

	if _, err := r.handleAdapterError(context.Background(), ng, "PollBatch", errors.New("boom")); err != nil {
		t.Fatalf("handleAdapterError: %v", err)
	}
	if ng.Status.Phase != upgradev1alpha1.NGFailed {
		t.Errorf("expected phase Failed, got %v", ng.Status.Phase)
	}
	if ng.Status.Message == "" {
		t.Errorf("expected a failure message to be recorded")
	}
}

// recordingAdapter behaves like fakeAdapter (BeginBatch no-op, PollBatch
// reports every node it is GIVEN as upgraded) but records which node
// names BeginBatch was actually called with, so a test can assert an
// already-satisfied node was never dispatched at all.
type recordingAdapter struct {
	providerType     upgradev1alpha1.ProviderType
	beginBatchCalled []string
}

func (f *recordingAdapter) Type() upgradev1alpha1.ProviderType { return f.providerType }
func (f *recordingAdapter) SupportsStrategy(s upgradev1alpha1.NodeGroupStrategy) bool {
	return true
}
func (f *recordingAdapter) Precheck(context.Context, provider.UpgradeContext) (bool, string, error) {
	return true, "", nil
}
func (f *recordingAdapter) BeginBatch(_ context.Context, _ provider.UpgradeContext, batch []corev1.Node) error {
	for _, n := range batch {
		f.beginBatchCalled = append(f.beginBatchCalled, n.Name)
	}
	return nil
}
func (f *recordingAdapter) PollBatch(_ context.Context, _ provider.UpgradeContext, batch []corev1.Node) ([]provider.NodeResult, error) {
	results := make([]provider.NodeResult, 0, len(batch))
	for _, n := range batch {
		results = append(results, provider.NodeResult{NodeName: n.Name, Phase: provider.NodePhaseUpgraded})
	}
	return results, nil
}
func (f *recordingAdapter) Verify(context.Context, provider.UpgradeContext) (bool, string, error) {
	return true, "", nil
}

// TestReconcileUpgrading_SkipsNodeAlreadyAtOrPastTarget:
// NodeGroupUpgrade.Spec.TargetVersion is one value applied to every member
// node, but a group's target is
// computed from its OLDEST member (see upgrade.GroupCurrentVersion) - so
// a different, already-ahead node in the same group would otherwise get
// dispatched a Job trying to install an OLDER version over a newer one.
func TestReconcileUpgrading_SkipsNodeAlreadyAtOrPastTarget(t *testing.T) {
	const providerType = upgradev1alpha1.ProviderKubeadm

	alreadyDone := &corev1.Node{
		Name:   "already-done",
		Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{KubeletVersion: "v1.31.9"}},
	}
	needsUpgrade := &corev1.Node{
		Name:   "needs-upgrade",
		Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{KubeletVersion: "v1.30.14"}},
	}

	started := metav1.Now()
	ng := &upgradev1alpha1.NodeGroupUpgrade{
		Name: "ng-1",
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
			Provider:      providerType,
			TargetVersion: "v1.31.9",
		},
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{
			Phase: upgradev1alpha1.NGUpgrading,
			NodeProgress: []upgradev1alpha1.NodeProgress{
				{Name: alreadyDone.Name, Phase: "Pending", StartedAt: &started},
				{Name: needsUpgrade.Name, Phase: "Pending", StartedAt: &started},
			},
		},
	}

	scheme := runtime.NewScheme()
	if err := upgradev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&upgradev1alpha1.NodeGroupUpgrade{}).
		WithObjects(ng, alreadyDone, needsUpgrade).
		Build()

	adapter := &recordingAdapter{providerType: providerType}
	registry := provider.NewRegistry()
	registry.Register(adapter)

	r := &NodeGroupUpgradeReconciler{Client: c, Adapters: registry}

	if _, err := r.reconcileUpgrading(context.Background(), ng); err != nil {
		t.Fatalf("reconcileUpgrading: %v", err)
	}

	if len(adapter.beginBatchCalled) != 1 || adapter.beginBatchCalled[0] != needsUpgrade.Name {
		t.Errorf("expected BeginBatch to be called with only %q, got %v", needsUpgrade.Name, adapter.beginBatchCalled)
	}

	idx := findNodeProgress(ng.Status.NodeProgress, alreadyDone.Name)
	if idx == -1 || ng.Status.NodeProgress[idx].Phase != "Upgraded" {
		t.Errorf("expected %q to be marked Upgraded without a Job, got %+v", alreadyDone.Name, ng.Status.NodeProgress)
	}
}

// unhealthyPrecheckAdapter is a recordingAdapter whose Precheck always
// reports the given result, counts how often it was called, and records
// the batch each call was shown.
type unhealthyPrecheckAdapter struct {
	recordingAdapter
	ready         bool
	err           error
	precheckCalls int
	sawBatches    [][]string
}

func (f *unhealthyPrecheckAdapter) Precheck(_ context.Context, uc provider.UpgradeContext) (bool, string, error) {
	f.precheckCalls++
	if uc.Group != nil {
		f.sawBatches = append(f.sawBatches, activeBatch(uc.Group.Status.NodeProgress))
	}
	return f.ready, "control plane unhealthy", f.err
}

func newAdapterTestReconciler(t *testing.T, adapter provider.Adapter, objs ...client.Object) *NodeGroupUpgradeReconciler {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := upgradev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&upgradev1alpha1.NodeGroupUpgrade{}).
		WithObjects(objs...).
		Build()
	registry := provider.NewRegistry()
	registry.Register(adapter)
	return &NodeGroupUpgradeReconciler{Client: c, Adapters: registry}
}

// TestReconcileUpgrading_DispatchedBatchIgnoresPrecheck: Precheck gates
// starting a batch only. A control-plane upgrade restarts etcd and the API
// server, so Precheck legitimately reports unhealthy (or errors) while a
// batch is running. Consulting it then would block polling, launch extra
// etcdctl Jobs onto the node being upgraded, and could fail the group while
// its upgrade is still running on the host.
func TestReconcileUpgrading_DispatchedBatchIgnoresPrecheck(t *testing.T) {
	const providerType = upgradev1alpha1.ProviderKubeadm
	node := &corev1.Node{
		Name:   "cp1",
		Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{KubeletVersion: "v1.30.14"}},
	}
	started := metav1.Now()
	ng := &upgradev1alpha1.NodeGroupUpgrade{
		Name: "ng-1",
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Provider: providerType, TargetVersion: "v1.31.14"},
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{
			Phase:        upgradev1alpha1.NGUpgrading,
			NodeProgress: []upgradev1alpha1.NodeProgress{{Name: node.Name, Phase: "Upgrading", StartedAt: &started}},
		},
	}
	adapter := &unhealthyPrecheckAdapter{
		providerType: providerType,
		err:          errors.New("etcd healthz: connection refused"),
	}
	r := newAdapterTestReconciler(t, adapter, ng, node)

	if _, err := r.reconcileUpgrading(context.Background(), ng); err != nil {
		t.Fatalf("reconcileUpgrading: %v", err)
	}
	if adapter.precheckCalls != 0 {
		t.Errorf("expected Precheck not to run for an already-dispatched batch, got %d calls", adapter.precheckCalls)
	}
	if len(adapter.beginBatchCalled) != 0 {
		t.Errorf("expected no BeginBatch for an already-dispatched batch, got %v", adapter.beginBatchCalled)
	}
	if ng.Status.Phase != upgradev1alpha1.NGVerifying {
		t.Errorf("expected the finished batch to move to Verifying, got %q (%s)", ng.Status.Phase, ng.Status.Message)
	}
}

// orderAdapter records the order of its Precheck and BeginBatch calls and
// reports every node it is given as still upgrading.
type orderAdapter struct {
	inProgressAdapter
	calls []string
}

func (f *orderAdapter) Precheck(context.Context, provider.UpgradeContext) (bool, string, error) {
	f.calls = append(f.calls, "Precheck")
	return true, "", nil
}

func (f *orderAdapter) BeginBatch(ctx context.Context, uc provider.UpgradeContext, batch []corev1.Node) error {
	f.calls = append(f.calls, "BeginBatch")
	return f.inProgressAdapter.BeginBatch(ctx, uc, batch)
}

// TestReconcileUpgrading_FailedWriteNeverPrechecksAStartedBatch: whatever
// write fails around starting a batch, Precheck never runs once the batch
// has started, since a control-plane upgrade restarts etcd and the API
// server under it. Each pass reads the group afresh, as the controller does.
func TestReconcileUpgrading_FailedWriteNeverPrechecksAStartedBatch(t *testing.T) {
	const providerType = upgradev1alpha1.ProviderKubeadm
	node := &corev1.Node{
		Name:   "cp1",
		Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{KubeletVersion: "v1.30.14"}},
	}
	started := metav1.Now()
	ng := &upgradev1alpha1.NodeGroupUpgrade{
		Name: "ng-1",
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Provider: providerType, TargetVersion: "v1.31.14"},
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{
			Phase:        upgradev1alpha1.NGUpgrading,
			NodeProgress: []upgradev1alpha1.NodeProgress{{Name: node.Name, Phase: "Pending", StartedAt: &started}},
		},
	}
	adapter := &orderAdapter{inProgressAdapter: inProgressAdapter{recordingAdapter{providerType: providerType}}}
	r := newAdapterTestReconciler(t, adapter, ng, node)
	conflicted := false
	conflictOnce := func() error {
		if conflicted {
			return nil
		}
		conflicted = true
		return apierrors.NewConflict(schema.GroupResource{Resource: "nodegroupupgrades"}, ng.Name, errors.New("modified"))
	}
	withWatch, ok := r.Client.(client.WithWatch)
	if !ok {
		t.Fatal("the test client cannot be intercepted")
	}
	r.Client = interceptor.NewClient(withWatch, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
			opts ...client.SubResourceUpdateOption) error {
			if err := conflictOnce(); err != nil {
				return err
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch,
			opts ...client.SubResourcePatchOption) error {
			if err := conflictOnce(); err != nil {
				return err
			}
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})

	for range 3 {
		var current upgradev1alpha1.NodeGroupUpgrade
		if err := r.Get(context.Background(), client.ObjectKeyFromObject(ng), &current); err != nil {
			t.Fatal(err)
		}
		_, _ = r.reconcileUpgrading(context.Background(), &current)
	}
	if !conflicted {
		t.Fatal("no status write was made")
	}
	begun := slices.Index(adapter.calls, "BeginBatch")
	if begun == -1 {
		t.Fatalf("the batch was never started: %v", adapter.calls)
	}
	if slices.Contains(adapter.calls[begun:], "Precheck") {
		t.Errorf("Precheck ran after the batch started: %v", adapter.calls)
	}
}

// TestReconcileUpgrading_PrecheckGatesNewBatch makes sure moving Precheck did
// not remove the gate itself: an unhealthy Precheck still blocks dispatch.
func TestReconcileUpgrading_PrecheckGatesNewBatch(t *testing.T) {
	const providerType = upgradev1alpha1.ProviderKubeadm
	node := &corev1.Node{
		Name:   "cp1",
		Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{KubeletVersion: "v1.30.14"}},
	}
	started := metav1.Now()
	ng := &upgradev1alpha1.NodeGroupUpgrade{
		Name: "ng-1",
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Provider: providerType, TargetVersion: "v1.31.14"},
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{
			Phase:        upgradev1alpha1.NGUpgrading,
			NodeProgress: []upgradev1alpha1.NodeProgress{{Name: node.Name, Phase: "Pending", StartedAt: &started}},
		},
	}
	adapter := &unhealthyPrecheckAdapter{providerType: providerType}
	r := newAdapterTestReconciler(t, adapter, ng, node)

	res, err := r.reconcileUpgrading(context.Background(), ng)
	if err != nil {
		t.Fatalf("reconcileUpgrading: %v", err)
	}
	if adapter.precheckCalls != 1 {
		t.Errorf("expected Precheck to gate the new batch once, got %d calls", adapter.precheckCalls)
	}
	if len(adapter.beginBatchCalled) != 0 {
		t.Errorf("expected no BeginBatch while Precheck is unhealthy, got %v", adapter.beginBatchCalled)
	}
	if res.RequeueAfter == 0 {
		t.Errorf("expected a requeue while waiting for Precheck")
	}
	if ng.Status.Phase != upgradev1alpha1.NGUpgrading {
		t.Errorf("expected phase to stay Upgrading, got %q", ng.Status.Phase)
	}
}

func newTimeoutTestReconciler(t *testing.T, adapter provider.Adapter, objs ...client.Object) *NodeGroupUpgradeReconciler {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{upgradev1alpha1.AddToScheme, corev1.AddToScheme, appsv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&upgradev1alpha1.NodeGroupUpgrade{}).
		WithIndex(&corev1.Pod{}, k8sutil.NodeNameIndexField, k8sutil.PodNodeName).
		WithObjects(withParents(objs...)...).
		Build()
	registry := provider.NewRegistry()
	registry.Register(adapter)
	return &NodeGroupUpgradeReconciler{Client: c, Adapters: registry}
}

// withParents returns objs plus a KubernetesUpgrade owning each group in
// objs that has no owner yet, as every group the operator creates has one.
// A group without one is not run; see parentOf.
func withParents(objs ...client.Object) []client.Object {
	out := slices.Clone(objs)
	for _, obj := range objs {
		ng, ok := obj.(*upgradev1alpha1.NodeGroupUpgrade)
		if !ok || metav1.GetControllerOf(ng) != nil {
			continue
		}
		parent := &upgradev1alpha1.KubernetesUpgrade{
			Name: "upgrade-of-" + ng.Name,
			UID:  types.UID("uid-upgrade-of-" + ng.Name),
		}
		setParent(ng, parent)
		out = append(out, parent)
	}
	return out
}

// setParent makes parent own ng, the way the KubernetesUpgrade controller
// links the groups it creates.
func setParent(ng *upgradev1alpha1.NodeGroupUpgrade, parent *upgradev1alpha1.KubernetesUpgrade) {
	if ng.Labels == nil {
		ng.Labels = map[string]string{}
	}
	ng.Labels[parentLabelKey] = parent.Name
	ng.OwnerReferences = []metav1.OwnerReference{
		*metav1.NewControllerRef(parent, upgradev1alpha1.GroupVersion.WithKind("KubernetesUpgrade")),
	}
}

// advanceClock moves r's clock d past where it is now, as if d passed.
func advanceClock(r *NodeGroupUpgradeReconciler, d time.Duration) {
	at := r.now().Add(d)
	r.clock = func() time.Time { return at }
}

func verifyingGroup(node string) *upgradev1alpha1.NodeGroupUpgrade {
	started := metav1.Now()
	return &upgradev1alpha1.NodeGroupUpgrade{
		Name:       "workers",
		Finalizers: []string{nodeGroupUpgradeFinalizer},
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
			TargetVersion: "v1.31.0",
			Role:          upgradev1alpha1.RoleWorker,
			Provider:      upgradev1alpha1.ProviderKubeadm,
			Nodes:         []string{node},
		},
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{
			Phase:        upgradev1alpha1.NGVerifying,
			NodeProgress: []upgradev1alpha1.NodeProgress{{Name: node, Phase: "Upgraded", StartedAt: &started}},
		},
	}
}

func stuckDaemonSetPod(node string) (*corev1.Pod, *appsv1.DaemonSet) {
	pod := &corev1.Pod{
		Name: "kube-proxy-x", Namespace: "kube-system",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "DaemonSet", Name: "kube-proxy", UID: "ds"}},
		Spec:            corev1.PodSpec{NodeName: node},
		Status: corev1.PodStatus{
			Phase:             corev1.PodPending,
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
			ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CreateContainerConfigError"}}}},
		},
	}
	ds := &appsv1.DaemonSet{
		Name: "kube-proxy", Namespace: "kube-system",
		Status: appsv1.DaemonSetStatus{NumberReady: 2},
	}
	return pod, ds
}

// TestVerifying_SystemPodsGateAndTimeOut: a node can come back Ready at the
// target version while its DaemonSet pods cannot start. Verification must
// wait on them, and give up with the reason once nodeReadyTimeoutSeconds
// runs out instead of waiting forever or moving on to the next node.
func TestVerifying_SystemPodsGateAndTimeOut(t *testing.T) {
	ctx := context.Background()
	ng := verifyingGroup("w1")
	pod, ds := stuckDaemonSetPod("w1")
	r := newTimeoutTestReconciler(t, &recordingAdapter{providerType: upgradev1alpha1.ProviderKubeadm},
		ng, readyNode("w1", "v1.31.0"), pod, ds)

	res, err := r.reconcileVerifying(ctx, ng)
	if err != nil {
		t.Fatal(err)
	}
	if ng.Status.Phase != upgradev1alpha1.NGVerifying || res.RequeueAfter == 0 {
		t.Fatalf("expected to keep waiting in Verifying, got phase %q result %+v", ng.Status.Phase, res)
	}
	if ng.Status.WaitingSince == nil {
		t.Fatal("expected the wait clock to start")
	}
	if ng.Status.NodeProgress[0].CompletedAt != nil {
		t.Fatal("node marked complete while its system pods were stuck")
	}

	advanceClock(r, defaultNodeReadyTimeout+time.Minute)
	if _, err := r.reconcileVerifying(ctx, ng); err != nil {
		t.Fatal(err)
	}
	if ng.Status.Phase != upgradev1alpha1.NGFailed {
		t.Fatalf("expected Failed after the timeout, got %q", ng.Status.Phase)
	}
	if !strings.Contains(ng.Status.Message, "CreateContainerConfigError") {
		t.Errorf("failure message should name the stuck pod's reason, got %q", ng.Status.Message)
	}
}

func TestVerifying_HonoursConfiguredTimeout(t *testing.T) {
	ctx := context.Background()
	ng := verifyingGroup("w1")
	limit := int32(30)
	ng.Spec.NodeReadyTimeoutSeconds = &limit
	pod, ds := stuckDaemonSetPod("w1")
	r := newTimeoutTestReconciler(t, &recordingAdapter{providerType: upgradev1alpha1.ProviderKubeadm},
		ng, readyNode("w1", "v1.31.0"), pod, ds)

	for range 2 {
		if _, err := r.reconcileVerifying(ctx, ng); err != nil {
			t.Fatal(err)
		}
		advanceClock(r, time.Minute)
	}
	if ng.Status.Phase != upgradev1alpha1.NGFailed {
		t.Fatalf("expected a 30s limit to fail a 1m wait, got %q", ng.Status.Phase)
	}
}

// TestVerifying_ClockStepDoesNotFailEarly: the wait's start reads 20
// minutes old, but this process has only just seen it, as when the
// operator's node clock steps forward or a replica whose clock runs ahead
// takes over. The group fails only once the limit has passed as this
// process measures it.
func TestVerifying_ClockStepDoesNotFailEarly(t *testing.T) {
	ctx := context.Background()
	ng := verifyingGroup("w1")
	past := metav1.NewTime(time.Now().Add(-20 * time.Minute))
	ng.Status.WaitingSince = &past
	pod, ds := stuckDaemonSetPod("w1")
	r := newTimeoutTestReconciler(t, &recordingAdapter{providerType: upgradev1alpha1.ProviderKubeadm},
		ng, readyNode("w1", "v1.31.0"), pod, ds)

	for _, step := range []time.Duration{0, defaultNodeReadyTimeout - time.Minute} {
		advanceClock(r, step)
		if _, err := r.reconcileVerifying(ctx, ng); err != nil {
			t.Fatal(err)
		}
		if ng.Status.Phase != upgradev1alpha1.NGVerifying {
			t.Fatalf("seen for %s of a %s limit: phase %q (%s), want still Verifying",
				step, defaultNodeReadyTimeout, ng.Status.Phase, ng.Status.Message)
		}
	}
	advanceClock(r, 2*time.Minute)
	if _, err := r.reconcileVerifying(ctx, ng); err != nil {
		t.Fatal(err)
	}
	if ng.Status.Phase != upgradev1alpha1.NGFailed {
		t.Fatalf("expected Failed once the limit passed, got %q", ng.Status.Phase)
	}
}

func TestVerifying_HealthyBatchCompletesAndClearsWait(t *testing.T) {
	ctx := context.Background()
	ng := verifyingGroup("w1")
	past := metav1.NewTime(time.Now().Add(-time.Minute))
	ng.Status.WaitingSince = &past
	r := newTimeoutTestReconciler(t, &recordingAdapter{providerType: upgradev1alpha1.ProviderKubeadm},
		ng, readyNode("w1", "v1.31.0"))

	if _, err := r.reconcileVerifying(ctx, ng); err != nil {
		t.Fatal(err)
	}
	if ng.Status.NodeProgress[0].CompletedAt == nil || ng.Status.Phase != upgradev1alpha1.NGDraining {
		t.Fatalf("expected the node to complete, got phase %q progress %+v", ng.Status.Phase, ng.Status.NodeProgress)
	}
	if ng.Status.WaitingSince != nil {
		t.Error("expected the wait clock to be cleared")
	}
}

func pendingBatchGroup(node string) *upgradev1alpha1.NodeGroupUpgrade {
	ng := verifyingGroup(node)
	ng.Status.Phase = upgradev1alpha1.NGUpgrading
	ng.Status.NodeProgress[0].Phase = "Drained"
	return ng
}

// TestPrecheck_ErrorsAreRetriedThenTimeOut: a Precheck error (an API server
// or etcd blip) must not fail the group on the spot, but a precheck that
// never passes must not hold the upgrade forever either.
func TestPrecheck_ErrorsAreRetriedThenTimeOut(t *testing.T) {
	ctx := context.Background()
	ng := pendingBatchGroup("w1")
	adapter := &unhealthyPrecheckAdapter{
		providerType: upgradev1alpha1.ProviderKubeadm,
		err:          errors.New("etcd healthz: connection refused"),
	}
	r := newTimeoutTestReconciler(t, adapter, ng, readyNode("w1", "v1.30.14"))

	if _, err := r.reconcileUpgrading(ctx, ng); err != nil {
		t.Fatal(err)
	}
	if ng.Status.Phase != upgradev1alpha1.NGUpgrading || ng.Status.WaitingSince == nil {
		t.Fatalf("expected to keep waiting with the clock started, got phase %q waitingSince %v", ng.Status.Phase, ng.Status.WaitingSince)
	}
	if len(adapter.beginBatchCalled) != 0 {
		t.Fatal("batch started despite a failing precheck")
	}

	advanceClock(r, defaultControlPlaneHealthTimeout+time.Minute)
	if _, err := r.reconcileUpgrading(ctx, ng); err != nil {
		t.Fatal(err)
	}
	if ng.Status.Phase != upgradev1alpha1.NGFailed || !strings.Contains(ng.Status.Message, "connection refused") {
		t.Fatalf("expected Failed naming the precheck error, got %q: %s", ng.Status.Phase, ng.Status.Message)
	}
}

// TestPrecheck_FailingBeforeABatchCordonsNothing: the precheck runs before
// a batch is cordoned, so a cluster that is not healthy enough to upgrade
// keeps its nodes schedulable while the group waits, and still has them
// schedulable when the group gives up. The precheck must still be shown
// the batch it is gating, which the etcd quorum check depends on.
func TestPrecheck_FailingBeforeABatchCordonsNothing(t *testing.T) {
	ctx := context.Background()
	adapter := &unhealthyPrecheckAdapter{providerType: upgradev1alpha1.ProviderKubeadm}
	r, ng := newGroupHarness(t, adapter, upgradev1alpha1.RoleWorker,
		readyNode("w1", "v1.30.0"), readyNode("w2", "v1.30.0"))
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
	reconcileOnce := func() {
		t.Helper()
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		if err := r.Get(ctx, req.NamespacedName, ng); err != nil {
			t.Fatal(err)
		}
	}
	assertNothingCordonedOrStarted := func() {
		t.Helper()
		for _, name := range []string{"w1", "w2"} {
			var node corev1.Node
			if err := r.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
				t.Fatal(err)
			}
			if node.Spec.Unschedulable {
				t.Errorf("node %s was cordoned although the precheck never passed", name)
			}
		}
		if active := activeBatch(ng.Status.NodeProgress); len(active) != 0 {
			t.Errorf("batch %v recorded as started although the precheck never passed", active)
		}
		if len(adapter.beginBatchCalled) != 0 {
			t.Errorf("batch dispatched although the precheck never passed: %v", adapter.beginBatchCalled)
		}
	}

	for i := 0; adapter.precheckCalls == 0; i++ {
		if i == 10 {
			t.Fatalf("precheck never ran; phase %q", ng.Status.Phase)
		}
		reconcileOnce()
	}
	if !slices.Equal(adapter.sawBatches[0], []string{"w1"}) {
		t.Errorf("expected the precheck to be shown the next batch [w1], got %v", adapter.sawBatches[0])
	}
	if ng.Status.WaitingSince == nil {
		t.Fatal("expected the wait clock to start")
	}
	assertNothingCordonedOrStarted()

	advanceClock(r, defaultControlPlaneHealthTimeout+time.Minute)
	reconcileOnce()
	if ng.Status.Phase != upgradev1alpha1.NGFailed || !strings.Contains(ng.Status.Message, "control plane unhealthy") {
		t.Fatalf("expected Failed naming the precheck reason, got %q: %s", ng.Status.Phase, ng.Status.Message)
	}
	assertNothingCordonedOrStarted()
}

// TestPrecheck_QuickDrainReusesThePassBeforeCordon: a batch drained within
// precheckReuseWindow of passing the precheck is dispatched on that result,
// not after a second round. An older pass, or one for another batch, does
// not count.
func TestPrecheck_QuickDrainReusesThePassBeforeCordon(t *testing.T) {
	ctx := context.Background()
	adapter := &unhealthyPrecheckAdapter{providerType: upgradev1alpha1.ProviderKubeadm, ready: true}
	r, ng := newGroupHarness(t, adapter, upgradev1alpha1.RoleWorker,
		readyNode("w1", "v1.30.0"), readyNode("w2", "v1.30.0"))
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
	for i := 0; len(adapter.beginBatchCalled) == 0; i++ {
		if i == 10 {
			t.Fatalf("batch never dispatched; phase %q", ng.Status.Phase)
		}
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		if err := r.Get(ctx, req.NamespacedName, ng); err != nil {
			t.Fatal(err)
		}
	}
	if adapter.precheckCalls != 1 {
		t.Errorf("precheck ran %d times for a batch drained at once, want 1", adapter.precheckCalls)
	}

	store := func(batch []string, age time.Duration) {
		r.prechecks.Store(ng.UID, precheckPass{batch: batch, at: time.Now().Add(-age)})
	}
	store([]string{"w1", "w2"}, 0)
	if !r.recentPrecheck(ng, []string{"w2", "w1"}) {
		t.Error("a fresh pass for the same batch, listed in another order, did not count")
	}
	if r.recentPrecheck(ng, []string{"w1", "w2"}) {
		t.Error("a pass counted twice")
	}
	store([]string{"w1"}, precheckReuseWindow+time.Second)
	if r.recentPrecheck(ng, []string{"w1"}) {
		t.Error("a pass older than the window counted")
	}
	store([]string{"w1"}, 0)
	if r.recentPrecheck(ng, []string{"w2"}) {
		t.Error("a pass for another batch counted")
	}
}

// TestPrecheck_TimeoutAfterDrainUncordonsTheBatch: health can drop while a
// batch drains, so the precheck runs again before dispatch. If it then
// never passes, the drained nodes were never touched, and the failed group
// must not leave them unschedulable.
func TestPrecheck_TimeoutAfterDrainUncordonsTheBatch(t *testing.T) {
	ctx := context.Background()
	ng := pendingBatchGroup("w1")
	past := metav1.NewTime(time.Now().Add(-defaultControlPlaneHealthTimeout - time.Minute))
	ng.Status.WaitingSince = &past
	node := readyNode("w1", "v1.30.14")
	node.Spec.Unschedulable = true
	node.Annotations = map[string]string{k8sutil.CordonedByAnnotation: cordonOwner(ng)}
	adapter := &unhealthyPrecheckAdapter{providerType: upgradev1alpha1.ProviderKubeadm}
	r := newTimeoutTestReconciler(t, adapter, ng, node)

	for range 2 {
		if _, err := r.reconcileUpgrading(ctx, ng); err != nil {
			t.Fatal(err)
		}
		advanceClock(r, defaultControlPlaneHealthTimeout+time.Minute)
	}
	if ng.Status.Phase != upgradev1alpha1.NGFailed || !strings.Contains(ng.Status.Message, "uncordoned [w1]") {
		t.Fatalf("expected Failed saying w1 was uncordoned, got %q: %s", ng.Status.Phase, ng.Status.Message)
	}
	var got corev1.Node
	if err := r.Get(ctx, client.ObjectKey{Name: "w1"}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.Unschedulable || got.Annotations[k8sutil.CordonedByAnnotation] != "" {
		t.Errorf("expected w1 uncordoned and its cordon annotation removed, got unschedulable=%v annotations=%v",
			got.Spec.Unschedulable, got.Annotations)
	}
	if len(adapter.beginBatchCalled) != 0 {
		t.Errorf("batch dispatched although the precheck never passed: %v", adapter.beginBatchCalled)
	}
}

func TestPrecheck_PassingClearsWaitAndStartsBatch(t *testing.T) {
	ctx := context.Background()
	ng := pendingBatchGroup("w1")
	past := metav1.NewTime(time.Now().Add(-time.Minute))
	ng.Status.WaitingSince = &past
	adapter := &recordingAdapter{providerType: upgradev1alpha1.ProviderKubeadm}
	r := newTimeoutTestReconciler(t, adapter, ng, readyNode("w1", "v1.30.14"))

	if _, err := r.reconcileUpgrading(ctx, ng); err != nil {
		t.Fatal(err)
	}
	if len(adapter.beginBatchCalled) != 1 {
		t.Fatalf("expected the batch to start, BeginBatch calls: %v", adapter.beginBatchCalled)
	}
	// Upgrading hands over to Verifying, which starts its own clock.
	if ng.Status.Phase != upgradev1alpha1.NGVerifying || ng.Status.WaitingSince == nil || !ng.Status.WaitingSince.After(past.Time) {
		t.Fatalf("expected Verifying with a fresh clock, got phase %q waitingSince %v", ng.Status.Phase, ng.Status.WaitingSince)
	}
}

// TestPaused_StopsTheWaitClock: time spent paused must not count toward a
// timeout, or unpausing after a long pause would fail the group at once.
func TestPaused_StopsTheWaitClock(t *testing.T) {
	ng := verifyingGroup("w1")
	ng.Spec.Paused = true
	past := metav1.NewTime(time.Now().Add(-time.Hour))
	ng.Status.WaitingSince = &past
	r := newTimeoutTestReconciler(t, &recordingAdapter{providerType: upgradev1alpha1.ProviderKubeadm}, ng, readyNode("w1", "v1.31.0"))

	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	var got upgradev1alpha1.NodeGroupUpgrade
	if err := r.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.WaitingSince != nil {
		t.Errorf("expected pausing to clear the wait clock, got %v", got.Status.WaitingSince)
	}
}

// TestOrphaned_GroupWithoutItsUpgradeStops: a group whose KubernetesUpgrade
// is gone, or is not the one that created it, must not start another batch,
// since nothing upgrades the rest of the cluster in step with it any more.
func TestOrphaned_GroupWithoutItsUpgradeStops(t *testing.T) {
	cases := []struct {
		name string
		// link makes ng's owner and returns the objects the cluster holds
		// besides ng.
		link        func(ng *upgradev1alpha1.NodeGroupUpgrade) []client.Object
		wantMessage string
	}{{
		name: "its upgrade was deleted",
		link: func(ng *upgradev1alpha1.NodeGroupUpgrade) []client.Object {
			setParent(ng, &upgradev1alpha1.KubernetesUpgrade{Name: "gone", UID: "uid-gone"})
			return nil
		},
		wantMessage: "KubernetesUpgrade gone, which owned this group, no longer exists",
	}, {
		name: "its upgrade was deleted and created again",
		link: func(ng *upgradev1alpha1.NodeGroupUpgrade) []client.Object {
			setParent(ng, &upgradev1alpha1.KubernetesUpgrade{Name: "again", UID: "uid-first"})
			return []client.Object{&upgradev1alpha1.KubernetesUpgrade{Name: "again", UID: "uid-second"}}
		},
		wantMessage: "KubernetesUpgrade again, which owned this group, was deleted and created again",
	}, {
		name: "its label names another upgrade",
		link: func(ng *upgradev1alpha1.NodeGroupUpgrade) []client.Object {
			parent := &upgradev1alpha1.KubernetesUpgrade{Name: "real", UID: "uid-real"}
			setParent(ng, parent)
			ng.Labels[parentLabelKey] = "other"
			return []client.Object{parent}
		},
		wantMessage: `owned by KubernetesUpgrade real but its ` + parentLabelKey + ` label says "other"`,
	}, {
		name: "its upgrade is there",
		link: func(ng *upgradev1alpha1.NodeGroupUpgrade) []client.Object {
			parent := &upgradev1alpha1.KubernetesUpgrade{Name: "present", UID: "uid-present"}
			setParent(ng, parent)
			return []client.Object{parent}
		},
	}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			ng := pendingBatchGroup("w1")
			// Set as if an earlier pass had found the group orphaned, so the
			// case with its upgrade present shows the condition is cleared.
			ng.Status.Conditions = []metav1.Condition{{
				Type: orphanedConditionType, Status: metav1.ConditionTrue,
				Reason: "NoKubernetesUpgrade", Message: "stale", LastTransitionTime: metav1.Now(),
			}}
			objs := append(tc.link(ng), ng, readyNode("w1", "v1.30.0"))
			adapter := &recordingAdapter{providerType: upgradev1alpha1.ProviderKubeadm}
			r := newTimeoutTestReconciler(t, adapter, objs...)

			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
			for range 5 {
				if _, err := r.Reconcile(ctx, req); err != nil {
					t.Fatal(err)
				}
			}
			var got upgradev1alpha1.NodeGroupUpgrade
			if err := r.Get(ctx, req.NamespacedName, &got); err != nil {
				t.Fatal(err)
			}
			cond := meta.FindStatusCondition(got.Status.Conditions, orphanedConditionType)
			if tc.wantMessage == "" {
				if cond != nil {
					t.Errorf("group with its upgrade still carries %s: %q", orphanedConditionType, cond.Message)
				}
				if len(adapter.beginBatchCalled) == 0 {
					t.Error("group with its upgrade never started its batch")
				}
				return
			}
			if cond == nil || cond.Status != metav1.ConditionTrue || !strings.Contains(cond.Message, tc.wantMessage) {
				t.Errorf("%s condition = %+v, want True containing %q", orphanedConditionType, cond, tc.wantMessage)
			}
			if len(adapter.beginBatchCalled) != 0 {
				t.Errorf("orphaned group started a batch on %v", adapter.beginBatchCalled)
			}
			if got.Status.Phase != upgradev1alpha1.NGUpgrading {
				t.Errorf("phase = %q, want it left at %q", got.Status.Phase, upgradev1alpha1.NGUpgrading)
			}
		})
	}
}

func TestBuildDesiredChild_PassesTimeouts(t *testing.T) {
	nodeReady, cpHealth := int32(120), int32(300)
	ku := &upgradev1alpha1.KubernetesUpgrade{
		Name: "u",
		Spec: upgradev1alpha1.KubernetesUpgradeSpec{
			TargetVersion: "v1.31.0",
			Defaults:      &upgradev1alpha1.UpgradeDefaults{NodeReadyTimeoutSeconds: &nodeReady},
			Safety:        &upgradev1alpha1.SafetyPolicy{ControlPlaneHealthTimeoutSeconds: &cpHealth},
		},
	}
	group := upgrade.DiscoveredGroup{Name: "control-plane", Role: upgradev1alpha1.RoleControlPlane, Provider: upgradev1alpha1.ProviderKubeadm, Nodes: []string{"cp1"}}
	child := buildDesiredChild(ku, group, "v1.31.0", nil, ku.Spec.Defaults)
	if child.Spec.NodeReadyTimeoutSeconds == nil || *child.Spec.NodeReadyTimeoutSeconds != nodeReady {
		t.Errorf("nodeReadyTimeoutSeconds = %v, want %d", child.Spec.NodeReadyTimeoutSeconds, nodeReady)
	}
	if child.Spec.ControlPlaneHealthTimeoutSeconds == nil || *child.Spec.ControlPlaneHealthTimeoutSeconds != cpHealth {
		t.Errorf("controlPlaneHealthTimeoutSeconds = %v, want %d", child.Spec.ControlPlaneHealthTimeoutSeconds, cpHealth)
	}
}

// inProgressAdapter reports every node as still upgrading, as the kubeadm
// adapter does for a Job whose pod sits on a node that went down.
type inProgressAdapter struct{ recordingAdapter }

func (f *inProgressAdapter) PollBatch(_ context.Context, _ provider.UpgradeContext, batch []corev1.Node) ([]provider.NodeResult, error) {
	results := make([]provider.NodeResult, 0, len(batch))
	for _, n := range batch {
		results = append(results, provider.NodeResult{NodeName: n.Name, Phase: provider.NodePhaseInProgress})
	}
	return results, nil
}

// TestUpgrading_NodeDownMidUpgradeTimesOut: a node that dies while its
// upgrade runs must fail the group once it has been NotReady longer than
// nodeReadyTimeoutSeconds, not leave it waiting on a Job nothing can
// finish. A node that comes back in time clears the clock.
func TestUpgrading_NodeDownMidUpgradeTimesOut(t *testing.T) {
	ctx := context.Background()
	ng := pendingBatchGroup("w2")
	ng.Spec.Strategy = upgradev1alpha1.StrategyInPlace
	ng.Status.NodeProgress[0].Phase = "Upgrading"
	node := readyNode("w2", "v1.30.14")
	node.Status.Conditions[0].Status = corev1.ConditionFalse
	r := newTimeoutTestReconciler(t, &inProgressAdapter{recordingAdapter{providerType: upgradev1alpha1.ProviderKubeadm}}, ng, node)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
	get := func() *upgradev1alpha1.NodeGroupUpgrade {
		var got upgradev1alpha1.NodeGroupUpgrade
		if err := r.Get(ctx, req.NamespacedName, &got); err != nil {
			t.Fatal(err)
		}
		return &got
	}

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	got := get()
	if got.Status.Phase != upgradev1alpha1.NGUpgrading || got.Status.WaitingSince == nil {
		t.Fatalf("first NotReady poll: phase %q waitingSince %v, want Upgrading with the clock started", got.Status.Phase, got.Status.WaitingSince)
	}

	// The node comes back: the clock stops.
	node.Status.Conditions[0].Status = corev1.ConditionTrue
	if err := r.Status().Update(ctx, node); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if got = get(); got.Status.WaitingSince != nil {
		t.Fatalf("node Ready again but wait clock still set: %v", got.Status.WaitingSince)
	}

	// It goes down again and stays down past the limit.
	node.Status.Conditions[0].Status = corev1.ConditionFalse
	if err := r.Status().Update(ctx, node); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		advanceClock(r, 11*time.Minute)
	}
	got = get()
	if got.Status.Phase != upgradev1alpha1.NGFailed || !strings.Contains(got.Status.Message, "stayed NotReady") {
		t.Fatalf("phase %q message %q, want Failed naming the NotReady node", got.Status.Phase, got.Status.Message)
	}
}

// TestUpgrading_NodeDeletedMidUpgradeIsDropped: a node deleted while its
// upgrade runs is dropped from the batch, so the rest of the group finishes
// instead of failing to read the node on every pass. A node that comes back
// under the same name is taken up again.
func TestUpgrading_NodeDeletedMidUpgradeIsDropped(t *testing.T) {
	ctx := context.Background()
	ng := pendingBatchGroup("w2")
	ng.Spec.Strategy = upgradev1alpha1.StrategyInPlace
	ng.Spec.Nodes = []string{"w1", "w2"}
	ng.Status.NodeProgress[0].Phase = progressUpgrading
	done := metav1.Now()
	ng.Status.NodeProgress = append([]upgradev1alpha1.NodeProgress{{
		Name: "w1", Phase: progressReady, ToVersion: "v1.31.0", StartedAt: &done, CompletedAt: &done,
	}}, ng.Status.NodeProgress...)
	recorder := events.NewFakeRecorder(20)
	r := newTimeoutTestReconciler(t, &inProgressAdapter{recordingAdapter{providerType: upgradev1alpha1.ProviderKubeadm}},
		ng, readyNode("w1", "v1.31.0"))
	r.Recorder = recorder
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}
	reconcile := func(passes int) *upgradev1alpha1.NodeGroupUpgrade {
		t.Helper()
		for i := range passes {
			if _, err := r.Reconcile(ctx, req); err != nil {
				t.Fatalf("pass %d: %v", i, err)
			}
		}
		var got upgradev1alpha1.NodeGroupUpgrade
		if err := r.Get(ctx, req.NamespacedName, &got); err != nil {
			t.Fatal(err)
		}
		return &got
	}

	got := reconcile(5)
	if got.Status.Phase != upgradev1alpha1.NGComplete || len(got.Status.NodeProgress) != 1 || got.Status.NodeProgress[0].Name != "w1" {
		t.Fatalf("phase %q progress %+v, want Complete with only w1 left", got.Status.Phase, got.Status.NodeProgress)
	}
	if ev := drainEvents(recorder); !slices.ContainsFunc(ev, func(e string) bool {
		return strings.Contains(e, "Node w2 was deleted during the upgrade")
	}) {
		t.Errorf("events = %q, want one saying w2 was deleted", ev)
	}

	if err := r.Create(ctx, readyNode("w2", "v1.30.14")); err != nil {
		t.Fatal(err)
	}
	got = reconcile(1)
	idx := findNodeProgress(got.Status.NodeProgress, "w2")
	if got.Status.Phase != upgradev1alpha1.NGDraining || idx == -1 || got.Status.NodeProgress[idx].CompletedAt != nil {
		t.Fatalf("after w2 came back: phase %q progress %+v, want the group reopened with w2 queued",
			got.Status.Phase, got.Status.NodeProgress)
	}
}

// drainEvents returns every event the fake recorder has buffered.
func drainEvents(recorder *events.FakeRecorder) []string {
	var got []string
	for {
		select {
		case e := <-recorder.Events:
			got = append(got, e)
		default:
			return got
		}
	}
}

// TestUpdateStatus_RecordsEachStoredTransitionOnce: a clean pass leaves a
// trail of node and group events, each transition once, and a write that
// stores nothing new records nothing.
func TestUpdateStatus_RecordsEachStoredTransitionOnce(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = upgradev1alpha1.AddToScheme(scheme)
	ng := &upgradev1alpha1.NodeGroupUpgrade{
		Name: "workers",
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{TargetVersion: "v1.31.14", Nodes: []string{"w1", "w2"}},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ng).
		WithStatusSubresource(&upgradev1alpha1.NodeGroupUpgrade{}).Build()
	recorder := events.NewFakeRecorder(20)
	r := &NodeGroupUpgradeReconciler{Client: c, Recorder: recorder}
	ctx := withPassStatus(context.Background(), *ng.Status.DeepCopy())

	ng.Status.Phase = upgradev1alpha1.NGDraining
	ng.Status.NodeProgress = []upgradev1alpha1.NodeProgress{
		{Name: "w1", Phase: progressDraining, ToVersion: "v1.31.14"},
		{Name: "w2", Phase: progressQueued, ToVersion: "v1.31.14"},
	}
	if err := r.updateStatus(ctx, ng); err != nil {
		t.Fatal(err)
	}
	if err := r.updateStatus(ctx, ng); err != nil {
		t.Fatal(err)
	}
	ng.Status.NodeProgress[0].Phase = progressUpgraded
	if err := r.updateStatus(ctx, ng); err != nil {
		t.Fatal(err)
	}
	ng.Status.Phase = upgradev1alpha1.NGFailed
	ng.Status.Message = "node w2 failed"
	ng.Status.NodeProgress[1].Phase = progressFailed
	ng.Status.NodeProgress[1].Error = "kubeadm refused"
	if err := r.updateStatus(ctx, ng); err != nil {
		t.Fatal(err)
	}

	got := drainEvents(recorder)
	want := []string{
		"Normal UpgradeStarted Upgrading 2 nodes to v1.31.14",
		"Normal NodeDraining Draining node w1",
		"Normal NodeUpgraded Upgraded node w1 to v1.31.14",
		"Warning NodeFailed Node w2 failed: kubeadm refused",
		"Warning UpgradeFailed node w2 failed",
	}
	if !slices.Equal(got, want) {
		t.Errorf("events =\n  %q\nwant\n  %q", got, want)
	}
}

func TestJobWatch_FinishedJobReconcilesItsGroup(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := upgradev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	mine := &upgradev1alpha1.NodeGroupUpgrade{Name: "cp", UID: "uid-cp"}
	other := &upgradev1alpha1.NodeGroupUpgrade{Name: "workers", UID: "uid-w"}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(mine, other).
		WithIndex(&upgradev1alpha1.NodeGroupUpgrade{}, groupUIDIndex,
			func(o client.Object) []string { return []string{string(o.GetUID())} }).
		Build()
	r := &NodeGroupUpgradeReconciler{Client: c}

	job := func(uid string, conds ...batchv1.JobConditionType) *batchv1.Job {
		j := &batchv1.Job{Name: "kuo-upgrade-1", Namespace: "executor"}
		if uid != "" {
			j.Labels = map[string]string{provider.GroupUIDLabel: uid}
		}
		for _, cond := range conds {
			j.Status.Conditions = append(j.Status.Conditions, batchv1.JobCondition{Type: cond, Status: corev1.ConditionTrue})
		}
		return j
	}

	got := r.groupOfJob(context.Background(), job("uid-cp"))
	want := []ctrl.Request{{Name: "cp"}}
	if !slices.Equal(got, want) {
		t.Errorf("groupOfJob = %v, want %v", got, want)
	}
	if got := r.groupOfJob(context.Background(), job("")); len(got) != 0 {
		t.Errorf("an unlabelled Job mapped to %v", got)
	}
	if got := r.groupOfJob(context.Background(), job("uid-deleted")); len(got) != 0 {
		t.Errorf("a Job of a deleted group mapped to %v", got)
	}

	for _, tc := range []struct {
		name     string
		old, new *batchv1.Job
		want     bool
	}{
		{"running", job("uid-cp"), job("uid-cp"), false},
		{"completes", job("uid-cp"), job("uid-cp", batchv1.JobSuccessCriteriaMet, batchv1.JobComplete), true},
		{"fails", job("uid-cp"), job("uid-cp", batchv1.JobFailureTarget, batchv1.JobFailed), true},
		// Pods may still be running until Complete or Failed is set.
		{"only a target reached", job("uid-cp"), job("uid-cp", batchv1.JobSuccessCriteriaMet), false},
		{"already finished", job("uid-cp", batchv1.JobComplete), job("uid-cp", batchv1.JobComplete), false},
	} {
		if got := jobFinished.Update(crevent.UpdateEvent{ObjectOld: tc.old, ObjectNew: tc.new}); got != tc.want {
			t.Errorf("%s: jobFinished = %v, want %v", tc.name, got, tc.want)
		}
	}
	if jobFinished.Create(crevent.CreateEvent{Object: job("uid-cp", batchv1.JobComplete)}) {
		t.Error("a created Job passed the filter")
	}
}

// TestHoldChanged: a group held back waits for no other event, so an edit
// to its upgrade that pauses or resumes it, or moves its deadline or
// window, must wake it; the rest of its updates, such as status writes,
// must not.
func TestHoldChanged(t *testing.T) {
	base := func(edit func(*upgradev1alpha1.KubernetesUpgradeSpec)) *upgradev1alpha1.KubernetesUpgrade {
		ku := &upgradev1alpha1.KubernetesUpgrade{Name: "up", Spec: upgradev1alpha1.KubernetesUpgradeSpec{
			TargetVersion: "v1.31.0",
			Deadline:      &metav1.Time{Time: time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)},
			MaintenanceWindow: &upgradev1alpha1.MaintenanceWindow{Windows: []upgradev1alpha1.TimeWindow{{
				Days: []upgradev1alpha1.Weekday{"Mon"}, Start: "22:00", DurationMinutes: 60,
			}}},
		}}
		if edit != nil {
			edit(&ku.Spec)
		}
		return ku
	}
	for _, tc := range []struct {
		name string
		edit func(*upgradev1alpha1.KubernetesUpgradeSpec)
		want bool
	}{
		{"nothing", nil, false},
		{"status only", nil, false},
		{"another field", func(s *upgradev1alpha1.KubernetesUpgradeSpec) { s.TargetVersion = "v1.32.0" }, false},
		{"paused", func(s *upgradev1alpha1.KubernetesUpgradeSpec) { s.Paused = true }, true},
		{"deadline moved", func(s *upgradev1alpha1.KubernetesUpgradeSpec) {
			s.Deadline = &metav1.Time{Time: s.Deadline.Add(time.Hour)}
		}, true},
		{"deadline removed", func(s *upgradev1alpha1.KubernetesUpgradeSpec) { s.Deadline = nil }, true},
		{"window moved", func(s *upgradev1alpha1.KubernetesUpgradeSpec) { s.MaintenanceWindow.Windows[0].Start = "21:00" }, true},
		{"window removed", func(s *upgradev1alpha1.KubernetesUpgradeSpec) { s.MaintenanceWindow = nil }, true},
	} {
		after := base(tc.edit)
		if tc.name == "status only" {
			after.Status.Phase = upgradev1alpha1.PhaseWorkersUpgrade
		}
		if got := holdChanged.Update(crevent.UpdateEvent{ObjectOld: base(nil), ObjectNew: after}); got != tc.want {
			t.Errorf("%s: holdChanged = %v, want %v", tc.name, got, tc.want)
		}
	}
}
