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
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	obs "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/observability"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

func newLeaseTestReconciler(objs ...client.Object) *KubernetesUpgradeReconciler {
	scheme := runtime.NewScheme()
	_ = coordinationv1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	return &KubernetesUpgradeReconciler{Client: c, LeaseNamespace: "operator-ns"}
}

func getLease(t *testing.T, r *KubernetesUpgradeReconciler) coordinationv1.Lease {
	t.Helper()
	var lease coordinationv1.Lease
	key := client.ObjectKey{Namespace: "operator-ns", Name: UpgradeLeaseName}
	if err := r.Get(context.Background(), key, &lease); err != nil {
		t.Fatalf("getting lease: %v", err)
	}
	return lease
}

func TestAcquireLease_FreshAcquire(t *testing.T) {
	r := newLeaseTestReconciler()
	acquired, err := r.acquireLease(context.Background(), "ns/upgrade-a")
	if err != nil {
		t.Fatalf("acquireLease: %v", err)
	}
	if !acquired {
		t.Fatalf("expected a fresh lease to be acquired")
	}
}

func TestAcquireLease_SameHolderRenews(t *testing.T) {
	r := newLeaseTestReconciler()
	ctx := context.Background()

	if acquired, err := r.acquireLease(ctx, "ns/upgrade-a"); err != nil || !acquired {
		t.Fatalf("first acquire: acquired=%v err=%v", acquired, err)
	}
	before := getLease(t, r)

	// A short real sleep so RenewTime measurably advances - acquireLease
	// uses metav1.NowMicro() (real wall-clock time) internally, with no
	// injectable clock, so this is the pragmatic way to observe renewal.
	time.Sleep(10 * time.Millisecond)

	if acquired, err := r.acquireLease(ctx, "ns/upgrade-a"); err != nil || !acquired {
		t.Fatalf("second acquire (renew): acquired=%v err=%v", acquired, err)
	}
	after := getLease(t, r)

	if !after.Spec.RenewTime.After(before.Spec.RenewTime.Time) {
		t.Errorf("expected RenewTime to advance on renewal: before=%v after=%v", before.Spec.RenewTime, after.Spec.RenewTime)
	}
}

func TestAcquireLease_DifferentHolderBlockedWhileFresh(t *testing.T) {
	r := newLeaseTestReconciler()
	ctx := context.Background()

	if acquired, err := r.acquireLease(ctx, "ns/upgrade-a"); err != nil || !acquired {
		t.Fatalf("first acquire: acquired=%v err=%v", acquired, err)
	}

	acquired, err := r.acquireLease(ctx, "ns/upgrade-b")
	if err != nil {
		t.Fatalf("acquireLease: %v", err)
	}
	if acquired {
		t.Errorf("expected a second holder to be blocked while the lease is still fresh")
	}
}

func TestAcquireLease_StaleLeaseIsReclaimed(t *testing.T) {
	staleTime := metav1.NewMicroTime(time.Now().Add(-2 * leaseDuration))
	holder := "ns/upgrade-a"
	existing := &coordinationv1.Lease{
		Name: UpgradeLeaseName, Namespace: "operator-ns",
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity: &holder,
			RenewTime:      &staleTime,
		},
	}
	r := newLeaseTestReconciler(existing)

	var acquired bool
	var err error
	for range 2 {
		if acquired, err = r.acquireLease(context.Background(), "ns/upgrade-b"); err != nil {
			t.Fatalf("acquireLease: %v", err)
		}
		advanceKUClock(r, leaseDuration+time.Second)
	}
	if !acquired {
		t.Errorf("expected a stale (crashed-holder) lease to be reclaimable by a different holder")
	}
}

// advanceKUClock moves r's clock d past where it is now, as if d passed.
func advanceKUClock(r *KubernetesUpgradeReconciler, d time.Duration) {
	at := r.now().Add(d)
	r.clock = func() time.Time { return at }
}

// TestAcquireLease_ClockStepDoesNotStealAnActiveLease: the lease reads 20
// minutes since its last renewal, but this process has only just seen it,
// as when the operator's node clock steps forward or a replica whose clock
// runs ahead takes over. A queued upgrade must not take it, and start
// alongside the active one, until it has gone unrenewed for leaseDuration
// as this process measures it.
func TestAcquireLease_ClockStepDoesNotStealAnActiveLease(t *testing.T) {
	renewed := metav1.NewMicroTime(time.Now().Add(-20 * time.Minute))
	holder := "ns/upgrade-a"
	r := newLeaseTestReconciler(&coordinationv1.Lease{
		Name: UpgradeLeaseName, Namespace: "operator-ns",
		Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, RenewTime: &renewed},
	})
	ctx := context.Background()

	for _, step := range []time.Duration{0, leaseDuration - time.Minute} {
		advanceKUClock(r, step)
		if acquired, err := r.acquireLease(ctx, "ns/upgrade-b"); err != nil || acquired {
			t.Fatalf("lease seen unrenewed for %s of %s: acquired=%v err=%v, want held by %s",
				step, leaseDuration, acquired, err, holder)
		}
	}
	advanceKUClock(r, 2*time.Minute)
	if acquired, err := r.acquireLease(ctx, "ns/upgrade-b"); err != nil || !acquired {
		t.Fatalf("lease unrenewed past %s: acquired=%v err=%v, want reclaimed", leaseDuration, acquired, err)
	}
}

// TestRateLimiter_RetriesWellWithinTheLeaseDuration: a reconcile that
// keeps failing is retried often enough that its upgrade renews the lease
// before it runs out, or a queued upgrade could take it.
func TestRateLimiter_RetriesWellWithinTheLeaseDuration(t *testing.T) {
	limiter := rateLimiter()
	req := ctrl.Request{Name: "up"}
	var longest time.Duration
	for range 30 {
		longest = max(longest, limiter.When(req))
	}
	if longest > leaseDuration/2 {
		t.Errorf("retry delay reached %s after 30 failures; want at most half of leaseDuration (%s)", longest, leaseDuration)
	}
}

func TestReleaseLease_OnlyOwnerCanRelease(t *testing.T) {
	r := newLeaseTestReconciler()
	ctx := context.Background()

	if acquired, err := r.acquireLease(ctx, "ns/upgrade-a"); err != nil || !acquired {
		t.Fatalf("acquire: acquired=%v err=%v", acquired, err)
	}

	obs.EtcdQuorumHealthy.WithLabelValues("etcdctl").Set(0)
	t.Cleanup(obs.ClearEtcdQuorum)

	// A non-owner "releasing" is a silent no-op, not an error.
	if err := r.releaseLease(ctx, "ns/upgrade-b"); err != nil {
		t.Fatalf("releaseLease (not owner): %v", err)
	}
	_ = getLease(t, r) // still exists - would Fatalf inside getLease otherwise
	if n := testutil.CollectAndCount(obs.EtcdQuorumHealthy); n != 1 {
		t.Errorf("%d etcd quorum series after another upgrade released nothing, want the holder's reading kept", n)
	}

	if err := r.releaseLease(ctx, "ns/upgrade-a"); err != nil {
		t.Fatalf("releaseLease (owner): %v", err)
	}
	var deleted coordinationv1.Lease
	key := client.ObjectKey{Namespace: "operator-ns", Name: UpgradeLeaseName}
	if err := r.Get(ctx, key, &deleted); err == nil {
		t.Errorf("expected lease to be deleted after the actual owner released it")
	}
	if n := testutil.CollectAndCount(obs.EtcdQuorumHealthy); n != 0 {
		t.Errorf("%d etcd quorum series after the holder released the lease, want none", n)
	}
}

// leaseSeries returns the lease metric's series, holder to Unix time.
func leaseSeries(t *testing.T) map[string]int64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 8)
	obs.UpgradeLeaseAcquiredTimestampSeconds.Collect(ch)
	close(ch)
	series := map[string]int64{}
	for m := range ch {
		var out dto.Metric
		if err := m.Write(&out); err != nil {
			t.Fatal(err)
		}
		series[out.GetLabel()[0].GetValue()] = int64(out.GetGauge().GetValue())
	}
	return series
}

// TestLeaseMetric_FollowsTheStoredLease: the metric names the upgrade
// holding the lease, by name alone, and when it took it, as the Lease
// records it. A
// manager that starts while an upgrade holds the lease, whether it is that
// upgrade or one queued behind it that reconciles first, shows the holder
// from the stored acquire time, renewals keep that time, a takeover starts
// again, and nothing is shown once no upgrade holds the lease.
func TestLeaseMetric_FollowsTheStoredLease(t *testing.T) {
	acquired := metav1.NewMicroTime(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	holder := "upgrade-a/uid-a"
	r := newLeaseTestReconciler(&coordinationv1.Lease{
		Name: UpgradeLeaseName, Namespace: "operator-ns",
		Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, AcquireTime: &acquired, RenewTime: &acquired},
	})
	r.clock = func() time.Time { return acquired.Add(3 * time.Hour) }
	ctx := context.Background()
	obs.ClearUpgradeLease()
	t.Cleanup(obs.ClearUpgradeLease)
	want := func(step string, series map[string]int64) {
		t.Helper()
		if got := leaseSeries(t); !maps.Equal(got, series) {
			t.Fatalf("%s: lease metric %v, want %v", step, got, series)
		}
	}

	if ok, err := r.acquireLease(ctx, "upgrade-b/uid-b"); err != nil || ok {
		t.Fatalf("queued upgrade took a held lease: acquired=%v err=%v", ok, err)
	}
	want("queued upgrade reconciled first", map[string]int64{"upgrade-a": acquired.Unix()})

	obs.ClearUpgradeLease()
	advanceKUClock(r, time.Minute)
	if ok, err := r.acquireLease(ctx, "upgrade-a/uid-a"); err != nil || !ok {
		t.Fatalf("holder could not renew: acquired=%v err=%v", ok, err)
	}
	want("holder renewed", map[string]int64{"upgrade-a": acquired.Unix()})

	advanceKUClock(r, leaseDuration+time.Minute)
	if _, err := r.acquireLease(ctx, "upgrade-b/uid-b"); err != nil {
		t.Fatal(err)
	}
	advanceKUClock(r, leaseDuration+time.Minute)
	if ok, err := r.acquireLease(ctx, "upgrade-b/uid-b"); err != nil || !ok {
		t.Fatalf("stale lease not taken over: acquired=%v err=%v", ok, err)
	}
	want("taken over", map[string]int64{"upgrade-b": r.now().Unix()})

	if err := r.releaseLease(ctx, "upgrade-b/uid-b"); err != nil {
		t.Fatal(err)
	}
	want("released", map[string]int64{})

	if ok, err := r.acquireLease(ctx, "upgrade-c/uid-c"); err != nil || !ok {
		t.Fatalf("free lease not taken: acquired=%v err=%v", ok, err)
	}
	want("taken while free", map[string]int64{"upgrade-c": r.now().Unix()})

	lease := getLease(t, r)
	if err := r.Delete(ctx, &lease); err != nil {
		t.Fatal(err)
	}
	if err := r.releaseLease(ctx, "upgrade-c/uid-c"); err != nil {
		t.Fatal(err)
	}
	want("lease deleted by hand, then released", map[string]int64{})
}

// TestLeaseMetric_RenewalRecordsAnAcquireTimeTheLeaseLacks: a Lease
// written without an acquire time shows no time until the holder's next
// renewal records one.
func TestLeaseMetric_RenewalRecordsAnAcquireTimeTheLeaseLacks(t *testing.T) {
	renewed := metav1.NewMicroTime(time.Now())
	holder := "upgrade-a"
	r := newLeaseTestReconciler(&coordinationv1.Lease{
		Name: UpgradeLeaseName, Namespace: "operator-ns",
		Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, RenewTime: &renewed},
	})
	obs.SetUpgradeLease("upgrade-a", time.Unix(0, 0))
	t.Cleanup(obs.ClearUpgradeLease)

	if ok, err := r.acquireLease(context.Background(), "upgrade-b"); err != nil || ok {
		t.Fatalf("queued upgrade took a held lease: acquired=%v err=%v", ok, err)
	}
	if got := leaseSeries(t); len(got) != 0 {
		t.Errorf("lease metric %v for a Lease with no acquire time, want none", got)
	}
	if ok, err := r.acquireLease(context.Background(), "upgrade-a"); err != nil || !ok {
		t.Fatalf("holder could not renew: acquired=%v err=%v", ok, err)
	}
	lease := getLease(t, r)
	if lease.Spec.AcquireTime == nil {
		t.Fatal("renewal left the Lease without an acquire time")
	}
	if got := leaseSeries(t); !maps.Equal(got, map[string]int64{"upgrade-a": lease.Spec.AcquireTime.Unix()}) {
		t.Errorf("lease metric %v, want upgrade-a at %d", got, lease.Spec.AcquireTime.Unix())
	}
}

// TestFailedUpgrade_KeepsTheLeaseWhileABatchIsUnderWay: a failed upgrade's
// other groups finish the batches they have under way (see
// haltBeforeNextBatch), so no other upgrade may start on the cluster
// until they are done.
func TestFailedUpgrade_KeepsTheLeaseWhileABatchIsUnderWay(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = coordinationv1.AddToScheme(scheme)
	_ = upgradev1alpha1.AddToScheme(scheme)
	ku := &upgradev1alpha1.KubernetesUpgrade{
		Name: "up", UID: "uid-up", Finalizers: []string{kubernetesUpgradeFinalizer},
		Spec:   upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.31.14"},
		Status: upgradev1alpha1.KubernetesUpgradeStatus{Phase: upgradev1alpha1.PhaseFailed},
	}
	started := metav1.Now()
	child := &upgradev1alpha1.NodeGroupUpgrade{
		Name: "up-workers",
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{
			Phase:        upgradev1alpha1.NGUpgrading,
			NodeProgress: []upgradev1alpha1.NodeProgress{{Name: "w-1", StartedAt: &started}},
		},
	}
	setParent(child, ku)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ku, child).
		WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{}, &upgradev1alpha1.NodeGroupUpgrade{}).
		Build()
	r := &KubernetesUpgradeReconciler{Client: c, LeaseNamespace: "operator-ns"}
	ctx := context.Background()
	if acquired, err := r.acquireLease(ctx, leaseHolderID(ku)); err != nil || !acquired {
		t.Fatalf("acquire: acquired=%v err=%v", acquired, err)
	}
	reconcile := func() {
		t.Helper()
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ku)}); err != nil {
			t.Fatal(err)
		}
	}

	// A reading the upgrade's last etcd check left unhealthy.
	obs.EtcdQuorumHealthy.WithLabelValues("apiserver_proxy").Set(0)
	t.Cleanup(obs.ClearEtcdQuorum)

	reconcile()
	if lease := getLease(t, r); ptr.Deref(lease.Spec.HolderIdentity, "") != leaseHolderID(ku) {
		t.Fatalf("lease held by %q while w-1's batch is under way, want %q",
			ptr.Deref(lease.Spec.HolderIdentity, ""), leaseHolderID(ku))
	}
	if n := testutil.CollectAndCount(obs.EtcdQuorumHealthy); n != 1 {
		t.Errorf("%d etcd quorum series while the upgrade holds the lease, want its reading kept", n)
	}

	child.Status.NodeProgress[0].CompletedAt = ptr.To(metav1.Now())
	if err := r.Status().Update(ctx, child); err != nil {
		t.Fatal(err)
	}
	reconcile()
	var lease coordinationv1.Lease
	if err := r.Get(ctx, client.ObjectKey{Namespace: "operator-ns", Name: UpgradeLeaseName}, &lease); err == nil {
		t.Errorf("lease still held by %q after the last batch finished", ptr.Deref(lease.Spec.HolderIdentity, ""))
	}
	if n := testutil.CollectAndCount(obs.EtcdQuorumHealthy); n != 0 {
		t.Errorf("%d etcd quorum series after the upgrade ended, want none: nothing checks etcd any more", n)
	}
}

// preflightingAdapter is a fakeAdapter whose preflight answers are set by
// the test, recording which groups it was asked about.
type preflightingAdapter struct {
	fakeAdapter
	done    bool
	failure string
	asked   []provider.UpgradeContext
	// unhealthy is Postcheck's reason; empty passes.
	unhealthy   string
	postchecked []provider.UpgradeContext
}

func (p *preflightingAdapter) Preflight(_ context.Context, uc provider.UpgradeContext) (bool, string, error) {
	p.asked = append(p.asked, uc)
	return p.done, p.failure, nil
}

func (p *preflightingAdapter) Postcheck(_ context.Context, uc provider.UpgradeContext) (bool, string, error) {
	p.postchecked = append(p.postchecked, uc)
	return p.unhealthy == "", p.unhealthy, nil
}

// newPreflightTestReconciler returns a reconciler for a KubernetesUpgrade
// in Prechecks with a control-plane and a worker group, each with a Ready
// node one minor behind the target, and adapter answering preflight and
// postchecks for both groups.
func newPreflightTestReconciler(t *testing.T, adapter *preflightingAdapter) (*KubernetesUpgradeReconciler, *upgradev1alpha1.KubernetesUpgrade) {
	t.Helper()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = upgradev1alpha1.AddToScheme(scheme)

	ku := &upgradev1alpha1.KubernetesUpgrade{
		Name: "up",
		Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.31.14"},
		Status: upgradev1alpha1.KubernetesUpgradeStatus{
			Phase: upgradev1alpha1.PhasePrechecks,
			DiscoveredGroups: []upgradev1alpha1.DiscoveredGroupStatus{
				{Name: "control-plane", Provider: upgradev1alpha1.ProviderKubeadm, Role: upgradev1alpha1.RoleControlPlane,
					Strategy: upgradev1alpha1.StrategyInPlace, ChildRefName: "up-control-plane"},
				{Name: "workers", Provider: upgradev1alpha1.ProviderKubeadm, Role: upgradev1alpha1.RoleWorker,
					Strategy: upgradev1alpha1.StrategyInPlace, ChildRefName: "up-workers"},
			},
		},
	}
	child := func(name, nodeName string) *upgradev1alpha1.NodeGroupUpgrade {
		return &upgradev1alpha1.NodeGroupUpgrade{
			Name: name,
			Spec: upgradev1alpha1.NodeGroupUpgradeSpec{TargetVersion: "v1.31.14", Hold: true, Nodes: []string{nodeName}},
		}
	}
	node := func(name string) *corev1.Node {
		return &corev1.Node{
			Name: name,
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				NodeInfo:   corev1.NodeSystemInfo{KubeletVersion: "v1.30.14"},
			},
		}
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(ku, child("up-control-plane", "cp-1"), child("up-workers", "w-1"), node("cp-1"), node("w-1")).
		WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{}).
		Build()
	adapter.providerType = upgradev1alpha1.ProviderKubeadm
	adapters := provider.NewRegistry()
	adapters.Register(adapter)
	return &KubernetesUpgradeReconciler{Client: c, Adapters: adapters}, ku
}

func reconcilePrechecksOnce(t *testing.T, r *KubernetesUpgradeReconciler) *upgradev1alpha1.KubernetesUpgrade {
	t.Helper()
	var ku upgradev1alpha1.KubernetesUpgrade
	if err := r.Get(context.Background(), client.ObjectKey{Name: "up"}, &ku); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcilePrechecks(context.Background(), &ku); err != nil {
		t.Fatalf("reconcilePrechecks: %v", err)
	}
	if err := r.Get(context.Background(), client.ObjectKey{Name: "up"}, &ku); err != nil {
		t.Fatal(err)
	}
	return &ku
}

// TestPrechecks_WaitsForEveryGroupsPreflight: no group is released while
// any group's preflight is still running.
func TestPrechecks_WaitsForEveryGroupsPreflight(t *testing.T) {
	adapter := &preflightingAdapter{}
	r, _ := newPreflightTestReconciler(t, adapter)

	ku := reconcilePrechecksOnce(t, r)
	cond := meta.FindStatusCondition(ku.Status.Conditions, preflightConditionType)
	if cond == nil || cond.Status != metav1.ConditionUnknown {
		t.Fatalf("expected the first pass to mark preflight as running, got %+v", cond)
	}

	ku = reconcilePrechecksOnce(t, r)
	if ku.Status.Phase != upgradev1alpha1.PhasePrechecks {
		t.Fatalf("expected to stay in Prechecks while preflight runs, got %s", ku.Status.Phase)
	}
	if len(adapter.asked) != 2 {
		t.Fatalf("expected both groups asked, got %d calls", len(adapter.asked))
	}
	for _, uc := range adapter.asked {
		if uc.Group == nil || uc.TargetVersion != "v1.31.14" || uc.Group.Spec.TargetVersion != uc.TargetVersion {
			t.Errorf("expected the child group and its target, got group %v target %q", uc.Group, uc.TargetVersion)
		}
	}

	adapter.done = true
	ku = reconcilePrechecksOnce(t, r)
	if ku.Status.Phase != upgradev1alpha1.PhaseControlPlaneUpgrade {
		t.Errorf("expected ControlPlaneUpgrade once every group passed, got %s", ku.Status.Phase)
	}
	if cond := meta.FindStatusCondition(ku.Status.Conditions, preflightConditionType); cond == nil ||
		cond.Status != metav1.ConditionTrue {
		t.Errorf("expected the Preflight condition True, got %+v", cond)
	}
}

// TestPrechecks_WaitsVisiblyForNotReadyNodesOfTheUpgrade: Prechecks waits
// for the nodes it will upgrade to be Ready, and says so in status. A node
// the upgrade leaves alone, such as one long dead outside its scope, must
// not hold it in Prechecks with nothing but a log line to say why.
func TestPrechecks_WaitsVisiblyForNotReadyNodesOfTheUpgrade(t *testing.T) {
	adapter := &preflightingAdapter{done: true}
	r, _ := newPreflightTestReconciler(t, adapter)
	ctx := context.Background()
	outside := &corev1.Node{Name: "dead-outside-scope", Status: corev1.NodeStatus{
		Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionUnknown}},
	}}
	if err := r.Create(ctx, outside); err != nil {
		t.Fatal(err)
	}
	setReady := func(name string, status corev1.ConditionStatus) {
		t.Helper()
		var n corev1.Node
		if err := r.Get(ctx, client.ObjectKey{Name: name}, &n); err != nil {
			t.Fatal(err)
		}
		n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status, Reason: "KubeletNotReady"}}
		if err := r.Status().Update(ctx, &n); err != nil {
			t.Fatal(err)
		}
	}

	setReady("w-1", corev1.ConditionFalse)
	reconcilePrechecksOnce(t, r)
	ku := reconcilePrechecksOnce(t, r)
	cond := meta.FindStatusCondition(ku.Status.Conditions, waitingConditionType)
	if ku.Status.Phase != upgradev1alpha1.PhasePrechecks || cond == nil || cond.Status != metav1.ConditionTrue ||
		!strings.Contains(ku.Status.Message, "w-1") {
		t.Fatalf("phase=%s waiting=%+v message=%q; want Prechecks, Waiting=True and a message naming w-1",
			ku.Status.Phase, cond, ku.Status.Message)
	}
	if strings.Contains(ku.Status.Message, outside.Name) {
		t.Errorf("message %q names a node the upgrade leaves alone", ku.Status.Message)
	}
	if len(adapter.asked) != 0 {
		t.Errorf("preflight ran while a node of the upgrade was NotReady")
	}

	setReady("w-1", corev1.ConditionTrue)
	for range 2 {
		ku = reconcilePrechecksOnce(t, r)
	}
	if ku.Status.Phase != upgradev1alpha1.PhaseControlPlaneUpgrade {
		t.Fatalf("phase=%s message=%q; want the upgrade to go ahead with only a node outside it NotReady",
			ku.Status.Phase, ku.Status.Message)
	}
	if meta.FindStatusCondition(ku.Status.Conditions, waitingConditionType) != nil {
		t.Errorf("Waiting marker left after the node became Ready: %+v", ku.Status.Conditions)
	}
}

// setNodeReady sets node name's Ready condition in the test client.
func setNodeReady(t *testing.T, c client.Client, name string, status corev1.ConditionStatus) {
	t.Helper()
	var n corev1.Node
	if err := c.Get(context.Background(), client.ObjectKey{Name: name}, &n); err != nil {
		t.Fatal(err)
	}
	n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status, Reason: "KubeletNotReady"}}
	if err := c.Status().Update(context.Background(), &n); err != nil {
		t.Fatal(err)
	}
}

// TestNodeReadyWait_EndsAfterATimeout: before upgrading and after each hop,
// the upgrade waits for its own nodes to be Ready, but not forever: it
// holds the lease all the while, so every other upgrade waits with it.
// Postchecks, like Prechecks, ignores a node the upgrade leaves alone.
func TestNodeReadyWait_EndsAfterATimeout(t *testing.T) {
	for _, phase := range []upgradev1alpha1.KubernetesUpgradePhase{
		upgradev1alpha1.PhasePrechecks, upgradev1alpha1.PhasePostchecks,
	} {
		t.Run(string(phase), func(t *testing.T) {
			r, ku := newPreflightTestReconciler(t, &preflightingAdapter{done: true})
			ctx := context.Background()
			ku.Status.Phase = phase
			ku.Status.StepPlan = []upgradev1alpha1.UpgradeStep{{FromVersion: "v1.30.14", ToVersion: "v1.31.14"}}
			if err := r.Status().Update(ctx, ku); err != nil {
				t.Fatal(err)
			}
			pass := func() *upgradev1alpha1.KubernetesUpgrade {
				t.Helper()
				var got upgradev1alpha1.KubernetesUpgrade
				if err := r.Get(ctx, client.ObjectKey{Name: "up"}, &got); err != nil {
					t.Fatal(err)
				}
				var err error
				if phase == upgradev1alpha1.PhasePrechecks {
					_, err = r.reconcilePrechecks(ctx, &got)
				} else {
					_, err = r.reconcilePostchecks(ctx, &got)
				}
				if err != nil {
					t.Fatal(err)
				}
				if err := r.Get(ctx, client.ObjectKey{Name: "up"}, &got); err != nil {
					t.Fatal(err)
				}
				return &got
			}

			setNodeReady(t, r.Client, "w-1", corev1.ConditionFalse)
			pass()
			got := pass()
			cond := meta.FindStatusCondition(got.Status.Conditions, waitingConditionType)
			if got.Status.Phase != phase || cond == nil || cond.Reason != nodeNotReadyReason ||
				!strings.Contains(got.Status.Message, "w-1") {
				t.Fatalf("phase=%s waiting=%+v message=%q; want %s, waiting on w-1", got.Status.Phase, cond, got.Status.Message, phase)
			}
			// The lease check before every phase must not restart the wait.
			if clearWaitingCondition(got) {
				t.Errorf("the lease check cleared the wait for a NotReady node")
			}

			advanceKUClock(r, nodeNotReadyTimeout+time.Minute)
			got = pass()
			if got.Status.Phase != upgradev1alpha1.PhaseFailed || !strings.Contains(got.Status.Message, "w-1") {
				t.Fatalf("phase=%s message=%q; want Failed naming w-1", got.Status.Phase, got.Status.Message)
			}
		})
	}

	t.Run("Postchecks ignores a node outside the upgrade", func(t *testing.T) {
		r, ku := newPreflightTestReconciler(t, &preflightingAdapter{done: true})
		ctx := context.Background()
		outside := &corev1.Node{Name: "dead-outside-scope"}
		if err := r.Create(ctx, outside); err != nil {
			t.Fatal(err)
		}
		setNodeReady(t, r.Client, outside.Name, corev1.ConditionUnknown)
		for _, n := range []string{"cp-1", "w-1"} {
			upgradeKubelet(t, r.Client, n)
		}
		ku.Status.Phase = upgradev1alpha1.PhasePostchecks
		ku.Status.StepPlan = []upgradev1alpha1.UpgradeStep{{FromVersion: "v1.30.14", ToVersion: "v1.31.14"}}
		if err := r.Status().Update(ctx, ku); err != nil {
			t.Fatal(err)
		}
		if _, err := r.reconcilePostchecks(ctx, ku); err != nil {
			t.Fatal(err)
		}
		var got upgradev1alpha1.KubernetesUpgrade
		if err := r.Get(ctx, client.ObjectKey{Name: "up"}, &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.Phase != upgradev1alpha1.PhaseComplete {
			t.Errorf("phase=%s message=%q; want Complete with only a node outside the upgrade NotReady",
				got.Status.Phase, got.Status.Message)
		}
	})
}

// TestPostchecks_HealthMustHold: after the last hop the upgrade completes
// only once every group's provider checks have passed, at the hop's
// target, and kept passing without a break for PostcheckHold. Checks that
// never pass fail the upgrade with their reason.
func TestPostchecks_HealthMustHold(t *testing.T) {
	setup := func(t *testing.T, adapter *preflightingAdapter) (
		*KubernetesUpgradeReconciler, func() *upgradev1alpha1.KubernetesUpgrade) {
		t.Helper()
		r, ku := newPreflightTestReconciler(t, adapter)
		r.PostcheckHold = time.Minute
		start := time.Now()
		r.clock = func() time.Time { return start }
		for _, n := range []string{"cp-1", "w-1"} {
			upgradeKubelet(t, r.Client, n)
		}
		ku.Status.Phase = upgradev1alpha1.PhasePostchecks
		ku.Status.StepPlan = []upgradev1alpha1.UpgradeStep{{FromVersion: "v1.30.14", ToVersion: "v1.31.14"}}
		if err := r.Status().Update(context.Background(), ku); err != nil {
			t.Fatal(err)
		}
		return r, func() *upgradev1alpha1.KubernetesUpgrade {
			t.Helper()
			var got upgradev1alpha1.KubernetesUpgrade
			if err := r.Get(context.Background(), client.ObjectKey{Name: "up"}, &got); err != nil {
				t.Fatal(err)
			}
			if _, err := r.reconcilePostchecks(context.Background(), &got); err != nil {
				t.Fatal(err)
			}
			if err := r.Get(context.Background(), client.ObjectKey{Name: "up"}, &got); err != nil {
				t.Fatal(err)
			}
			return &got
		}
	}
	expect := func(t *testing.T, ku *upgradev1alpha1.KubernetesUpgrade,
		phase upgradev1alpha1.KubernetesUpgradePhase, reason, text string) {
		t.Helper()
		cond := meta.FindStatusCondition(ku.Status.Conditions, postchecksConditionType)
		if ku.Status.Phase != phase || cond == nil || cond.Reason != reason || !strings.Contains(cond.Message, text) {
			t.Fatalf("phase=%s Postchecks=%+v; want %s with reason %s naming %q", ku.Status.Phase, cond, phase, reason, text)
		}
	}

	t.Run("a break in health starts the hold again", func(t *testing.T) {
		adapter := &preflightingAdapter{unhealthy: "API server on node cp-1 serves v1.30.14"}
		r, pass := setup(t, adapter)

		expect(t, pass(), upgradev1alpha1.PhasePostchecks, "Unhealthy", "serves v1.30.14")
		if got := adapter.postchecked[0]; got.Group.Name != "up-control-plane" || got.TargetVersion != "v1.31.14" {
			t.Errorf("checked group %q at %q, want up-control-plane at the hop's target", got.Group.Name, got.TargetVersion)
		}

		adapter.unhealthy = ""
		expect(t, pass(), upgradev1alpha1.PhasePostchecks, "Holding", "1m0s")
		advanceKUClock(r, 50*time.Second)
		expect(t, pass(), upgradev1alpha1.PhasePostchecks, "Holding", "1m0s")

		adapter.unhealthy = "Deployment kube-system/coredns has 1 of 2 replicas available"
		expect(t, pass(), upgradev1alpha1.PhasePostchecks, "Unhealthy", "coredns")
		adapter.unhealthy = ""
		expect(t, pass(), upgradev1alpha1.PhasePostchecks, "Holding", "1m0s")
		advanceKUClock(r, 50*time.Second)
		expect(t, pass(), upgradev1alpha1.PhasePostchecks, "Holding", "1m0s")

		advanceKUClock(r, 20*time.Second)
		expect(t, pass(), upgradev1alpha1.PhaseComplete, "Passed", "v1.31.14")
	})

	t.Run("checks that never pass fail the upgrade", func(t *testing.T) {
		adapter := &preflightingAdapter{unhealthy: "API server on node cp-1 serves v1.30.14"}
		r, pass := setup(t, adapter)
		expect(t, pass(), upgradev1alpha1.PhasePostchecks, "Unhealthy", "serves v1.30.14")
		advanceKUClock(r, postcheckTimeout-time.Minute)
		expect(t, pass(), upgradev1alpha1.PhasePostchecks, "Unhealthy", "serves v1.30.14")
		advanceKUClock(r, 2*time.Minute)
		ku := pass()
		expect(t, ku, upgradev1alpha1.PhaseFailed, "Failed", "serves v1.30.14")
		if !strings.Contains(ku.Status.Message, "serves v1.30.14") {
			t.Errorf("message %q does not say why", ku.Status.Message)
		}
	})
}

// TestPrechecks_PreflightFailureFailsTheUpgradeBeforeAnyNode: the upgrade
// fails with the adapter's reason and its children stay held.
func TestPrechecks_PreflightFailureFailsTheUpgradeBeforeAnyNode(t *testing.T) {
	adapter := &preflightingAdapter{done: true, failure: "node cp-2: [ERROR SystemVerification]: permission denied"}
	r, _ := newPreflightTestReconciler(t, adapter)

	reconcilePrechecksOnce(t, r)
	ku := reconcilePrechecksOnce(t, r)
	if ku.Status.Phase != upgradev1alpha1.PhaseFailed {
		t.Fatalf("expected Failed, got %s", ku.Status.Phase)
	}
	if !strings.Contains(ku.Status.Message, `group "control-plane"`) || !strings.Contains(ku.Status.Message, "cp-2") {
		t.Errorf("message %q does not name the group and the node", ku.Status.Message)
	}
	if cond := meta.FindStatusCondition(ku.Status.Conditions, preflightConditionType); cond == nil ||
		cond.Status != metav1.ConditionFalse {
		t.Errorf("expected the Preflight condition False, got %+v", cond)
	}
	var child upgradev1alpha1.NodeGroupUpgrade
	if err := r.Get(context.Background(), client.ObjectKey{Name: "up-control-plane"}, &child); err != nil {
		t.Fatal(err)
	}
	if !child.Spec.Hold {
		t.Errorf("expected the control-plane group to stay held")
	}
}

// TestWorkers_JoinedNodeIsPreflightedFirst: Prechecks only checked the
// nodes known then, so a worker that joins later is added to its group only
// once it has passed the same preflight, checked on its own. One that would
// refuse the upgrade fails it, as it would have at Prechecks.
func TestWorkers_JoinedNodeIsPreflightedFirst(t *testing.T) {
	setup := func(t *testing.T, adapter *preflightingAdapter) (*KubernetesUpgradeReconciler, func() *upgradev1alpha1.KubernetesUpgrade) {
		t.Helper()
		scheme := runtime.NewScheme()
		_ = corev1.AddToScheme(scheme)
		_ = upgradev1alpha1.AddToScheme(scheme)
		ku := &upgradev1alpha1.KubernetesUpgrade{
			Name: "up",
			Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.31.14"},
			Status: upgradev1alpha1.KubernetesUpgradeStatus{
				Phase:    upgradev1alpha1.PhaseWorkersUpgrade,
				StepPlan: []upgradev1alpha1.UpgradeStep{{FromVersion: "v1.30.14", ToVersion: "v1.31.14"}},
			},
		}
		workers := &upgradev1alpha1.NodeGroupUpgrade{
			Name:   "up-workers",
			Labels: map[string]string{parentLabelKey: "up", groupLabelKey: "workers"},
			Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
				TargetVersion: "v1.31.14", Role: upgradev1alpha1.RoleWorker,
				Provider: upgradev1alpha1.ProviderKubeadm, Nodes: []string{"w-1"},
			},
		}
		c := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(ku, workers, readyNode("w-1", "v1.30.14"), readyNode("w-2", "v1.30.14")).
			WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{}).
			Build()
		adapter.providerType = upgradev1alpha1.ProviderKubeadm
		adapters := provider.NewRegistry()
		adapters.Register(adapter)
		r := &KubernetesUpgradeReconciler{Client: c, Adapters: adapters}
		return r, func() *upgradev1alpha1.KubernetesUpgrade {
			t.Helper()
			var got upgradev1alpha1.KubernetesUpgrade
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(ku), &got); err != nil {
				t.Fatal(err)
			}
			if _, err := r.reconcileWorkersUpgrade(context.Background(), &got); err != nil {
				t.Fatalf("reconcileWorkersUpgrade: %v", err)
			}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(ku), &got); err != nil {
				t.Fatal(err)
			}
			return &got
		}
	}
	members := func(t *testing.T, r *KubernetesUpgradeReconciler) []string {
		t.Helper()
		var ng upgradev1alpha1.NodeGroupUpgrade
		if err := r.Get(context.Background(), client.ObjectKey{Name: "up-workers"}, &ng); err != nil {
			t.Fatal(err)
		}
		return ng.Spec.Nodes
	}

	t.Run("added once it passes", func(t *testing.T) {
		adapter := &preflightingAdapter{}
		r, reconcile := setup(t, adapter)
		reconcile()
		if got := members(t, r); !slices.Equal(got, []string{"w-1"}) {
			t.Fatalf("members while w-2's preflight runs = %v, want only w-1", got)
		}
		if n := len(adapter.asked); n == 0 || !slices.Equal(adapter.asked[n-1].PreflightNodes, []string{"w-2"}) {
			t.Fatalf("preflight calls %+v, want one limited to w-2", adapter.asked)
		}
		adapter.done = true
		reconcile()
		if got := members(t, r); !slices.Equal(got, []string{"w-1", "w-2"}) {
			t.Fatalf("members after w-2 passed = %v, want w-1 and w-2", got)
		}
	})

	t.Run("one that would refuse fails the upgrade", func(t *testing.T) {
		adapter := &preflightingAdapter{done: true, failure: "node w-2: [ERROR SystemVerification]: permission denied"}
		r, reconcile := setup(t, adapter)
		ku := reconcile()
		if ku.Status.Phase != upgradev1alpha1.PhaseFailed || !strings.Contains(ku.Status.Message, "joined") ||
			!strings.Contains(ku.Status.Message, "w-2") {
			t.Fatalf("phase %q message %q, want Failed naming the joined node", ku.Status.Phase, ku.Status.Message)
		}
		if got := members(t, r); slices.Contains(got, "w-2") {
			t.Errorf("w-2 was added to the group despite failing preflight: %v", got)
		}
	})
}

func TestPrechecks_PreflightTimesOut(t *testing.T) {
	adapter := &preflightingAdapter{}
	r, ku := newPreflightTestReconciler(t, adapter)
	ku.Status.Conditions = []metav1.Condition{{
		Type: preflightConditionType, Status: metav1.ConditionUnknown, Reason: "Running",
		LastTransitionTime: metav1.NewTime(time.Now().Add(-preflightTimeout - time.Minute)),
	}}
	if err := r.Status().Update(context.Background(), ku); err != nil {
		t.Fatal(err)
	}

	// The condition reads old, but this process has only just seen it:
	// as with a clock step, it must not fail before the timeout passes as
	// this process measures it.
	ku = reconcilePrechecksOnce(t, r)
	if ku.Status.Phase == upgradev1alpha1.PhaseFailed {
		t.Fatalf("preflight failed the moment it was seen: %q", ku.Status.Message)
	}
	advanceKUClock(r, preflightTimeout+time.Minute)
	ku = reconcilePrechecksOnce(t, r)
	if ku.Status.Phase != upgradev1alpha1.PhaseFailed || !strings.Contains(ku.Status.Message, "did not finish") {
		t.Errorf("expected Failed for a preflight that never finished, got %s: %q", ku.Status.Phase, ku.Status.Message)
	}
}

// upgradeKubelet moves node name to v1.31.14, the target of these
// tests, in the test client.
func upgradeKubelet(t *testing.T, c client.Client, name string) {
	t.Helper()
	var node corev1.Node
	if err := c.Get(context.Background(), client.ObjectKey{Name: name}, &node); err != nil {
		t.Fatal(err)
	}
	node.Status.NodeInfo.KubeletVersion = "v1.31.14"
	if err := c.Status().Update(context.Background(), &node); err != nil {
		t.Fatal(err)
	}
}

// TestPrechecks_SkipsGroupsWithNothingToUpgrade: a group whose nodes are
// all at its target is not preflighted, and a pass that checked no node at
// all says so rather than claiming every node passed.
func TestPrechecks_SkipsGroupsWithNothingToUpgrade(t *testing.T) {
	adapter := &preflightingAdapter{done: true}
	r, _ := newPreflightTestReconciler(t, adapter)
	upgradeKubelet(t, r.Client, "cp-1")

	reconcilePrechecksOnce(t, r)
	ku := reconcilePrechecksOnce(t, r)
	if len(adapter.asked) != 1 || adapter.asked[0].Group.Name != "up-workers" {
		t.Fatalf("expected only the worker group preflighted, got %d calls", len(adapter.asked))
	}
	if cond := meta.FindStatusCondition(ku.Status.Conditions, preflightConditionType); cond == nil || cond.Reason != "Passed" {
		t.Errorf("expected Passed while one group was checked, got %+v", cond)
	}

	adapter.asked = nil
	upgradeKubelet(t, r.Client, "w-1")
	ku.Status.Phase = upgradev1alpha1.PhasePrechecks
	ku.Status.Conditions = nil
	if err := r.Status().Update(context.Background(), ku); err != nil {
		t.Fatal(err)
	}
	reconcilePrechecksOnce(t, r)
	ku = reconcilePrechecksOnce(t, r)
	if len(adapter.asked) != 0 {
		t.Errorf("expected no group preflighted, got %d calls", len(adapter.asked))
	}
	cond := meta.FindStatusCondition(ku.Status.Conditions, preflightConditionType)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "NothingToCheck" {
		t.Errorf("expected True with reason NothingToCheck, got %+v", cond)
	}
}

// TestPrechecks_RecordsPreflightAndPhaseEvents: passing preflight and
// moving on each leave an event, recorded once, through the same pass
// tracking Reconcile sets up.
func TestPrechecks_RecordsPreflightAndPhaseEvents(t *testing.T) {
	r, ku := newPreflightTestReconciler(t, &preflightingAdapter{done: true})
	recorder := events.NewFakeRecorder(10)
	r.Recorder = recorder
	ctx := withPassStatus(context.Background(), *ku.Status.DeepCopy())

	for range 3 {
		if _, err := r.reconcilePrechecks(ctx, ku); err != nil {
			t.Fatal(err)
		}
	}

	got := drainEvents(recorder)
	want := []string{
		"Normal PreflightPassed Every node passed its preflight checks, for v1.31.14",
		"Normal ControlPlaneUpgrade Upgrading the control plane to v1.31.14",
	}
	if !slices.Equal(got, want) {
		t.Errorf("events =\n  %q\nwant\n  %q", got, want)
	}
}

// snapshottingAdapter is a preflightingAdapter, passing preflight, whose
// etcd snapshot answers are set by the test.
type snapshottingAdapter struct {
	preflightingAdapter
	snapDone  bool
	snapshots []upgradev1alpha1.EtcdSnapshot
	failure   string
	names     []string
	asked     []provider.UpgradeContext
}

func (s *snapshottingAdapter) SnapshotEtcd(_ context.Context, uc provider.UpgradeContext, name string) (
	bool, []upgradev1alpha1.EtcdSnapshot, string, error) {
	s.asked = append(s.asked, uc)
	s.names = append(s.names, name)
	return s.snapDone, s.snapshots, s.failure, nil
}

func newSnapshotTestReconciler(t *testing.T, adapter *snapshottingAdapter) *KubernetesUpgradeReconciler {
	t.Helper()
	adapter.done = true
	r, _ := newPreflightTestReconciler(t, &adapter.preflightingAdapter)
	adapters := provider.NewRegistry()
	adapters.Register(adapter)
	r.Adapters = adapters
	r.RestConfig = &rest.Config{Host: "https://control-plane.example:6443"}
	return r
}

// TestPrechecks_SavesEtcdBeforeTheControlPlane: once preflight has passed,
// the hop waits for etcd to be saved from the control-plane group, then
// records where each snapshot is and says so in an event.
func TestPrechecks_SavesEtcdBeforeTheControlPlane(t *testing.T) {
	adapter := &snapshottingAdapter{}
	r := newSnapshotTestReconciler(t, adapter)
	recorder := events.NewFakeRecorder(10)
	r.Recorder = recorder

	var ku *upgradev1alpha1.KubernetesUpgrade
	for range 3 {
		ku = reconcilePrechecksOnce(t, r)
	}
	cond := meta.FindStatusCondition(ku.Status.Conditions, etcdSnapshotConditionType)
	if ku.Status.Phase != upgradev1alpha1.PhasePrechecks || cond == nil || cond.Status != metav1.ConditionUnknown {
		t.Fatalf("phase %s condition %+v, want Prechecks while the snapshot runs", ku.Status.Phase, cond)
	}
	for i, uc := range adapter.asked {
		if uc.Group == nil || uc.Group.Name != "up-control-plane" || uc.TargetVersion != "v1.31.14" ||
			uc.RestConfig != r.RestConfig || adapter.names[i] != etcdSnapshotName(ku) {
			t.Fatalf("asked %+v with name %q, want the control-plane group, its target, the REST config and %q",
				uc, adapter.names[i], etcdSnapshotName(ku))
		}
	}

	taken := metav1.NewTime(time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC))
	adapter.snapDone = true
	adapter.snapshots = []upgradev1alpha1.EtcdSnapshot{{
		Node: "cp-1", Path: "/var/lib/kubernetes-upgrade-operator/etcd-snapshots/up-v1.31.14.db",
		ToVersion: "v1.31.14", Revision: 42, SizeBytes: 1 << 20, TakenAt: &taken,
	}}
	// Through the pass tracking Reconcile sets up, which records events.
	if _, err := r.reconcilePrechecks(withPassStatus(context.Background(), *ku.Status.DeepCopy()), ku); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(context.Background(), client.ObjectKey{Name: "up"}, ku); err != nil {
		t.Fatal(err)
	}
	if ku.Status.Phase != upgradev1alpha1.PhaseControlPlaneUpgrade {
		t.Fatalf("phase %s, want ControlPlaneUpgrade once etcd is saved", ku.Status.Phase)
	}
	if len(ku.Status.EtcdSnapshots) != 1 || ku.Status.EtcdSnapshots[0].Node != "cp-1" ||
		!ku.Status.EtcdSnapshots[0].TakenAt.Equal(&taken) {
		t.Errorf("status.etcdSnapshots = %+v", ku.Status.EtcdSnapshots)
	}
	cond = meta.FindStatusCondition(ku.Status.Conditions, etcdSnapshotConditionType)
	want := "Saved etcd to cp-1:/var/lib/kubernetes-upgrade-operator/etcd-snapshots/up-v1.31.14.db"
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Message != want {
		t.Errorf("condition %+v, want True saying %q", cond, want)
	}
	if got := drainEvents(recorder); !slices.Contains(got, "Normal EtcdSnapshotTaken "+want+", before v1.31.14") {
		t.Errorf("events %q do not say where etcd was saved", got)
	}
}

// TestPrechecks_EtcdSnapshotFailureFailsTheUpgradeBeforeAnyNode: a node
// that cannot save etcd stops the upgrade with its reason and how to go
// on, and the control-plane group stays held.
func TestPrechecks_EtcdSnapshotFailureFailsTheUpgradeBeforeAnyNode(t *testing.T) {
	adapter := &snapshottingAdapter{snapDone: true, failure: "node cp-1: Not enough disk space for an etcd snapshot"}
	r := newSnapshotTestReconciler(t, adapter)

	var ku *upgradev1alpha1.KubernetesUpgrade
	for range 2 {
		ku = reconcilePrechecksOnce(t, r)
	}
	if ku.Status.Phase != upgradev1alpha1.PhaseFailed || !strings.Contains(ku.Status.Message, adapter.failure) ||
		!strings.Contains(ku.Status.Message, "skipEtcdSnapshot") {
		t.Fatalf("phase %s message %q, want Failed with the reason and the way past it", ku.Status.Phase, ku.Status.Message)
	}
	if len(ku.Status.EtcdSnapshots) != 0 {
		t.Errorf("recorded snapshots that failed: %+v", ku.Status.EtcdSnapshots)
	}
	var child upgradev1alpha1.NodeGroupUpgrade
	if err := r.Get(context.Background(), client.ObjectKey{Name: "up-control-plane"}, &child); err != nil {
		t.Fatal(err)
	}
	if !child.Spec.Hold {
		t.Error("expected the control-plane group to stay held")
	}
}

// TestPrechecks_EtcdSnapshotTimesOut: snapshots that never finish fail the
// upgrade, measured by this process's own clock.
func TestPrechecks_EtcdSnapshotTimesOut(t *testing.T) {
	adapter := &snapshottingAdapter{}
	r := newSnapshotTestReconciler(t, adapter)
	for range 3 {
		reconcilePrechecksOnce(t, r)
	}
	advanceKUClock(r, etcdSnapshotTimeout+time.Minute)
	ku := reconcilePrechecksOnce(t, r)
	if ku.Status.Phase != upgradev1alpha1.PhaseFailed || !strings.Contains(ku.Status.Message, "did not finish") {
		t.Errorf("phase %s message %q, want Failed for snapshots that never finished", ku.Status.Phase, ku.Status.Message)
	}
}

// TestPrechecks_EtcdSnapshotNotTaken: no snapshot is taken when the spec
// turns it off, when the hop has no control-plane node left to upgrade, or
// when the control plane runs no etcd of its own; the condition says which,
// and the upgrade goes on.
func TestPrechecks_EtcdSnapshotNotTaken(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		setup        func(t *testing.T, r *KubernetesUpgradeReconciler, a *snapshottingAdapter)
		asked        bool
	}{
		{name: "turned off", reason: "Skipped", setup: func(t *testing.T, r *KubernetesUpgradeReconciler, _ *snapshottingAdapter) {
			var ku upgradev1alpha1.KubernetesUpgrade
			if err := r.Get(context.Background(), client.ObjectKey{Name: "up"}, &ku); err != nil {
				t.Fatal(err)
			}
			ku.Spec.Safety = &upgradev1alpha1.SafetyPolicy{SkipEtcdSnapshot: true}
			if err := r.Update(context.Background(), &ku); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "control plane already upgraded", reason: "NothingToUpgrade",
			setup: func(t *testing.T, r *KubernetesUpgradeReconciler, _ *snapshottingAdapter) {
				upgradeKubelet(t, r.Client, "cp-1")
			}},
		{name: "external etcd", reason: "NothingToSave", asked: true,
			setup: func(_ *testing.T, _ *KubernetesUpgradeReconciler, a *snapshottingAdapter) { a.snapDone = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			adapter := &snapshottingAdapter{}
			r := newSnapshotTestReconciler(t, adapter)
			tc.setup(t, r, adapter)
			var ku *upgradev1alpha1.KubernetesUpgrade
			for range 2 {
				ku = reconcilePrechecksOnce(t, r)
			}
			cond := meta.FindStatusCondition(ku.Status.Conditions, etcdSnapshotConditionType)
			if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != tc.reason {
				t.Errorf("condition %+v, want False with reason %s", cond, tc.reason)
			}
			if (len(adapter.asked) > 0) != tc.asked {
				t.Errorf("adapter asked %d times", len(adapter.asked))
			}
			if ku.Status.Phase != upgradev1alpha1.PhaseControlPlaneUpgrade {
				t.Errorf("phase %s, want the upgrade to go on", ku.Status.Phase)
			}
		})
	}
}

// TestEtcdSnapshotName: one upgrade's snapshots share a name on every hop,
// which differs from that of an upgrade of the same name created again,
// and fits in a file name.
func TestEtcdSnapshotName(t *testing.T) {
	ku := &upgradev1alpha1.KubernetesUpgrade{Name: "nightly", UID: "0f3a9c12-5b7e-4d21-9e4f-a1b2c3d4e5f6"}
	if got := etcdSnapshotName(ku); got != "nightly-0f3a9c12" {
		t.Errorf("name %q", got)
	}
	ku.Name = strings.Repeat("a", 253)
	if got := etcdSnapshotName(ku); len(got) > 120 {
		t.Errorf("name of %d characters is too long for a file name with a version after it", len(got))
	}
}

// TestReconcile_QueuedUpgradeShowsWhatItWaitsFor: an upgrade blocked by
// another one holding the lease shows as Pending with a Waiting condition
// and message naming the active upgrade, and records one event. Once the
// lease is free the marker and its message go away.
func TestReconcile_QueuedUpgradeShowsWhatItWaitsFor(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = coordinationv1.AddToScheme(scheme)
	_ = upgradev1alpha1.AddToScheme(scheme)
	holder := "active"
	holderID := holder + "/uid-active"
	now := metav1.NowMicro()
	lease := &coordinationv1.Lease{
		Name: UpgradeLeaseName, Namespace: "operator-ns",
		Spec: coordinationv1.LeaseSpec{HolderIdentity: &holderID, RenewTime: &now},
	}
	queued := &upgradev1alpha1.KubernetesUpgrade{
		Name:       "queued",
		Finalizers: []string{kubernetesUpgradeFinalizer},
		Spec:       upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.31.14"},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(lease, queued).
		WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{}).
		Build()
	recorder := events.NewFakeRecorder(10)
	r := &KubernetesUpgradeReconciler{Client: c, LeaseNamespace: "operator-ns", Recorder: recorder}
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(queued)}
	get := func() upgradev1alpha1.KubernetesUpgrade {
		t.Helper()
		var ku upgradev1alpha1.KubernetesUpgrade
		if err := c.Get(ctx, req.NamespacedName, &ku); err != nil {
			t.Fatal(err)
		}
		return ku
	}

	for range 2 {
		if _, err := r.reconcile(ctx, req); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
	}
	ku := get()
	cond := meta.FindStatusCondition(ku.Status.Conditions, waitingConditionType)
	if ku.Status.Phase != upgradev1alpha1.PhasePending || cond == nil || cond.Status != metav1.ConditionTrue ||
		!strings.Contains(ku.Status.Message, holder) {
		t.Fatalf("queued upgrade: phase=%q waiting=%+v message=%q; want Pending, Waiting=True and a message naming %s",
			ku.Status.Phase, cond, ku.Status.Message, holder)
	}
	if got := drainEvents(recorder); len(got) != 1 || !strings.HasPrefix(got[0], "Normal Waiting Waiting for active to finish") {
		t.Errorf("events = %q, want one Waiting event naming the active upgrade", got)
	}

	if err := r.releaseLease(ctx, holderID); err != nil {
		t.Fatal(err)
	}
	// What the pass does after taking the lease is not under test here;
	// the marker is cleared before it starts.
	_, _ = r.reconcile(ctx, req)
	ku = get()
	if meta.FindStatusCondition(ku.Status.Conditions, waitingConditionType) != nil || strings.Contains(ku.Status.Message, holder) {
		t.Errorf("after the lease was freed: conditions=%+v message=%q; want the Waiting marker and its message gone",
			ku.Status.Conditions, ku.Status.Message)
	}
}

// TestReconcile_UpgradeCreatedAgainUnderAnOldNameWaitsForItsLease: an
// upgrade deleted while it held the lease, without its finalizer releasing
// it, may have work under way. One created again under the same name is a
// different upgrade: it waits for that lease to go unrenewed like any
// other, its message says the holder is an earlier upgrade of that name,
// and its deletion does not release the lease it never held.
func TestReconcile_UpgradeCreatedAgainUnderAnOldNameWaitsForItsLease(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = coordinationv1.AddToScheme(scheme)
	_ = upgradev1alpha1.AddToScheme(scheme)
	earlier := "up/uid-earlier"
	renewed := metav1.NowMicro()
	lease := &coordinationv1.Lease{
		Name: UpgradeLeaseName, Namespace: "operator-ns",
		Spec: coordinationv1.LeaseSpec{HolderIdentity: &earlier, AcquireTime: &renewed, RenewTime: &renewed},
	}
	again := &upgradev1alpha1.KubernetesUpgrade{
		Name: "up", UID: "uid-again", Finalizers: []string{kubernetesUpgradeFinalizer},
		Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.31.14"},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(lease, again).
		WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{}).
		Build()
	r := &KubernetesUpgradeReconciler{Client: c, LeaseNamespace: "operator-ns", Recorder: events.NewFakeRecorder(10)}
	r.clock = func() time.Time { return renewed.Time }
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(again)}
	get := func() *upgradev1alpha1.KubernetesUpgrade {
		t.Helper()
		var ku upgradev1alpha1.KubernetesUpgrade
		if err := c.Get(ctx, req.NamespacedName, &ku); err != nil {
			t.Fatal(err)
		}
		return &ku
	}
	holder := func() string { return ptr.Deref(getLease(t, r).Spec.HolderIdentity, "") }

	for range 2 {
		if _, err := r.reconcile(ctx, req); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
	}
	ku := get()
	if got := holder(); got != earlier || ku.Status.Phase != upgradev1alpha1.PhasePending ||
		!strings.Contains(ku.Status.Message, "an earlier KubernetesUpgrade named up") {
		t.Fatalf("lease held by %q, phase %q, message %q; want the earlier upgrade's lease left alone and a "+
			"Pending upgrade saying an earlier one of its name holds it", got, ku.Status.Phase, ku.Status.Message)
	}

	if err := r.reconcileDelete(ctx, get()); err != nil {
		t.Fatal(err)
	}
	if got := holder(); got != earlier {
		t.Fatalf("deleting the upgrade created again left the lease held by %q, want %q", got, earlier)
	}
	// The finalizer goes back on so the upgrade can be reconciled again.
	ku = get()
	controllerutil.AddFinalizer(ku, kubernetesUpgradeFinalizer)
	if err := c.Update(ctx, ku); err != nil {
		t.Fatal(err)
	}

	advanceKUClock(r, leaseDuration+time.Minute)
	// What the pass does after taking the lease is not under test here.
	_, _ = r.reconcile(ctx, req)
	if got := holder(); got != "up/uid-again" {
		t.Fatalf("lease held by %q once the earlier upgrade's went unrenewed, want up/uid-again", got)
	}
	if err := r.reconcileDelete(ctx, get()); err != nil {
		t.Fatal(err)
	}
	var left coordinationv1.Lease
	if err := c.Get(ctx, client.ObjectKeyFromObject(lease), &left); !apierrors.IsNotFound(err) {
		t.Errorf("lease left held by %q after the upgrade holding it was deleted (err %v)",
			ptr.Deref(left.Spec.HolderIdentity, ""), err)
	}
}

// TestReconcile_QueuedUpgradeWaitsForAStoppedOne: with the lease free, an
// upgrade still does not start while another one has stopped partway
// (failed, or paused by a user mid-upgrade), since whatever stopped that
// one may stop this one too. Its status names the stopped upgrade and how
// to proceed, and deleting the stopped upgrade lets it start.
func TestReconcile_QueuedUpgradeWaitsForAStoppedOne(t *testing.T) {
	cases := []struct {
		name    string
		stopped *upgradev1alpha1.KubernetesUpgrade
		want    string
	}{
		{"failed", &upgradev1alpha1.KubernetesUpgrade{
			Name:   "earlier",
			Spec:   upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.31.14"},
			Status: upgradev1alpha1.KubernetesUpgradeStatus{Phase: upgradev1alpha1.PhaseFailed},
		}, "earlier failed"},
		{"paused mid-upgrade", &upgradev1alpha1.KubernetesUpgrade{
			Name:   "earlier",
			Spec:   upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.31.14", Paused: true},
			Status: upgradev1alpha1.KubernetesUpgradeStatus{Phase: upgradev1alpha1.PhaseWorkersUpgrade},
		}, "earlier was paused mid-upgrade"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			_ = corev1.AddToScheme(scheme)
			_ = coordinationv1.AddToScheme(scheme)
			_ = upgradev1alpha1.AddToScheme(scheme)
			queued := &upgradev1alpha1.KubernetesUpgrade{
				Name:       "queued",
				Finalizers: []string{kubernetesUpgradeFinalizer},
				Spec:       upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.31.14"},
			}
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithObjects(tc.stopped, queued).
				WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{}).
				Build()
			recorder := events.NewFakeRecorder(10)
			r := &KubernetesUpgradeReconciler{Client: c, LeaseNamespace: "operator-ns", Recorder: recorder}
			ctx := context.Background()
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(queued)}
			get := func() upgradev1alpha1.KubernetesUpgrade {
				t.Helper()
				var ku upgradev1alpha1.KubernetesUpgrade
				if err := c.Get(ctx, req.NamespacedName, &ku); err != nil {
					t.Fatal(err)
				}
				return ku
			}

			for range 2 {
				if _, err := r.reconcile(ctx, req); err != nil {
					t.Fatalf("reconcile: %v", err)
				}
			}
			ku := get()
			if ku.Status.Phase != upgradev1alpha1.PhasePending ||
				!meta.IsStatusConditionTrue(ku.Status.Conditions, waitingConditionType) ||
				!strings.Contains(ku.Status.Message, tc.want) || !strings.Contains(ku.Status.Message, "delete it") {
				t.Fatalf("queued upgrade: phase=%q conditions=%+v message=%q; want Pending and Waiting naming %q",
					ku.Status.Phase, ku.Status.Conditions, ku.Status.Message, tc.want)
			}
			var lease coordinationv1.Lease
			if err := c.Get(ctx, client.ObjectKey{Namespace: "operator-ns", Name: UpgradeLeaseName}, &lease); err == nil {
				t.Errorf("queued upgrade took the lease (holder %v) while %s", lease.Spec.HolderIdentity, tc.want)
			}
			if got := drainEvents(recorder); len(got) != 1 || !strings.Contains(got[0], tc.want) {
				t.Errorf("events = %q, want one Waiting event naming %q", got, tc.want)
			}

			if err := c.Delete(ctx, tc.stopped); err != nil {
				t.Fatal(err)
			}
			_, _ = r.reconcile(ctx, req)
			if ku := get(); meta.FindStatusCondition(ku.Status.Conditions, waitingConditionType) != nil {
				t.Errorf("after the stopped upgrade was deleted: conditions=%+v; want the queued one started", ku.Status.Conditions)
			}
		})
	}
}

// TestGroupPaused_ShownOnTheUpgradeAndClearedOnResume: a paused group stops
// the upgrade, which waits in its phase. The upgrade must say which group
// and why, whatever paused it, in either phase that waits for groups, and
// stop saying so once the group runs again.
func TestGroupPaused_ShownOnTheUpgradeAndClearedOnResume(t *testing.T) {
	type cause struct {
		name       string
		pause      func(*upgradev1alpha1.NodeGroupUpgrade)
		wantReason string
		wantWhy    string
	}
	causes := []cause{
		{
			name:       "override",
			pause:      func(ng *upgradev1alpha1.NodeGroupUpgrade) { ng.Spec.Paused = true },
			wantReason: "UserRequested",
			wantWhy:    "spec.groupOverrides[].pause",
		},
		{
			name: "provider guessed",
			pause: func(ng *upgradev1alpha1.NodeGroupUpgrade) {
				ng.Spec.Paused = true
				ng.Annotations = map[string]string{pausedReasonAnnotation: "heuristic classification: confirm it"}
			},
			wantReason: "HeuristicClassification",
			wantWhy:    "heuristic classification: confirm it",
		},
		{
			name: "adapter cannot run it",
			pause: func(ng *upgradev1alpha1.NodeGroupUpgrade) {
				ng.Status.Phase = upgradev1alpha1.NGPaused
				ng.Status.Message = `Precheck: provider "LinodeLKE" is not yet implemented`
			},
			wantReason: "ProviderNotImplemented",
			wantWhy:    "is not yet implemented",
		},
	}
	phases := []struct {
		phase upgradev1alpha1.KubernetesUpgradePhase
		role  upgradev1alpha1.NodeGroupRole
		group string
	}{
		{upgradev1alpha1.PhaseControlPlaneUpgrade, upgradev1alpha1.RoleControlPlane, upgrade.ControlPlaneGroupName},
		{upgradev1alpha1.PhaseWorkersUpgrade, upgradev1alpha1.RoleWorker, "workers"},
	}
	for _, p := range phases {
		for _, tc := range causes {
			t.Run(string(p.phase)+"/"+tc.name, func(t *testing.T) {
				scheme := runtime.NewScheme()
				_ = upgradev1alpha1.AddToScheme(scheme)
				_ = corev1.AddToScheme(scheme)
				ku := &upgradev1alpha1.KubernetesUpgrade{
					Name: "up",
					Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.31.0"},
					Status: upgradev1alpha1.KubernetesUpgradeStatus{
						Phase:    p.phase,
						StepPlan: []upgradev1alpha1.UpgradeStep{{FromVersion: "v1.30.0", ToVersion: "v1.31.0"}},
					},
				}
				child := &upgradev1alpha1.NodeGroupUpgrade{
					Name:   childName("up", p.group),
					Labels: map[string]string{parentLabelKey: "up", groupLabelKey: p.group},
					Spec:   upgradev1alpha1.NodeGroupUpgradeSpec{Role: p.role},
					Status: upgradev1alpha1.NodeGroupUpgradeStatus{Phase: upgradev1alpha1.NGDraining},
				}
				tc.pause(child)
				c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ku, child).
					WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{}, &upgradev1alpha1.NodeGroupUpgrade{}).Build()
				r := &KubernetesUpgradeReconciler{Client: c, Recorder: events.NewFakeRecorder(10)}
				ctx := context.Background()
				reconcileOnce := func() *upgradev1alpha1.KubernetesUpgrade {
					t.Helper()
					var got upgradev1alpha1.KubernetesUpgrade
					if err := c.Get(ctx, client.ObjectKeyFromObject(ku), &got); err != nil {
						t.Fatal(err)
					}
					handler := r.reconcileWorkersUpgrade
					if p.phase == upgradev1alpha1.PhaseControlPlaneUpgrade {
						handler = r.reconcileControlPlaneUpgrade
					}
					if _, err := handler(withPassStatus(ctx, *got.Status.DeepCopy()), &got); err != nil {
						t.Fatal(err)
					}
					if err := c.Get(ctx, client.ObjectKeyFromObject(ku), &got); err != nil {
						t.Fatal(err)
					}
					return &got
				}

				got := reconcileOnce()
				cond := meta.FindStatusCondition(got.Status.Conditions, groupPausedConditionType)
				if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != tc.wantReason ||
					!strings.Contains(cond.Message, child.Name) || !strings.Contains(cond.Message, tc.wantWhy) ||
					got.Status.Message != cond.Message {
					t.Fatalf("GroupPaused = %+v, message %q; want reason %s naming %s and %q",
						cond, got.Status.Message, tc.wantReason, child.Name, tc.wantWhy)
				}
				if got.Status.Phase != p.phase {
					t.Errorf("phase %s, want it to stay %s", got.Status.Phase, p.phase)
				}

				if err := c.Get(ctx, client.ObjectKeyFromObject(child), child); err != nil {
					t.Fatal(err)
				}
				child.Spec.Paused = false
				child.Annotations = nil
				if err := c.Update(ctx, child); err != nil {
					t.Fatal(err)
				}
				child.Status.Phase = upgradev1alpha1.NGDraining
				child.Status.Message = ""
				if err := c.Status().Update(ctx, child); err != nil {
					t.Fatal(err)
				}
				got = reconcileOnce()
				if cond := meta.FindStatusCondition(got.Status.Conditions, groupPausedConditionType); cond != nil || got.Status.Message != "" {
					t.Errorf("after resuming: GroupPaused = %+v, message %q; want neither", cond, got.Status.Message)
				}
			})
		}
	}
}

// TestGroupPaused_NotShownForTheUpgradesOwnPause: a group held only
// because its upgrade is paused is not paused on its own account. The
// upgrade's Paused condition already says so.
func TestGroupPaused_NotShownForTheUpgradesOwnPause(t *testing.T) {
	child := &upgradev1alpha1.NodeGroupUpgrade{
		Name: "up-workers",
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{
			Phase: upgradev1alpha1.NGDraining,
			Conditions: []metav1.Condition{{
				Type: pausedConditionType, Status: metav1.ConditionTrue, Reason: "UpgradePaused",
				Message: "KubernetesUpgrade up is paused", LastTransitionTime: metav1.Now(),
			}},
		},
	}
	ku := &upgradev1alpha1.KubernetesUpgrade{Name: "up"}
	if mirrorGroupPaused(ku, child) || meta.FindStatusCondition(ku.Status.Conditions, groupPausedConditionType) != nil {
		t.Errorf("GroupPaused set for a group held by its upgrade's pause: %+v", ku.Status.Conditions)
	}
}

// TestMarkBatchHold: while its nodes are upgraded, the upgrade says itself
// why no further batch starts, with an event when that begins or its
// reason changes, and leaves the status message to another marker that
// took it, rather than write the status on every pass; outside the node
// phases, and once nothing holds, the condition is gone.
func TestMarkBatchHold(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := upgradev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	// 2026-12-14 is a Monday.
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	ku := &upgradev1alpha1.KubernetesUpgrade{
		Name: "up",
		Spec: upgradev1alpha1.KubernetesUpgradeSpec{
			TargetVersion: "v1.31.0",
			Deadline:      &metav1.Time{Time: now.Add(-time.Hour)},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ku).
		WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{}).Build()
	recorder := events.NewFakeRecorder(10)
	r := &KubernetesUpgradeReconciler{Client: c, Recorder: recorder, clock: func() time.Time { return now }}
	ctx := context.Background()
	ku.Status.Phase = upgradev1alpha1.PhaseWorkersUpgrade
	if err := c.Status().Update(ctx, ku); err != nil {
		t.Fatal(err)
	}
	mark := func() (*upgradev1alpha1.KubernetesUpgrade, bool) {
		t.Helper()
		before := ku.ResourceVersion
		if err := r.markBatchHold(withPassStatus(ctx, *ku.Status.DeepCopy()), ku); err != nil {
			t.Fatal(err)
		}
		var got upgradev1alpha1.KubernetesUpgrade
		if err := c.Get(ctx, client.ObjectKeyFromObject(ku), &got); err != nil {
			t.Fatal(err)
		}
		return &got, got.ResourceVersion != before
	}
	halted := func(got *upgradev1alpha1.KubernetesUpgrade, reason string) {
		t.Helper()
		cond := meta.FindStatusCondition(got.Status.Conditions, haltedConditionType)
		if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != reason ||
			!strings.HasPrefix(cond.Message, "No new batch of nodes starts, since ") {
			t.Fatalf("Halted = %+v, want reason %s", cond, reason)
		}
	}

	got, _ := mark()
	halted(got, upgrade.DeadlinePassedReason)
	if cond := meta.FindStatusCondition(got.Status.Conditions, haltedConditionType); got.Status.Message != cond.Message {
		t.Errorf("message %q, want the Halted message", got.Status.Message)
	}
	if ev := drainEvents(recorder); len(ev) != 1 || !strings.HasPrefix(ev[0], "Normal Halted No new batch of nodes starts") {
		t.Errorf("events = %q, want one Halted event", ev)
	}
	if _, wrote := mark(); wrote || len(drainEvents(recorder)) != 0 {
		t.Errorf("a pass that changed nothing wrote the status (%v) or recorded an event", wrote)
	}

	ku.Spec.Deadline = &metav1.Time{Time: now.Add(-2 * time.Hour)}
	if err := c.Update(ctx, ku); err != nil {
		t.Fatal(err)
	}
	if got, _ := mark(); !strings.Contains(got.Status.Message, "2026-12-14T10:00:00Z") {
		t.Errorf("message %q, want it to name the deadline as it is now", got.Status.Message)
	}

	ku.Status.Message = "Group \"workers\": a drain is stuck"
	if err := c.Status().Update(ctx, ku); err != nil {
		t.Fatal(err)
	}
	if got, wrote := mark(); wrote || got.Status.Message != ku.Status.Message {
		t.Errorf("wrote %v, message %q; want the other marker's message kept, unwritten", wrote, got.Status.Message)
	}

	ku.Spec.Deadline = nil
	ku.Spec.MaintenanceWindow = &upgradev1alpha1.MaintenanceWindow{Windows: []upgradev1alpha1.TimeWindow{{
		Days: []upgradev1alpha1.Weekday{"Mon"}, Start: "22:00", DurationMinutes: 60,
	}}}
	if err := c.Update(ctx, ku); err != nil {
		t.Fatal(err)
	}
	got, _ = mark()
	halted(got, upgrade.OutsideMaintenanceWindowReason)
	if !strings.Contains(got.Status.Message, "2026-12-14T22:00:00Z") {
		t.Errorf("message %q, want it to say when the window opens", got.Status.Message)
	}
	if ev := drainEvents(recorder); len(ev) != 1 || !strings.Contains(ev[0], "2026-12-14T22:00:00Z") {
		t.Errorf("events = %q, want one Halted event for the new reason", ev)
	}

	now = time.Date(2026, 12, 14, 22, 30, 0, 0, time.UTC)
	got, _ = mark()
	if cond := meta.FindStatusCondition(got.Status.Conditions, haltedConditionType); cond != nil || got.Status.Message != "" {
		t.Errorf("inside the window: Halted = %+v, message %q; want neither", cond, got.Status.Message)
	}

	now = time.Date(2026, 12, 14, 23, 30, 0, 0, time.UTC)
	got, _ = mark()
	halted(got, upgrade.OutsideMaintenanceWindowReason)
	ku.Status.Phase = upgradev1alpha1.PhaseComplete
	if err := c.Status().Update(ctx, ku); err != nil {
		t.Fatal(err)
	}
	if got, _ = mark(); meta.FindStatusCondition(got.Status.Conditions, haltedConditionType) != nil {
		t.Errorf("Halted left on a Complete upgrade: %+v", got.Status.Conditions)
	}
}

// TestPrechecks_WaitForTheWindow: held by its deadline or window, an
// upgrade runs no check, and looks again when the window opens, or within
// 30 seconds, so it keeps renewing the upgrade lease it holds.
func TestPrechecks_WaitForTheWindow(t *testing.T) {
	// 2026-12-14 is a Monday.
	monday := func(h, m, s int) time.Time { return time.Date(2026, 12, 14, h, m, s, 0, time.UTC) }
	window := &upgradev1alpha1.MaintenanceWindow{Windows: []upgradev1alpha1.TimeWindow{{
		Days: []upgradev1alpha1.Weekday{"Mon"}, Start: "22:00", DurationMinutes: 60,
	}}}
	for _, tc := range []struct {
		name     string
		now      time.Time
		deadline *metav1.Time
		want     time.Duration
	}{
		{"hours before the window", monday(12, 0, 0), nil, 30 * time.Second},
		{"seconds before the window", monday(21, 59, 50), nil, 10 * time.Second},
		{"past the deadline", monday(22, 30, 0), &metav1.Time{Time: monday(22, 10, 0)}, 30 * time.Second},
	} {
		ku := &upgradev1alpha1.KubernetesUpgrade{Name: "up", Spec: upgradev1alpha1.KubernetesUpgradeSpec{
			TargetVersion: "v1.31.0", MaintenanceWindow: window, Deadline: tc.deadline}}
		ku.Status.Phase = upgradev1alpha1.PhasePrechecks
		// No client: a check that ran would fail on it.
		r := &KubernetesUpgradeReconciler{clock: func() time.Time { return tc.now }}
		res, err := r.reconcilePrechecks(context.Background(), ku)
		if err != nil || res.RequeueAfter != tc.want || ku.Status.Phase != upgradev1alpha1.PhasePrechecks {
			t.Errorf("%s: requeue after %s, err %v, phase %q; want %s and still Prechecks",
				tc.name, res.RequeueAfter, err, ku.Status.Phase, tc.want)
		}
	}
}
