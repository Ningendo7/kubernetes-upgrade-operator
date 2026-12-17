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

package k8sutil

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func newDrainTestClient(t *testing.T, funcs interceptor.Funcs, objs ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := policyv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&corev1.Pod{}, NodeNameIndexField, PodNodeName).
		WithObjects(objs...).
		WithInterceptorFuncs(funcs).
		Build()
}

// testPod is an ordinary workload pod: a ReplicaSet manages it, so a drain
// may evict it.
func testPod(name string) *corev1.Pod {
	return &corev1.Pod{
		Name: name, Namespace: "default",
		OwnerReferences: []metav1.OwnerReference{
			{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "app", UID: "rs", Controller: ptr.To(true)},
		},
		Spec: corev1.PodSpec{NodeName: "node-1"},
	}
}

func podState(t *testing.T, result DrainResult, name string) PodStatus {
	t.Helper()
	for _, p := range result.Pods {
		if p.Name == name {
			return p
		}
	}
	t.Fatalf("no PodStatus found for pod %q in %+v", name, result.Pods)
	return PodStatus{}
}

func TestDrainNode_EvictsOrdinaryPod(t *testing.T) {
	ctx := context.Background()
	pod := testPod("app-1")
	c := newDrainTestClient(t, interceptor.Funcs{}, pod)

	result, err := DrainNode(ctx, c, "node-1", DrainOptions{IgnoreDaemonSets: true, DeleteEmptyDirData: true})
	if err != nil {
		t.Fatalf("DrainNode: %v", err)
	}
	if result.Remaining() != 1 {
		t.Fatalf("Remaining() = %d, want 1", result.Remaining())
	}
	if len(result.Blocked()) != 0 {
		t.Fatalf("Blocked() = %+v, want none", result.Blocked())
	}
	if state := podState(t, result, "app-1").State; state != PodDrainEvicting {
		t.Errorf("expected app-1 to be Evicting, got %v", state)
	}

	var got corev1.Pod
	err = c.Get(ctx, client.ObjectKey{Namespace: "default", Name: "app-1"}, &got)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected pod to be evicted (deleted), got err=%v", err)
	}
}

func TestDrainNode_SkipsDaemonSetPod(t *testing.T) {
	ctx := context.Background()
	pod := testPod("ds-pod")
	pod.OwnerReferences = []metav1.OwnerReference{{Kind: "DaemonSet", Name: "cni", APIVersion: "apps/v1", UID: "abc"}}
	c := newDrainTestClient(t, interceptor.Funcs{}, pod)

	result, err := DrainNode(ctx, c, "node-1", DrainOptions{IgnoreDaemonSets: true, DeleteEmptyDirData: true})
	if err != nil {
		t.Fatalf("DrainNode: %v", err)
	}
	if result.Remaining() != 0 {
		t.Fatalf("Remaining() = %d, want 0 (daemonset pod should be skipped)", result.Remaining())
	}
	if state := podState(t, result, "ds-pod").State; state != PodDrainSkipped {
		t.Errorf("expected ds-pod to be Skipped, got %v", state)
	}

	var got corev1.Pod
	if err := c.Get(ctx, client.ObjectKey{Namespace: "default", Name: "ds-pod"}, &got); err != nil {
		t.Fatalf("expected daemonset pod to remain untouched: %v", err)
	}
}

// TestDrainNode_ExemptPodIsNotEvicted: the operator's own pod is exempt
// because, with nowhere else to run (one worker behind a tainted control
// plane, or a single node), evicting it leaves nothing to finish the upgrade
// or uncordon the node. The exemption matches namespace AND name exactly, so
// a same-named pod in another namespace is still drained.
func TestDrainNode_ExemptPodIsNotEvicted(t *testing.T) {
	ctx := context.Background()
	self := testPod("operator-abc")
	self.Namespace = "operator-system"
	sameNameElsewhere := testPod("operator-abc")
	other := testPod("app-1")
	c := newDrainTestClient(t, interceptor.Funcs{}, self, sameNameElsewhere, other)

	result, err := DrainNode(ctx, c, "node-1", DrainOptions{
		IgnoreDaemonSets:   true,
		DeleteEmptyDirData: true,
		ExemptPods:         []types.NamespacedName{{Namespace: "operator-system", Name: "operator-abc"}},
	})
	if err != nil {
		t.Fatalf("DrainNode: %v", err)
	}
	if result.Remaining() != 2 {
		t.Fatalf("Remaining() = %d, want 2 (only the exempt pod is skipped)", result.Remaining())
	}

	var got corev1.Pod
	if err := c.Get(ctx, client.ObjectKey{Namespace: "operator-system", Name: "operator-abc"}, &got); err != nil {
		t.Fatalf("expected the exempt pod to remain untouched: %v", err)
	}
	for _, key := range []client.ObjectKey{
		{Namespace: "default", Name: "operator-abc"},
		{Namespace: "default", Name: "app-1"},
	} {
		if err := c.Get(ctx, key, &got); !apierrors.IsNotFound(err) {
			t.Errorf("expected %s to be evicted, got err=%v", key, err)
		}
	}
}

func TestDrainNode_BlocksOnEmptyDirWhenNotAllowed(t *testing.T) {
	ctx := context.Background()
	pod := testPod("stateful-ish")
	pod.Spec.Volumes = []corev1.Volume{
		{Name: "scratch", EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}
	c := newDrainTestClient(t, interceptor.Funcs{}, pod)

	result, err := DrainNode(ctx, c, "node-1", DrainOptions{IgnoreDaemonSets: true, DeleteEmptyDirData: false})
	if err != nil {
		t.Fatalf("DrainNode: %v", err)
	}
	if result.Remaining() != 1 || len(result.Blocked()) != 1 {
		t.Fatalf(
			"got Remaining()=%d Blocked()=%+v, want 1 remaining and 1 blocked",
			result.Remaining(),
			result.Blocked(),
		)
	}
	if state := podState(t, result, "stateful-ish"); state.Reason == "" || !state.ByPolicy {
		t.Errorf("got %+v, want a reason and ByPolicy: the drain policy holds this pod, not the cluster", state)
	}

	var got corev1.Pod
	if err := c.Get(ctx, client.ObjectKey{Namespace: "default", Name: "stateful-ish"}, &got); err != nil {
		t.Fatalf("expected pod to remain (blocked, not evicted): %v", err)
	}
}

func TestDrainNode_BlockedByPDBIsNotAFatalError(t *testing.T) {
	ctx := context.Background()
	pod := testPod("guarded")
	funcs := interceptor.Funcs{
		SubResourceCreate: func(ctx context.Context, cl client.Client, subResourceName string,
			obj client.Object, subResource client.Object, opts ...client.SubResourceCreateOption) error {
			if subResourceName == "eviction" {
				return apierrors.NewTooManyRequests(
					"cannot evict pod as it would violate the pod's disruption budget",
					0,
				)
			}
			return cl.SubResource(subResourceName).Create(ctx, obj, subResource, opts...)
		},
	}
	c := newDrainTestClient(t, funcs, pod)

	result, err := DrainNode(ctx, c, "node-1", DrainOptions{IgnoreDaemonSets: true, DeleteEmptyDirData: true})
	if err != nil {
		t.Fatalf("DrainNode should not return a hard error when eviction is PDB-blocked: %v", err)
	}
	if result.Remaining() != 1 || len(result.Blocked()) != 1 {
		t.Fatalf(
			"got Remaining()=%d Blocked()=%+v, want 1 remaining and 1 blocked",
			result.Remaining(),
			result.Blocked(),
		)
	}
	if podState(t, result, "guarded").ByPolicy {
		t.Error("a PodDisruptionBudget block is marked ByPolicy, so forcing the drain would never delete it")
	}

	var got corev1.Pod
	if err := c.Get(ctx, client.ObjectKey{Namespace: "default", Name: "guarded"}, &got); err != nil {
		t.Fatalf("expected pod to remain since eviction was blocked: %v", err)
	}
}

func TestDrainNode_AlreadyEvictingPodIsReportedNotReattempted(t *testing.T) {
	ctx := context.Background()
	pod := testPod("mid-eviction")
	now := metav1.Now()
	pod.DeletionTimestamp = &now
	pod.Finalizers = []string{
		"kubernetes.io/pv-protection",
	} // any finalizer keeps the fake client from hard-deleting immediately
	c := newDrainTestClient(t, interceptor.Funcs{}, pod)

	result, err := DrainNode(ctx, c, "node-1", DrainOptions{IgnoreDaemonSets: true, DeleteEmptyDirData: true})
	if err != nil {
		t.Fatalf("DrainNode: %v", err)
	}
	if state := podState(t, result, "mid-eviction").State; state != PodDrainEvicting {
		t.Errorf("expected an already-terminating pod to be reported Evicting, got %v", state)
	}
	if result.Remaining() != 1 {
		t.Errorf("expected an in-progress eviction to still count toward Remaining, got %d", result.Remaining())
	}
}

// TestDrainNode_RefusedEvictionBlocksThePod: an eviction refused for any
// reason, not only a PodDisruptionBudget, blocks that pod with the reason,
// so the drain's timeout can report it, instead of failing the pass.
func TestDrainNode_RefusedEvictionBlocksThePod(t *testing.T) {
	ctx := context.Background()
	pod := testPod("weird-failure")
	funcs := interceptor.Funcs{
		SubResourceCreate: func(ctx context.Context, cl client.Client, subResourceName string,
			obj client.Object, subResource client.Object, opts ...client.SubResourceCreateOption) error {
			if subResourceName == "eviction" {
				return errors.New("connection reset by peer")
			}
			return cl.SubResource(subResourceName).Create(ctx, obj, subResource, opts...)
		},
	}
	c := newDrainTestClient(t, funcs, pod)

	result, err := DrainNode(ctx, c, "node-1", DrainOptions{IgnoreDaemonSets: true, DeleteEmptyDirData: true})
	if err != nil {
		t.Fatalf("DrainNode: %v, want the refusal reported on the pod", err)
	}
	if got := podState(t, result, "weird-failure"); got.State != PodDrainBlocked ||
		!strings.Contains(got.Reason, "connection reset by peer") || got.ByPolicy {
		t.Errorf("pod %+v, want Blocked by the refusal, not by policy", got)
	}
}

// TestDrainNode_HoldsBackUnmanagedPods: nothing recreates a pod no
// controller manages, so evicting it deletes it for good. Such a pod holds
// the drain unless EvictUnmanagedPods allows it, as kubectl drain does
// without --force. An owner that is not its controller does not manage it.
func TestDrainNode_HoldsBackUnmanagedPods(t *testing.T) {
	bare := testPod("bare")
	bare.OwnerReferences = nil
	ownedNotControlled := testPod("owned")
	ownedNotControlled.OwnerReferences = []metav1.OwnerReference{
		{APIVersion: "v1", Kind: "ConfigMap", Name: "x", UID: "cm"},
	}
	terminating := testPod("terminating")
	terminating.OwnerReferences = nil
	now := metav1.Now()
	terminating.DeletionTimestamp = &now
	terminating.Finalizers = []string{"example.com/keep"}

	for _, allow := range []bool{false, true} {
		ctx := context.Background()
		var evicted []string
		var mu sync.Mutex
		funcs := interceptor.Funcs{
			SubResourceCreate: func(ctx context.Context, cl client.Client, sub string,
				obj client.Object, subObj client.Object, opts ...client.SubResourceCreateOption) error {
				if sub == "eviction" {
					mu.Lock()
					evicted = append(evicted, obj.GetName())
					mu.Unlock()
				}
				return cl.SubResource(sub).Create(ctx, obj, subObj, opts...)
			},
		}
		c := newDrainTestClient(t, funcs, bare.DeepCopy(), ownedNotControlled.DeepCopy(), terminating.DeepCopy())

		result, err := DrainNode(ctx, c, "node-1", DrainOptions{
			IgnoreDaemonSets: true, DeleteEmptyDirData: true, EvictUnmanagedPods: allow,
		})
		if err != nil {
			t.Fatalf("EvictUnmanagedPods=%v: DrainNode: %v", allow, err)
		}
		if state := podState(t, result, "terminating").State; state != PodDrainEvicting {
			t.Errorf("EvictUnmanagedPods=%v: a pod already being deleted is %v, want Evicting", allow, state)
		}
		for _, name := range []string{"bare", "owned"} {
			state := podState(t, result, name)
			switch {
			case allow && state.State != PodDrainEvicting:
				t.Errorf("EvictUnmanagedPods=true: %s is %+v, want Evicting", name, state)
			case !allow && (state.State != PodDrainBlocked || !state.ByPolicy ||
				!strings.Contains(state.Reason, "evictUnmanagedPods")):
				t.Errorf("EvictUnmanagedPods=false: %s is %+v, want Blocked by policy, naming evictUnmanagedPods", name, state)
			}
		}
		if !allow && len(evicted) != 0 {
			t.Errorf("EvictUnmanagedPods=false: evicted %v, want none", evicted)
		}
	}
}

// TestDrainNode_EvictsSeveralPodsAtOnce: a node's evictions are sent up to
// evictionsInFlight at a time, never more, and the result still lists the
// pods in the order they were listed, with each one's own outcome, and
// without a pod the eviction found gone.
func TestDrainNode_EvictsSeveralPodsAtOnce(t *testing.T) {
	ctx := context.Background()
	pods := make([]client.Object, 0, 3*evictionsInFlight)
	var want []string
	for i := range 3 * evictionsInFlight {
		name := fmt.Sprintf("p%02d", i)
		pods = append(pods, testPod(name))
		if name != "p07" {
			want = append(want, name)
		}
	}

	var inFlight, most atomic.Int32
	full := make(chan struct{})
	var once sync.Once
	funcs := interceptor.Funcs{
		SubResourceCreate: func(ctx context.Context, cl client.Client, sub string,
			obj client.Object, subObj client.Object, opts ...client.SubResourceCreateOption) error {
			n := inFlight.Add(1)
			defer inFlight.Add(-1)
			for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
			}
			if n == evictionsInFlight {
				once.Do(func() { close(full) })
			}
			// Held until the limit is reached, so evictions sent one after
			// another would show here as one in flight at a time.
			select {
			case <-full:
			case <-time.After(2 * time.Second):
			}
			switch obj.GetName() {
			case "p07":
				return apierrors.NewNotFound(corev1.Resource("pods"), "p07")
			case "p03", "p21":
				return apierrors.NewTooManyRequests("disruption budget", 0)
			}
			return cl.SubResource(sub).Create(ctx, obj, subObj, opts...)
		},
	}
	c := newDrainTestClient(t, funcs, pods...)

	result, err := DrainNode(ctx, c, "node-1", DrainOptions{IgnoreDaemonSets: true, DeleteEmptyDirData: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := most.Load(); got < 2 || got != evictionsInFlight {
		t.Errorf("at most %d evictions were in flight at once, want %d", got, evictionsInFlight)
	}
	got := make([]string, 0, len(result.Pods))
	for _, p := range result.Pods {
		got = append(got, p.Name)
		wantState := PodDrainEvicting
		if p.Name == "p03" || p.Name == "p21" {
			wantState = PodDrainBlocked
		}
		if p.State != wantState {
			t.Errorf("pod %s is %s, want %s", p.Name, p.State, wantState)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("result lists %v, want %v", got, want)
	}
}
