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
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func newFakeClientWithNode(node *corev1.Node) client.Client {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(node).Build()
}

func TestCordonUncordon(t *testing.T) {
	ctx := context.Background()
	node := &corev1.Node{Name: "node-1"}
	c := newFakeClientWithNode(node)

	if err := Cordon(ctx, c, "node-1", "ns/group"); err != nil {
		t.Fatalf("Cordon: %v", err)
	}
	var got corev1.Node
	if err := c.Get(ctx, client.ObjectKey{Name: "node-1"}, &got); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !got.Spec.Unschedulable {
		t.Fatalf("expected node to be unschedulable after Cordon")
	}
	if got.Annotations[CordonedByAnnotation] != "ns/group" {
		t.Fatalf("expected %s=ns/group, got %v", CordonedByAnnotation, got.Annotations)
	}

	// Cordoning an already-cordoned node should be a no-op, not an error.
	if err := Cordon(ctx, c, "node-1", "ns/group"); err != nil {
		t.Fatalf("Cordon (idempotent call): %v", err)
	}

	schedulable, err := Uncordon(ctx, c, "node-1", "ns/group")
	if err != nil {
		t.Fatalf("Uncordon: %v", err)
	}
	if err := c.Get(ctx, client.ObjectKey{Name: "node-1"}, &got); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !schedulable || got.Spec.Unschedulable {
		t.Fatalf("expected node to be schedulable after Uncordon (reported %v)", schedulable)
	}
	if _, ok := got.Annotations[CordonedByAnnotation]; ok {
		t.Fatalf("expected %s to be removed, got %v", CordonedByAnnotation, got.Annotations)
	}
}

// TestCordon_LeavesSomeoneElsesCordonAlone: a node that was already
// cordoned is not claimed by Cordon, so Uncordon by the same owner leaves
// it cordoned; nor can one owner release another's cordon.
func TestCordon_LeavesSomeoneElsesCordonAlone(t *testing.T) {
	ctx := context.Background()
	cases := map[string]map[string]string{
		"cordoned by a human":       nil,
		"cordoned by another group": {CordonedByAnnotation: "ns/other"},
	}
	for name, annotations := range cases {
		t.Run(name, func(t *testing.T) {
			c := newFakeClientWithNode(&corev1.Node{
				Name: "node-1", Annotations: annotations,
				Spec: corev1.NodeSpec{Unschedulable: true},
			})
			if err := Cordon(ctx, c, "node-1", "ns/group"); err != nil {
				t.Fatalf("Cordon: %v", err)
			}
			schedulable, err := Uncordon(ctx, c, "node-1", "ns/group")
			if err != nil {
				t.Fatalf("Uncordon: %v", err)
			}
			var got corev1.Node
			if err := c.Get(ctx, client.ObjectKey{Name: "node-1"}, &got); err != nil {
				t.Fatalf("Get: %v", err)
			}
			if schedulable || !got.Spec.Unschedulable {
				t.Fatalf("expected node to stay cordoned (reported schedulable=%v)", schedulable)
			}
			if got.Annotations[CordonedByAnnotation] != annotations[CordonedByAnnotation] {
				t.Fatalf("annotation changed: %v", got.Annotations)
			}
		})
	}
}

func TestCordonMissingNode(t *testing.T) {
	c := newFakeClientWithNode(&corev1.Node{Name: "other-node"})
	if err := Cordon(context.Background(), c, "does-not-exist", "ns/group"); err == nil {
		t.Fatalf("expected error cordoning a nonexistent node")
	}
}

// TestCordon_DoesNotClaimACordonAddedAfterItsRead: someone cordons the node
// between Cordon's read (here, a cache that has not caught up) and its
// patch. The patch must be rejected rather than record us as the owner,
// or the operator would later lift a cordon it never placed.
func TestCordon_DoesNotClaimACordonAddedAfterItsRead(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	base := fake.NewClientBuilder().WithScheme(scheme).WithObjects(&corev1.Node{Name: "node-1"}).Build()

	var stale corev1.Node
	if err := base.Get(ctx, client.ObjectKey{Name: "node-1"}, &stale); err != nil {
		t.Fatal(err)
	}
	var current corev1.Node
	if err := base.Get(ctx, client.ObjectKey{Name: "node-1"}, &current); err != nil {
		t.Fatal(err)
	}
	current.Spec.Unschedulable = true
	if err := base.Update(ctx, &current); err != nil {
		t.Fatal(err)
	}

	lagging := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
			stale.DeepCopyInto(obj.(*corev1.Node)) //nolint:forcetypeassert // only nodes are read here
			return nil
		},
	})

	err := Cordon(ctx, lagging, "node-1", "ns/group")
	if !apierrors.IsConflict(err) {
		t.Fatalf("expected a conflict for a patch based on a stale read, got %v", err)
	}
	var got corev1.Node
	if err := base.Get(ctx, client.ObjectKey{Name: "node-1"}, &got); err != nil {
		t.Fatal(err)
	}
	if owner, ok := got.Annotations[CordonedByAnnotation]; ok {
		t.Errorf("someone else's cordon was claimed by %q", owner)
	}
}
