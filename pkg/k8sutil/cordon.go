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
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// CordonedByAnnotation names the upgrade that cordoned a node. The
// operator only ever uncordons nodes carrying its own name here, so a node
// someone cordoned for their own reasons (a disk replacement, an
// investigation) stays cordoned after it is upgraded, and deleting an
// upgrade can find and release exactly the nodes it took out of service.
const CordonedByAnnotation = "upgrade.k8s-upgrade-operator/cordoned-by"

// Cordon marks a node unschedulable on behalf of owner. When this call is
// what cordons the node, owner is recorded in CordonedByAnnotation in the
// same patch. A node that is already cordoned is left as it is, without
// taking ownership of someone else's cordon.
func Cordon(ctx context.Context, c client.Client, nodeName, owner string) error {
	var node corev1.Node
	if err := c.Get(ctx, client.ObjectKey{Name: nodeName}, &node); err != nil {
		return fmt.Errorf("getting node %q: %w", nodeName, err)
	}
	if node.Spec.Unschedulable {
		return nil
	}

	// Whether this call takes ownership depends on the node being
	// schedulable when read, so the patch only applies to that version:
	// a cordon added since would otherwise be claimed, and later lifted,
	// as ours.
	patch := client.MergeFromWithOptions(node.DeepCopy(), client.MergeFromWithOptimisticLock{})
	node.Spec.Unschedulable = true
	if node.Annotations == nil {
		node.Annotations = map[string]string{}
	}
	node.Annotations[CordonedByAnnotation] = owner
	if err := c.Patch(ctx, &node, patch); err != nil {
		return fmt.Errorf("cordoning node %q: %w", nodeName, err)
	}
	return nil
}

// Uncordon marks a node schedulable again if owner cordoned it, and clears
// CordonedByAnnotation. It reports whether the node is now schedulable
// because of this call or already was; false means someone else cordoned
// it and it was left cordoned.
func Uncordon(ctx context.Context, c client.Client, nodeName, owner string) (bool, error) {
	var node corev1.Node
	if err := c.Get(ctx, client.ObjectKey{Name: nodeName}, &node); err != nil {
		return false, fmt.Errorf("getting node %q: %w", nodeName, err)
	}
	return UncordonNode(ctx, c, &node, owner)
}

// UncordonNode is Uncordon for a node the caller has already fetched.
func UncordonNode(ctx context.Context, c client.Client, node *corev1.Node, owner string) (bool, error) {
	ownedByUs := node.Annotations[CordonedByAnnotation] == owner
	if !ownedByUs {
		return !node.Spec.Unschedulable, nil
	}

	// Only applies to the version whose ownership was just checked.
	patch := client.MergeFromWithOptions(node.DeepCopy(), client.MergeFromWithOptimisticLock{})
	node.Spec.Unschedulable = false
	delete(node.Annotations, CordonedByAnnotation)
	if err := c.Patch(ctx, node, patch); err != nil {
		return false, fmt.Errorf("uncordoning node %q: %w", node.Name, err)
	}
	return true, nil
}
