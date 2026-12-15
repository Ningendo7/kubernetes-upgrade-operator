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
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// NodeNameIndexField selects the pods on one node. The operator reads pods
// from the API server (see controller.ClientOptions), which supports it as
// a field selector; a cached or fake client needs it registered as an
// index with PodNodeName.
const NodeNameIndexField = "spec.nodeName"

// PodNodeName is the indexer for NodeNameIndexField. Unscheduled pods are
// left out of the index.
func PodNodeName(obj client.Object) []string {
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod.Spec.NodeName == "" {
		return nil
	}
	return []string{pod.Spec.NodeName}
}

// DrainOptions controls how DrainNode evicts pods from a node.
type DrainOptions struct {
	GracePeriodSeconds *int64
	IgnoreDaemonSets   bool
	DeleteEmptyDirData bool
	// EvictUnmanagedPods allows evicting pods no controller manages. Nothing
	// recreates such a pod, so evicting it deletes it for good; without
	// this they hold the drain, as kubectl drain does without --force.
	EvictUnmanagedPods bool
	// ExemptPods are left running on the node and reported Skipped. The
	// operator lists its own pod here: if it evicts itself from the node
	// it is draining, a cluster with nowhere else to run it (one worker
	// behind a tainted control plane, or a single node) is left with
	// nothing to finish the upgrade or uncordon the node.
	ExemptPods []types.NamespacedName
}

// PodDrainState is one pod's explicit state within a drain pass. Every pod
// DrainNode considers gets exactly one of these - there's no gap for a
// caller to have to infer.
type PodDrainState string

const (
	// PodDrainEvicting means an eviction request was just issued (or was
	// already in progress from a previous pass) - the pod is expected to
	// terminate; once it actually does, it simply won't appear in a
	// future DrainNode call anymore.
	PodDrainEvicting PodDrainState = "Evicting"
	// PodDrainBlocked means eviction could not be attempted, or was
	// rejected, this pass - see Reason for why (a PodDisruptionBudget, the
	// drain policy, or a genuine API error).
	PodDrainBlocked PodDrainState = "Blocked"
	// PodDrainSkipped means this pod isn't DrainNode's concern at all
	// (DaemonSet-owned, a static/mirror pod, or already terminal) and was
	// deliberately left alone. Skipped pods never count toward Remaining.
	PodDrainSkipped PodDrainState = "Skipped"
)

// PodStatus is one pod's explicit state as of this drain pass.
type PodStatus struct {
	Namespace string
	Name      string
	State     PodDrainState
	Reason    string
	// ByPolicy marks a pod the drain policy holds back, rather than the
	// cluster (a PodDisruptionBudget, an API error). Forcing a stuck drain
	// never deletes it: the policy is a decision about that pod, which a
	// timeout does not change.
	ByPolicy bool
}

// DrainResult reports drain progress for a single pass, as an explicit
// per-pod state list rather than a count plus a partial explanation -
// every pod DrainNode saw is in here with a reason, nothing is left for
// the caller to infer.
type DrainResult struct {
	Pods []PodStatus
}

// Remaining is how many pods still need to leave the node before it's safe
// to consider the node drained - every pod not Skipped. Computed from Pods
// rather than tracked separately, so it can never drift out of sync with
// the per-pod detail.
func (r DrainResult) Remaining() int {
	n := 0
	for _, p := range r.Pods {
		if p.State != PodDrainSkipped {
			n++
		}
	}
	return n
}

// Blocked returns the pods currently blocking drain, with their reasons.
func (r DrainResult) Blocked() []PodStatus {
	var blocked []PodStatus
	for _, p := range r.Pods {
		if p.State == PodDrainBlocked {
			blocked = append(blocked, p)
		}
	}
	return blocked
}

// DrainNode attempts to evict every evictable pod from nodeName. It is
// safe to call repeatedly: pods already terminating are reported as
// Evicting rather than re-attempted, and a pod whose eviction is refused,
// by a PodDisruptionBudget or otherwise, is reported as Blocked with the
// reason rather than treated as a hard failure, so callers can requeue
// and retry. It errors only when it cannot list the node's pods.
func DrainNode(ctx context.Context, c client.Client, nodeName string, opts DrainOptions) (DrainResult, error) {
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.MatchingFields{NodeNameIndexField: nodeName}); err != nil {
		return DrainResult{}, fmt.Errorf("listing pods on node %q: %w", nodeName, err)
	}

	result := DrainResult{}

	for i := range pods.Items {
		pod := &pods.Items[i]

		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			result.Pods = append(result.Pods, skipped(pod, "pod has already terminated"))
			continue
		}
		if isMirrorPod(pod) {
			result.Pods = append(result.Pods, skipped(pod, "static/mirror pod, managed directly by kubelet"))
			continue
		}
		if isExemptPod(pod, opts.ExemptPods) {
			result.Pods = append(result.Pods, skipped(pod, "exempt from drain (the upgrade operator's own pod)"))
			continue
		}
		if opts.IgnoreDaemonSets && isDaemonSetPod(pod) {
			result.Pods = append(result.Pods, skipped(pod, "DaemonSet-owned pod, ignored per drain policy"))
			continue
		}

		// Before the policy checks: a pod already being deleted leaves the
		// node whatever the policy says about evicting it.
		if pod.DeletionTimestamp != nil {
			result.Pods = append(result.Pods, PodStatus{
				Namespace: pod.Namespace, Name: pod.Name,
				State: PodDrainEvicting, Reason: "eviction already in progress",
			})
			continue
		}

		if !opts.EvictUnmanagedPods && metav1.GetControllerOf(pod) == nil {
			result.Pods = append(result.Pods, heldBack(pod,
				"no controller manages this pod, so evicting it would delete it for good; "+
					"delete it, or set spec.defaults.evictUnmanagedPods on the KubernetesUpgrade"))
			continue
		}

		if !opts.DeleteEmptyDirData && usesEmptyDir(pod) {
			result.Pods = append(result.Pods,
				heldBack(pod, "pod uses emptyDir volumes; set drain.deleteEmptyDirData to allow eviction"))
			continue
		}

		eviction := &policyv1.Eviction{
			Name:      pod.Name,
			Namespace: pod.Namespace,
			DeleteOptions: &metav1.DeleteOptions{
				GracePeriodSeconds: opts.GracePeriodSeconds,
			},
		}

		if err := c.SubResource("eviction").Create(ctx, pod, eviction); err != nil {
			switch {
			case apierrors.IsTooManyRequests(err):
				result.Pods = append(
					result.Pods,
					blocked(pod, fmt.Sprintf("eviction blocked, likely by a PodDisruptionBudget: %v", err)),
				)
			case apierrors.IsNotFound(err):
				// Already gone - not this node's concern anymore.
			default:
				// Such as a pod covered by two PodDisruptionBudgets, which
				// the eviction API refuses, or a webhook denying it. It
				// blocks this pod like a budget does, so the drain's
				// timeout reports it and force can delete it, instead of
				// failing every pass with nothing in status to say why.
				result.Pods = append(result.Pods, blocked(pod, fmt.Sprintf("eviction refused: %v", err)))
			}
			continue
		}

		result.Pods = append(result.Pods, PodStatus{
			Namespace: pod.Namespace, Name: pod.Name,
			State: PodDrainEvicting, Reason: "eviction just requested",
		})
	}

	return result, nil
}

func skipped(pod *corev1.Pod, reason string) PodStatus {
	return PodStatus{Namespace: pod.Namespace, Name: pod.Name, State: PodDrainSkipped, Reason: reason}
}

func blocked(pod *corev1.Pod, reason string) PodStatus {
	return PodStatus{Namespace: pod.Namespace, Name: pod.Name, State: PodDrainBlocked, Reason: reason}
}

func heldBack(pod *corev1.Pod, reason string) PodStatus {
	status := blocked(pod, reason)
	status.ByPolicy = true
	return status
}

func isMirrorPod(pod *corev1.Pod) bool {
	_, ok := pod.Annotations["kubernetes.io/config.mirror"]
	return ok
}

func isExemptPod(pod *corev1.Pod, exempt []types.NamespacedName) bool {
	for _, e := range exempt {
		if e.Name == pod.Name && e.Namespace == pod.Namespace {
			return true
		}
	}
	return false
}

func isDaemonSetPod(pod *corev1.Pod) bool {
	for _, ref := range pod.OwnerReferences {
		if ref.Kind == "DaemonSet" {
			return true
		}
	}
	return false
}

func usesEmptyDir(pod *corev1.Pod) bool {
	for _, vol := range pod.Spec.Volumes {
		if vol.EmptyDir != nil {
			return true
		}
	}
	return false
}
