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
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
)

// Timeouts for a group whose spec leaves them unset. The API server fills
// in the CRD's defaults on every group it stores, which are the same.
const (
	defaultNodeReadyTimeout          = upgradev1alpha1.DefaultNodeReadyTimeoutSeconds * time.Second
	defaultControlPlaneHealthTimeout = upgradev1alpha1.DefaultControlPlaneHealthTimeoutSeconds * time.Second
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
