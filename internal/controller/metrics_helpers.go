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
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	obs "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/observability"
)

// setKUPhase assigns ku.Status.Phase and, on an actual change, stamps
// status.phaseTransitionTime. Safe to call redundantly: a no-op assignment
// leaves the time alone, so it only moves on a real transition. The phase
// metrics follow once the status is stored (see publishPhase).
func setKUPhase(ku *upgradev1alpha1.KubernetesUpgrade, phase upgradev1alpha1.KubernetesUpgradePhase) {
	if ku.Status.Phase == phase {
		return
	}
	ku.Status.Phase = phase
	now := metav1.Now()
	ku.Status.PhaseTransitionTime = &now
}

// publishPhase publishes ku's stored phase to the phase metrics. It reads
// only stored status, so a status write that conflicts publishes nothing,
// and every reconcile publishes again, so a restarted or newly elected
// manager rebuilds the metrics from its first pass over each upgrade. An
// upgrade that has never changed phase counts from its creation.
func publishPhase(ku *upgradev1alpha1.KubernetesUpgrade) {
	phase := ku.Status.Phase
	if phase == "" {
		phase = upgradev1alpha1.PhasePending
	}
	since := ku.CreationTimestamp.Time
	if ku.Status.PhaseTransitionTime != nil {
		since = ku.Status.PhaseTransitionTime.Time
	}
	obs.SetPhase(ku.Name, string(phase), since)
}

// nodePhasePending is the metric's phase label for a node that has not
// started the current pass, whose progress phase is empty.
const nodePhasePending = "Pending"

// nodeMetricPhases is every phase a node's progress can be in, as the
// metric labels it.
var nodeMetricPhases = []string{
	nodePhasePending,
	progressQueued,
	progressDraining,
	progressDrained,
	progressUpgrading,
	progressUpgraded,
	progressReady,
	progressFailed,
	progressAlreadyAtTarget,
	progressDeferred,
	progressAwaitingComponents,
}

// nodeGroupPhaseCounts counts a NodeGroupUpgrade's nodes by phase. Every
// phase in nodeMetricPhases is present, at zero when no node is in it: the
// gauge keeps the last value it was given, so a phase that empties, such
// as Draining once its batch moves on, must be set to zero or it would go
// on showing nodes that have left it.
func nodeGroupPhaseCounts(progress []upgradev1alpha1.NodeProgress) map[string]int32 {
	counts := make(map[string]int32, len(nodeMetricPhases))
	for _, phase := range nodeMetricPhases {
		counts[phase] = 0
	}
	for _, np := range progress {
		phase := np.Phase
		if phase == "" {
			phase = nodePhasePending
		}
		counts[phase]++
	}
	return counts
}

// recordNodeGroupPhaseCounts publishes the current per-phase node counts
// for a NodeGroupUpgrade. Called every reconcile so the gauge tracks
// reality; the series are cleaned up when the group is deleted (see the
// KubernetesUpgrade finalizer path).
func recordNodeGroupPhaseCounts(ng *upgradev1alpha1.NodeGroupUpgrade) {
	obs.SetNodeGroupNodesByPhase(
		ng.Labels[parentLabelKey],
		ng.Labels[groupLabelKey],
		string(ng.Spec.Provider),
		nodeGroupPhaseCounts(ng.Status.NodeProgress),
	)
}

// publishLease publishes which upgrade holds the stored upgrade Lease and
// since when. It reads only the stored Lease, so a manager that starts
// while an upgrade holds it shows the holder from its first pass.
func publishLease(lease *coordinationv1.Lease) {
	holder := leaseHolderName(ptr.Deref(lease.Spec.HolderIdentity, ""))
	if holder == "" || lease.Spec.AcquireTime == nil {
		obs.ClearUpgradeLease()
		return
	}
	obs.SetUpgradeLease(holder, lease.Spec.AcquireTime.Time)
}
