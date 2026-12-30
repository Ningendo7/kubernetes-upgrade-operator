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

	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	obs "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/observability"
)

// ensureFinalizer adds kubernetesUpgradeFinalizer to ku; added reports
// that it did, which ends the pass: the update starts the next one.
func (r *KubernetesUpgradeReconciler) ensureFinalizer(ctx context.Context,
	ku *upgradev1alpha1.KubernetesUpgrade) (added bool, err error) {
	if controllerutil.ContainsFinalizer(ku, kubernetesUpgradeFinalizer) {
		return false, nil
	}
	controllerutil.AddFinalizer(ku, kubernetesUpgradeFinalizer)
	return true, r.Update(ctx, ku)
}

// reconcileDelete releases the upgrade lease ku may hold and its metric
// series, then lets it be deleted.
func (r *KubernetesUpgradeReconciler) reconcileDelete(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) error {
	if !controllerutil.ContainsFinalizer(ku, kubernetesUpgradeFinalizer) {
		return nil
	}
	if err := r.releaseLease(ctx, leaseHolderID(ku)); err != nil {
		return err
	}
	// This is the one place we know an upgrade is genuinely done
	// with, not merely in a terminal phase - clear its metric
	// series (and its children's) so short-lived, frequently
	// recreated objects don't accumulate stale series forever.
	obs.DeleteKubernetesUpgrade(ku.Name)
	for _, g := range ku.Status.DiscoveredGroups {
		// truncateLabelValue mirrors how buildDesiredChild stamps
		// the group-name label the phase-count series are keyed by.
		obs.DeleteNodeGroupUpgrade(ku.Name, truncateLabelValue(g.Name))
	}
	controllerutil.RemoveFinalizer(ku, kubernetesUpgradeFinalizer)
	return r.Update(ctx, ku)
}
