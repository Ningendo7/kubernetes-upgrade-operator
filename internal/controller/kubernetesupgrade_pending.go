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
	"fmt"

	logf "sigs.k8s.io/controller-runtime/pkg/log"

	ctrl "sigs.k8s.io/controller-runtime"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
)

func (r *KubernetesUpgradeReconciler) reconcilePending(ctx context.Context, ku *upgradev1alpha1.KubernetesUpgrade) (ctrl.Result, error) {
	setKUPhase(ku, upgradev1alpha1.PhaseDiscovering)
	ku.Status.ObservedGeneration = ku.Generation
	if err := r.updateStatus(ctx, ku); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// mustWait decides whether ku may run this pass, and keeps its Waiting
// marker in step: it waits while another upgrade that stopped partway is
// still present (only before it starts; see stoppedUpgrade), and while
// another upgrade holds the mutual-exclusion lease. Every active phase
// holds and renews the lease for the whole upgrade, not only during
// Prechecks, so an upgrade running longer than leaseDuration never looks
// abandoned to another one checking it.
func (r *KubernetesUpgradeReconciler) mustWait(
	ctx context.Context,
	ku *upgradev1alpha1.KubernetesUpgrade,
	holderID string,
) (bool, error) {
	log := logf.FromContext(ctx)
	wait := func(reason, msg string) (bool, error) {
		if setWaitingCondition(ku, reason, msg) {
			if err := r.updateStatus(ctx, ku); err != nil {
				return true, err
			}
		}
		return true, nil
	}

	if notStarted(ku) {
		blocker, why, err := r.stoppedUpgrade(ctx, ku)
		if err != nil {
			return true, fmt.Errorf("checking for stopped upgrades: %w", err)
		}
		if blocker != "" {
			log.Info("Waiting for a stopped KubernetesUpgrade to be dealt with", "stopped", blocker, "state", why)
			return wait("PreviousUpgradeStopped",
				fmt.Sprintf("Waiting: %s %s. Find out why and delete it to let this upgrade start", blocker, why))
		}
	}

	acquired, err := r.acquireLease(ctx, holderID)
	if err != nil {
		return true, fmt.Errorf("acquiring upgrade lease: %w", err)
	}
	if !acquired {
		holder := r.leaseHolder(ctx)
		if holder == "" {
			holder = "another KubernetesUpgrade"
		}
		log.Info("Waiting for another KubernetesUpgrade to finish", "active", holder)
		return wait("AnotherUpgradeActive",
			fmt.Sprintf("Waiting for %s to finish: only one KubernetesUpgrade runs at a time", holder))
	}
	if clearWaitingCondition(ku) {
		if err := r.updateStatus(ctx, ku); err != nil {
			return true, err
		}
	}
	return false, nil
}

// notStarted reports whether ku has not yet begun its upgrade.
func notStarted(ku *upgradev1alpha1.KubernetesUpgrade) bool {
	return ku.Status.Phase == "" || ku.Status.Phase == upgradev1alpha1.PhasePending
}

// stoppedUpgrade names another KubernetesUpgrade that stopped partway and
// is still present, with how it stopped: it failed, the operator paused it
// for a human, or a user paused it mid-upgrade. An upgrade that has not
// started waits while one exists: whatever stopped it may stop this one
// too, and a paused one has released, or will let go of, the lease without
// finishing. Deleting it is the acknowledgement that lets this one start.
func (r *KubernetesUpgradeReconciler) stoppedUpgrade(
	ctx context.Context,
	ku *upgradev1alpha1.KubernetesUpgrade,
) (string, string, error) {
	var all upgradev1alpha1.KubernetesUpgradeList
	if err := r.List(ctx, &all); err != nil {
		return "", "", err
	}
	for i := range all.Items {
		other := &all.Items[i]
		if other.Name == ku.Name || !other.DeletionTimestamp.IsZero() {
			continue
		}
		name := other.Name
		switch {
		case other.Status.Phase == upgradev1alpha1.PhaseFailed:
			return name, "failed", nil
		case other.Status.Phase == upgradev1alpha1.PhasePaused:
			return name, "is paused", nil
		case other.Spec.Paused && !notStarted(other) && other.Status.Phase != upgradev1alpha1.PhaseComplete:
			return name, "was paused mid-upgrade", nil
		}
	}
	return "", "", nil
}
