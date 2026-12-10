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
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
)

func (r *NodeGroupUpgradeReconciler) reconcileVerifying(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	active := activeBatch(ng.Status.NodeProgress)
	if len(active) == 0 {
		ng.Status.Phase = upgradev1alpha1.NGDraining
		return ctrl.Result{}, r.updateStatus(ctx, ng)
	}

	adapter, ok := r.Adapters.Get(ng.Spec.Provider)
	if !ok {
		ng.Status.Phase = upgradev1alpha1.NGFailed
		ng.Status.Message = fmt.Sprintf("no adapter registered for provider %q", ng.Spec.Provider)
		return ctrl.Result{}, r.updateStatus(ctx, ng)
	}

	componentsStage := ng.Status.Stage == upgradev1alpha1.StageControlPlaneComponents
	reason, err := r.batchNotVerifiedReason(ctx, ng, adapter, active, componentsStage)
	if errors.Is(err, provider.ErrNotImplemented) {
		return r.handleAdapterError(ctx, ng, "Verify", err)
	}
	if err != nil {
		// Reads can fail while a freshly upgraded control plane settles;
		// keep waiting, bounded by the same timeout as an unhealthy node.
		reason = err.Error()
	}
	if reason != "" {
		limit := nodeReadyTimeout(ng)
		expired, started, waited := r.trackWait(ng, limit)
		if expired {
			ng.Status.Phase = upgradev1alpha1.NGFailed
			ng.Status.Message = fmt.Sprintf("batch %v not healthy %s after its upgrade (limit %s): %s",
				active, waited.Round(time.Second), limit, reason)
			if !componentsStage {
				ng.Status.Message += "; nodes left cordoned for investigation"
			}
			log.Info("Batch verification timed out, failing group", "nodes", active, "waited", waited, "reason", reason)
			r.event(ng, corev1.EventTypeWarning, "VerifyTimedOut", "Verify", "%s", ng.Status.Message)
			return ctrl.Result{}, r.updateStatus(ctx, ng)
		}
		log.Info("Waiting for upgraded batch to become healthy", "nodes", active, "reason", reason,
			"waited", waited.Round(time.Second), "limit", limit)
		if started {
			if err := r.updateStatus(ctx, ng); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{RequeueAfter: pollAfter(ng.Status.WaitingSince)}, nil
	}
	endWait(ng)

	now := metav1.Now()
	for _, name := range active {
		if !componentsStage {
			schedulable, err := k8sutil.Uncordon(ctx, r.Client, name, cordonOwner(ng))
			if err != nil {
				return ctrl.Result{}, fmt.Errorf("uncordon node %q: %w", name, err)
			}
			if !schedulable {
				log.Info("Left Node cordoned because it was cordoned before the upgrade", "node", name)
				r.event(ng, corev1.EventTypeNormal, "NodeLeftCordoned", "Uncordon",
					"Node %s was cordoned before the upgrade and was left cordoned", name)
			}
		}
		if idx := findNodeProgress(ng.Status.NodeProgress, name); idx != -1 {
			ng.Status.NodeProgress[idx].CompletedAt = &now
			ng.Status.NodeProgress[idx].Phase = progressReady
		}
		ng.Status.UpgradedNodes++
	}

	ng.Status.Phase = upgradev1alpha1.NGDraining
	return ctrl.Result{}, r.updateStatus(ctx, ng)
}

// batchNotVerifiedReason returns why the batch is not yet healthy after
// its upgrade, or "" once it is: every node Ready, at the target kubelet
// version (except in the components stage, which leaves kubelets alone),
// its system pods running, and the provider's own checks passing.
func (r *NodeGroupUpgradeReconciler) batchNotVerifiedReason(ctx context.Context, ng *upgradev1alpha1.NodeGroupUpgrade, adapter provider.Adapter, active []string, componentsStage bool) (string, error) {
	for _, name := range active {
		node, err := k8sutil.GetNode(ctx, r.Client, name)
		if err != nil {
			return "", err
		}
		if !k8sutil.IsNodeReady(node) {
			return fmt.Sprintf("node %s is not Ready: %s", name, k8sutil.NodeNotReadyReason(node)), nil
		}
		if !componentsStage {
			atVersion, err := k8sutil.NodeIsAtVersion(node, ng.Spec.TargetVersion)
			if err != nil {
				return "", fmt.Errorf("checking version for node %q: %w", name, err)
			}
			if !atVersion {
				return fmt.Sprintf("node %s reports kubelet %s, waiting for %s",
					name, node.Status.NodeInfo.KubeletVersion, ng.Spec.TargetVersion), nil
			}
		}
		ok, reason, err := k8sutil.CheckNodeSystemPods(ctx, r.Client, name)
		if err != nil {
			return "", err
		}
		if !ok {
			return reason, nil
		}
	}

	verified, reason, err := adapter.Verify(ctx, provider.UpgradeContext{
		Client:        r.Client,
		Log:           logf.FromContext(ctx),
		Group:         ng,
		TargetVersion: ng.Spec.TargetVersion,
		RestConfig:    r.RestConfig,
		APIReader:     r.APIReader,
	})
	if err != nil {
		return "", err
	}
	if !verified {
		if reason == "" {
			reason = "provider verification has not passed"
		}
		return reason, nil
	}
	return "", nil
}
