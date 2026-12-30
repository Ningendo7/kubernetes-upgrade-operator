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

	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
)

// UninstallBlockers lists, one line each, what removing the operator now
// would leave stranded, or nothing when it can go:
//   - a KubernetesUpgrade or NodeGroupUpgrade: only the operator removes
//     their finalizers, so deleting one afterwards would never finish, and
//     the nodes a group cordoned would stay cordoned;
//   - an executor Job still running: deleting the executor namespace kills
//     it, partway through kubeadm or a package install on its node.
func UninstallBlockers(ctx context.Context, c client.Reader, executorNamespace string) ([]string, error) {
	var blockers []string
	// Without its CRD the cluster holds no object of a kind, so there is
	// nothing of it to strand, as when only the manager was installed.
	var upgrades upgradev1alpha1.KubernetesUpgradeList
	if err := c.List(ctx, &upgrades); err != nil && !meta.IsNoMatchError(err) {
		return nil, fmt.Errorf("listing KubernetesUpgrades: %w", err)
	}
	for _, ku := range upgrades.Items {
		blockers = append(blockers, fmt.Sprintf("KubernetesUpgrade %s (%s)", ku.Name, phaseOrDeleting(
			string(ku.Status.Phase), ku.DeletionTimestamp != nil)))
	}
	var groups upgradev1alpha1.NodeGroupUpgradeList
	if err := c.List(ctx, &groups); err != nil && !meta.IsNoMatchError(err) {
		return nil, fmt.Errorf("listing NodeGroupUpgrades: %w", err)
	}
	for _, ng := range groups.Items {
		blockers = append(blockers, fmt.Sprintf("NodeGroupUpgrade %s (%s)", ng.Name, phaseOrDeleting(
			string(ng.Status.Phase), ng.DeletionTimestamp != nil)))
	}
	var jobs batchv1.JobList
	if err := c.List(ctx, &jobs, client.InNamespace(executorNamespace)); err != nil {
		return nil, fmt.Errorf("listing the Jobs in %s: %w", executorNamespace, err)
	}
	for i := range jobs.Items {
		if !jobDone(&jobs.Items[i]) {
			blockers = append(blockers, fmt.Sprintf("Job %s/%s, still running", executorNamespace, jobs.Items[i].Name))
		}
	}
	return blockers, nil
}

func phaseOrDeleting(phase string, deleting bool) string {
	switch {
	case deleting:
		return "being deleted"
	case phase == "":
		return "not started"
	default:
		return "phase " + phase
	}
}
