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

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
)

// groupUIDIndex indexes NodeGroupUpgrades by UID, the value adapters put
// in provider.GroupUIDLabel on the Jobs they create.
const groupUIDIndex = "metadata.uid"

// groupsOfUpgrade maps a KubernetesUpgrade to its NodeGroupUpgrades.
func (r *NodeGroupUpgradeReconciler) groupsOfUpgrade(ctx context.Context, obj client.Object) []reconcile.Request {
	var groups upgradev1alpha1.NodeGroupUpgradeList
	if err := r.List(ctx, &groups, client.InNamespace(obj.GetNamespace()),
		client.MatchingLabels{parentLabelKey: obj.GetName()}); err != nil {
		logf.FromContext(ctx).Error(err, "Could not list the NodeGroupUpgrades of a KubernetesUpgrade", "name", obj.GetName())
		return nil
	}
	requests := make([]reconcile.Request, 0, len(groups.Items))
	for i := range groups.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&groups.Items[i])})
	}
	return requests
}

// holdChanged passes only the update that pauses or resumes an upgrade, or
// changes when its groups may start a batch: its deadline or maintenance
// window.
var holdChanged = predicate.Funcs{
	CreateFunc:  func(event.CreateEvent) bool { return false },
	DeleteFunc:  func(event.DeleteEvent) bool { return false },
	GenericFunc: func(event.GenericEvent) bool { return false },
	UpdateFunc: func(e event.UpdateEvent) bool {
		before, ok1 := e.ObjectOld.(*upgradev1alpha1.KubernetesUpgrade)
		after, ok2 := e.ObjectNew.(*upgradev1alpha1.KubernetesUpgrade)
		return ok1 && ok2 && (before.Spec.Paused != after.Spec.Paused ||
			!equality.Semantic.DeepEqual(before.Spec.Deadline, after.Spec.Deadline) ||
			!equality.Semantic.DeepEqual(before.Spec.MaintenanceWindow, after.Spec.MaintenanceWindow))
	},
}

// groupOfJob maps an executor Job to the group named by its
// provider.GroupUIDLabel, if that group still exists.
func (r *NodeGroupUpgradeReconciler) groupOfJob(ctx context.Context, obj client.Object) []reconcile.Request {
	uid := obj.GetLabels()[provider.GroupUIDLabel]
	if uid == "" {
		return nil
	}
	var groups upgradev1alpha1.NodeGroupUpgradeList
	if err := r.List(ctx, &groups, client.MatchingFields{groupUIDIndex: uid}); err != nil {
		logf.FromContext(ctx).Error(err, "Could not look up the NodeGroupUpgrade of a finished Job", "job", obj.GetName())
		return nil
	}
	requests := make([]reconcile.Request, 0, len(groups.Items))
	for i := range groups.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&groups.Items[i])})
	}
	return requests
}

// jobFinished passes only the update in which a Job completes or fails.
// Creation is left out: a group creates its own Jobs, and after a restart
// every group is reconciled anyway.
var jobFinished = predicate.Funcs{
	CreateFunc:  func(event.CreateEvent) bool { return false },
	DeleteFunc:  func(event.DeleteEvent) bool { return false },
	GenericFunc: func(event.GenericEvent) bool { return false },
	UpdateFunc: func(e event.UpdateEvent) bool {
		oldJob, okOld := e.ObjectOld.(*batchv1.Job)
		newJob, okNew := e.ObjectNew.(*batchv1.Job)
		return okOld && okNew && !jobDone(oldJob) && jobDone(newJob)
	},
}

// jobDone reports whether a Job has reached Complete or Failed.
func jobDone(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if c.Status == corev1.ConditionTrue && (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) {
			return true
		}
	}
	return false
}
