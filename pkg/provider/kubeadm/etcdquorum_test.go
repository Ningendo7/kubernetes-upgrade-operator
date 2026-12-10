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

package kubeadm

import (
	"context"
	"fmt"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestBuildEtcdctlHealthCheckJob_HardenedAndNarrower(t *testing.T) {
	job := buildEtcdctlHealthCheckJob("cp-1", "v3.5.24", "")
	pod := job.Spec.Template.Spec
	container := pod.Containers[0]

	if !pod.HostPID {
		t.Errorf("expected HostPID true (required for nsenter --target 1)")
	}
	if pod.NodeName != "cp-1" {
		t.Errorf("expected NodeName cp-1, got %q", pod.NodeName)
	}
	if container.Command[0] != "/usr/local/bin/etcd-healthcheck.sh" {
		t.Errorf("expected the etcd-healthcheck.sh entrypoint override, got %v", container.Command)
	}

	sc := container.SecurityContext
	if sc == nil {
		t.Fatalf("expected a SecurityContext")
	}
	// SYS_CHROOT is required too: nsenter --mount fails to reassociate
	// the mount namespace without it, even with SYS_ADMIN present. Only the namespace set is
	// narrower than the upgrade job (mount/net/pid, no uts/ipc), not
	// the capability set.
	if !containsCapability(sc.Capabilities.Add, "SYS_ADMIN") ||
		!containsCapability(sc.Capabilities.Add, "SYS_CHROOT") ||
		!containsCapability(sc.Capabilities.Add, "SYS_PTRACE") {
		t.Errorf("expected SYS_ADMIN, SYS_CHROOT, and SYS_PTRACE, got %+v", sc.Capabilities.Add)
	}

	const wantAppArmorAnnotation = "container.apparmor.security.beta.kubernetes.io/etcdctl-check"
	if got := job.Spec.Template.Annotations[wantAppArmorAnnotation]; got != "unconfined" {
		t.Errorf("expected pod template annotation %q to be unconfined, got %q", wantAppArmorAnnotation, got)
	}

	var etcdVersionSet bool
	for _, env := range container.Env {
		if env.Name == "ETCD_VERSION" && env.Value == "v3.5.24" {
			etcdVersionSet = true
		}
	}
	if !etcdVersionSet {
		t.Errorf("expected ETCD_VERSION=v3.5.24 env var, got %+v", container.Env)
	}
}

func TestCheckEtcdQuorumViaEtcdctl_NoNodesTriviallyHealthy(t *testing.T) {
	c := newAdapterTestClient()
	done, status, err := CheckEtcdQuorumViaEtcdctl(context.Background(), c, nil, "v3.5.24", "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !done || !status.Healthy {
		t.Errorf("expected done=true healthy=true for no nodes, got done=%v status=%+v", done, status)
	}
}

func TestCheckEtcdQuorumViaEtcdctl_CreatesJobsAndWaits(t *testing.T) {
	c := newAdapterTestClient()
	nodes := []corev1.Node{testNode("cp-1"), testNode("cp-2"), testNode("cp-3")}

	done, _, err := CheckEtcdQuorumViaEtcdctl(context.Background(), c, nodes, "v3.5.24", "uid-cp")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if done {
		t.Errorf("expected done=false on the first pass - jobs were just created, not resolved yet")
	}

	for _, n := range nodes {
		var job batchv1.Job
		key := client.ObjectKey{Namespace: ExecutorNamespace, Name: etcdctlCheckJobName(n.Name)}
		if err := c.Get(context.Background(), key, &job); err != nil {
			t.Errorf("expected a job to have been created for node %q: %v", n.Name, err)
			continue
		}
		// The label is how the asking group hears that the check finished.
		if got := job.Labels[groupUIDLabel]; got != "uid-cp" {
			t.Errorf("job for node %q has group label %q, want uid-cp", n.Name, got)
		}
	}
}

func TestCheckEtcdQuorumViaEtcdctl_MajorityArithmetic(t *testing.T) {
	tests := []struct {
		name         string
		healthyCount int
		failedCount  int
		wantHealthy  bool
	}{
		{name: "3/3 healthy", healthyCount: 3, failedCount: 0, wantHealthy: true},
		{name: "2/3 healthy: majority holds", healthyCount: 2, failedCount: 1, wantHealthy: true},
		{name: "1/3 healthy: no quorum", healthyCount: 1, failedCount: 2, wantHealthy: false},
		{name: "0/3 healthy: no quorum", healthyCount: 0, failedCount: 3, wantHealthy: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var objs []objectWithJobState
			for i := 0; i < tt.healthyCount; i++ {
				objs = append(objs, objectWithJobState{name: nodeName(i), complete: true})
			}
			for i := tt.healthyCount; i < tt.healthyCount+tt.failedCount; i++ {
				objs = append(objs, objectWithJobState{name: nodeName(i), complete: false})
			}

			c := newAdapterTestClient()
			nodes := make([]corev1.Node, 0, len(objs))
			for _, o := range objs {
				nodes = append(nodes, corev1.Node{Name: o.name})
				job := &batchv1.Job{
					Name: etcdctlCheckJobName(o.name), Namespace: ExecutorNamespace,
					Annotations: map[string]string{createdAtAnnotation: time.Now().UTC().Format(time.RFC3339)},
				}
				if o.complete {
					job.Status.Conditions = []batchv1.JobCondition{
						{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
					}
				} else {
					job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
				}
				if err := c.Create(context.Background(), job); err != nil {
					t.Fatalf("seeding job: %v", err)
				}
			}

			done, status, err := CheckEtcdQuorumViaEtcdctl(context.Background(), c, nodes, "v3.5.24", "")
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !done {
				t.Fatalf("expected done=true - all jobs already resolved, got status=%+v", status)
			}
			if status.Healthy != tt.wantHealthy {
				t.Errorf("got Healthy=%v, want %v (status=%+v)", status.Healthy, tt.wantHealthy, status)
			}
		})
	}
}

type objectWithJobState struct {
	name     string
	complete bool
}

func nodeName(i int) string {
	names := []string{"cp-1", "cp-2", "cp-3"}
	return names[i]
}

func markJob(t *testing.T, c client.Client, node string, condType batchv1.JobConditionType, at time.Time) {
	t.Helper()
	var job batchv1.Job
	key := client.ObjectKey{Namespace: ExecutorNamespace, Name: etcdctlCheckJobName(node)}
	if err := c.Get(context.Background(), key, &job); err != nil {
		t.Fatalf("getting job for %s: %v", node, err)
	}
	job.Status.Conditions = []batchv1.JobCondition{
		{Type: condType, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(at)},
	}
	if err := c.Status().Update(context.Background(), &job); err != nil {
		t.Fatalf("updating job for %s: %v", node, err)
	}
}

func jobExists(t *testing.T, c client.Client, node string) bool {
	t.Helper()
	var job batchv1.Job
	err := c.Get(
		context.Background(),
		client.ObjectKey{Namespace: ExecutorNamespace, Name: etcdctlCheckJobName(node)},
		&job,
	)
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	return err == nil
}

// TestCheckEtcdQuorumViaEtcdctl_StaggeredCompletionConverges: nodes'
// checks finish at different times. A result seen while another node is
// still running must be kept, not deleted and rerun, or the check can
// chase its own tail forever and block the upgrade.
func TestCheckEtcdQuorumViaEtcdctl_StaggeredCompletionConverges(t *testing.T) {
	ctx := context.Background()
	c := newAdapterTestClient()
	nodes := []corev1.Node{testNode("cp-1"), testNode("cp-2"), testNode("cp-3")}

	if done, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, "v3.5.24", ""); err != nil || done {
		t.Fatalf("pass 1: done=%v err=%v, want jobs created and not done", done, err)
	}

	markJob(t, c, "cp-1", batchv1.JobComplete, time.Now())
	markJob(t, c, "cp-3", batchv1.JobComplete, time.Now())
	if done, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, "v3.5.24", ""); err != nil || done {
		t.Fatalf("pass 2: done=%v err=%v, want not done while cp-2 runs", done, err)
	}
	for _, n := range []string{"cp-1", "cp-3"} {
		if !jobExists(t, c, n) {
			t.Fatalf("pass 2 deleted the finished check on %s while cp-2 was still running", n)
		}
	}

	markJob(t, c, "cp-2", batchv1.JobComplete, time.Now())
	done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, "v3.5.24", "")
	if err != nil || !done || !status.Healthy || status.HealthyMembers != 3 {
		t.Fatalf("pass 3: done=%v status=%+v err=%v, want a healthy 3/3 verdict", done, status, err)
	}
	for _, n := range nodes {
		if jobExists(t, c, n.Name) {
			t.Errorf("job for %s not cleared after the verdict; the next check would reuse it", n.Name)
		}
	}
}

// TestCheckEtcdQuorumViaEtcdctl_StaleResultIsRerun: a finished Job left
// over from an abandoned check must not count toward a new verdict, nor
// one with no creation stamp, as a Job from an older operator has.
func TestCheckEtcdQuorumViaEtcdctl_StaleResultIsRerun(t *testing.T) {
	ctx := context.Background()
	nodes := []corev1.Node{testNode("cp-1")}
	for name, annotations := range map[string]map[string]string{
		"abandoned": {createdAtAnnotation: time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)},
		"unstamped": nil,
	} {
		t.Run(name, func(t *testing.T) {
			c := newAdapterTestClient()
			leftover := buildEtcdctlHealthCheckJob("cp-1", "v3.5.24", "")
			leftover.Annotations = annotations
			if err := c.Create(ctx, leftover); err != nil {
				t.Fatal(err)
			}
			markJob(t, c, "cp-1", batchv1.JobComplete, time.Now())
			if done, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, "v3.5.24", ""); err != nil || done {
				t.Fatalf("done=%v err=%v, want the stale result discarded", done, err)
			}
			if jobExists(t, c, "cp-1") {
				t.Error("expected the stale job to be deleted so a fresh one runs")
			}
		})
	}
}

// TestCheckEtcdQuorumViaEtcdctl_ClockSkew: a Job's conditions are stamped
// by the Job controller's clock, which can be minutes behind the
// operator's. Judged by them, a fresh result looks stale and is rerun on
// every pass, so the check never finishes. (A clock ahead would make a
// stale result look fresh: see the abandoned case of StaleResultIsRerun.)
func TestCheckEtcdQuorumViaEtcdctl_ClockSkew(t *testing.T) {
	ctx := context.Background()
	nodes := []corev1.Node{testNode("cp-1")}

	t.Run("controller clock behind: a fresh result counts", func(t *testing.T) {
		c := newAdapterTestClient()
		if _, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, "v3.5.24", ""); err != nil {
			t.Fatal(err)
		}
		markJob(t, c, "cp-1", batchv1.JobComplete, time.Now().Add(-10*time.Minute))
		done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, "v3.5.24", "")
		if err != nil || !done || !status.Healthy {
			t.Fatalf("done=%v status=%+v err=%v, want the fresh result counted", done, status, err)
		}
	})
}

// TestCheckEtcdQuorumViaEtcdctl_NamesHealthyMembers: the verdict says which
// members are healthy, so Precheck can refuse a batch that would take a
// healthy member down while another is already unhealthy.
func TestCheckEtcdQuorumViaEtcdctl_NamesHealthyMembers(t *testing.T) {
	ctx := context.Background()
	c := newAdapterTestClient()
	nodes := []corev1.Node{testNode("cp-1"), testNode("cp-2"), testNode("cp-3")}

	if _, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, "v3.5.24", ""); err != nil {
		t.Fatal(err)
	}
	markJob(t, c, "cp-1", batchv1.JobComplete, time.Now())
	markJob(t, c, "cp-2", batchv1.JobComplete, time.Now())
	markJob(t, c, "cp-3", batchv1.JobFailed, time.Now())
	done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, "v3.5.24", "")
	if err != nil || !done {
		t.Fatalf("done=%v err=%v, want a verdict", done, err)
	}
	if !status.Healthy || fmt.Sprint(status.HealthyNodes) != "[cp-1 cp-2]" {
		t.Fatalf("status = %+v, want healthy with HealthyNodes [cp-1 cp-2]", status)
	}
	if ok, _ := status.ToleratesLosing([]string{"cp-1"}); ok {
		t.Error("upgrading cp-1 while cp-3 is down must be refused")
	}
	if ok, reason := status.ToleratesLosing([]string{"cp-3"}); !ok {
		t.Errorf("upgrading the unhealthy cp-3 should be allowed: %s", reason)
	}
}
