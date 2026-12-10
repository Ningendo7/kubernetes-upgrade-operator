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
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// testEtcdPod is the etcd static pod kubeadm runs on node, with the image
// tag given and kubeadm's certs volume.
func testEtcdPod(node, tag string) *corev1.Pod {
	return &corev1.Pod{
		Name:      "etcd-" + node,
		Namespace: "kube-system",
		Labels:    map[string]string{"component": "etcd", "tier": "control-plane"},
		Spec: corev1.PodSpec{
			NodeName: node,
			Containers: []corev1.Container{{
				Name:  "etcd",
				Image: "registry.k8s.io/etcd:" + tag,
			}},
			Volumes: []corev1.Volume{
				{Name: "etcd-certs",
					HostPath: &corev1.HostPathVolumeSource{Path: "/etc/kubernetes/pki/etcd"}},
				{Name: "etcd-data",
					HostPath: &corev1.HostPathVolumeSource{Path: "/var/lib/etcd"}},
			},
		},
	}
}

// newEtcdTestClient seeds an etcd pod on each node, as on a kubeadm
// cluster with stacked etcd.
func newEtcdTestClient(nodes ...string) client.Client {
	objs := make([]client.Object, 0, len(nodes))
	for _, n := range nodes {
		objs = append(objs, testEtcdPod(n, "3.6.5-0"))
	}
	return newAdapterTestClient(objs...)
}

// TestBuildEtcdctlHealthCheckJob_RunsTheNodesOwnEtcdImageUnprivileged: the
// check runs etcdctl from the image of the etcd pod on its node, which is
// already there, so it never pulls or downloads anything. It needs no host
// namespace but the network, no capability, and only the three files it
// reads, not the directory beside them that holds etcd's CA key.
func TestBuildEtcdctlHealthCheckJob_RunsTheNodesOwnEtcdImageUnprivileged(t *testing.T) {
	etcdPod := testEtcdPod("cp-1", "3.6.5-0")
	etcdPod.Spec.Volumes[0].HostPath.Path = "/srv/kubernetes/pki/etcd"
	job := buildEtcdctlHealthCheckJob("cp-1", etcdPod)
	pod := job.Spec.Template.Spec
	container := pod.Containers[0]

	if pod.NodeName != "cp-1" {
		t.Errorf("NodeName = %q, want cp-1", pod.NodeName)
	}
	if container.Image != "registry.k8s.io/etcd:3.6.5-0" || container.ImagePullPolicy != corev1.PullNever {
		t.Errorf("image %q pulled %q, want the node's etcd image, never pulled", container.Image, container.ImagePullPolicy)
	}
	if fmt.Sprint(container.Command) != "[/usr/local/bin/etcdctl]" {
		t.Errorf("command = %v, want etcdctl", container.Command)
	}
	args := strings.Join(container.Args, " ")
	if !strings.Contains(args, "--endpoints=https://127.0.0.1:2379") || strings.Contains(args, "--cluster") ||
		!strings.HasSuffix(args, "endpoint health") {
		t.Errorf("args = %q, want only the local member's endpoint health", args)
	}
	if !pod.HostNetwork || pod.HostPID || pod.HostIPC {
		t.Errorf("hostNetwork=%v hostPID=%v hostIPC=%v, want the host's network only",
			pod.HostNetwork, pod.HostPID, pod.HostIPC)
	}
	if len(job.Spec.Template.Annotations) != 0 {
		t.Errorf("annotations = %v, want none (no AppArmor exemption)", job.Spec.Template.Annotations)
	}

	sc := container.SecurityContext
	if sc == nil || sc.Capabilities == nil {
		t.Fatalf("SecurityContext = %+v, want one that drops capabilities", sc)
	}
	if len(sc.Capabilities.Add) != 0 || fmt.Sprint(sc.Capabilities.Drop) != "[ALL]" {
		t.Errorf("capabilities = %+v, want all dropped and none added", sc.Capabilities)
	}
	if sc.RunAsUser == nil || *sc.RunAsUser != 0 || sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation ||
		sc.ReadOnlyRootFilesystem == nil || !*sc.ReadOnlyRootFilesystem || sc.Privileged != nil {
		t.Errorf("security context = %+v, want root (the key's owner), no escalation, read-only root", sc)
	}

	hostFiles := map[string]string{}
	for _, v := range pod.Volumes {
		if v.HostPath == nil || v.HostPath.Type == nil || *v.HostPath.Type != corev1.HostPathFile {
			t.Fatalf("volume %+v is not a single host file", v)
		}
		hostFiles[v.Name] = v.HostPath.Path
	}
	mounted := make([]string, 0, len(container.VolumeMounts))
	for _, m := range container.VolumeMounts {
		if !m.ReadOnly {
			t.Errorf("mount %s is writable", m.MountPath)
		}
		mounted = append(mounted, hostFiles[m.Name]+"->"+m.MountPath)
	}
	want := "[/srv/kubernetes/pki/etcd/ca.crt->/etc/kubernetes/pki/etcd/ca.crt " +
		"/srv/kubernetes/pki/etcd/healthcheck-client.crt->/etc/kubernetes/pki/etcd/healthcheck-client.crt " +
		"/srv/kubernetes/pki/etcd/healthcheck-client.key->/etc/kubernetes/pki/etcd/healthcheck-client.key]"
	if fmt.Sprint(mounted) != want {
		t.Errorf("mounts = %v, want %s", mounted, want)
	}
}

// TestCheckEtcdQuorumViaEtcdctl_EachNodeUsesItsOwnEtcdImage: mid-upgrade
// the members run different etcd versions, and each node has only its
// own etcd image.
func TestCheckEtcdQuorumViaEtcdctl_EachNodeUsesItsOwnEtcdImage(t *testing.T) {
	ctx := context.Background()
	c := newAdapterTestClient(testEtcdPod("cp-1", "3.6.5-0"), testEtcdPod("cp-2", "3.5.24-0"))
	nodes := []corev1.Node{testNode("cp-1"), testNode("cp-2")}
	if _, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, ""); err != nil {
		t.Fatal(err)
	}
	for node, want := range map[string]string{
		"cp-1": "registry.k8s.io/etcd:3.6.5-0",
		"cp-2": "registry.k8s.io/etcd:3.5.24-0",
	} {
		var job batchv1.Job
		key := client.ObjectKey{Namespace: ExecutorNamespace, Name: etcdctlCheckJobName(node)}
		if err := c.Get(ctx, key, &job); err != nil {
			t.Fatal(err)
		}
		if got := job.Spec.Template.Spec.Containers[0].Image; got != want {
			t.Errorf("check on %s runs %s, want %s", node, got, want)
		}
	}
}

// TestCheckEtcdQuorumViaEtcdctl_WaitsForAMissingEtcdPod: the kubelet
// replaces a static pod's mirror pod when its manifest changes, so a node
// can briefly have none. That is waited out and named, not counted as an
// unhealthy member.
func TestCheckEtcdQuorumViaEtcdctl_WaitsForAMissingEtcdPod(t *testing.T) {
	ctx := context.Background()
	c := newEtcdTestClient("cp-1")
	nodes := []corev1.Node{testNode("cp-1"), testNode("cp-2")}

	done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, "")
	if err != nil || done {
		t.Fatalf("done=%v err=%v, want waiting", done, err)
	}
	if !strings.Contains(status.Reason, "cp-2") {
		t.Errorf("reason %q does not name the node without an etcd pod", status.Reason)
	}
	if jobExists(t, c, "cp-2") {
		t.Error("a check was started on a node with no etcd pod")
	}

	if err := c.Create(ctx, testEtcdPod("cp-2", "3.6.5-0")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, ""); err != nil {
		t.Fatal(err)
	}
	if !jobExists(t, c, "cp-2") {
		t.Error("no check started on cp-2 once its etcd pod was back")
	}
}

// TestCheckEtcdQuorumViaEtcdctl_SaysWhyAMemberFailed: the verdict carries
// etcdctl's own reason, or why its container never started, since the
// Jobs and their logs are deleted once the verdict is in.
func TestCheckEtcdQuorumViaEtcdctl_SaysWhyAMemberFailed(t *testing.T) {
	ctx := context.Background()
	c := newEtcdTestClient("cp-1", "cp-2", "cp-3")
	nodes := []corev1.Node{testNode("cp-1"), testNode("cp-2"), testNode("cp-3")}
	if _, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, ""); err != nil {
		t.Fatal(err)
	}
	markJob(t, c, "cp-1", batchv1.JobComplete, time.Now())
	markJob(t, c, "cp-2", batchv1.JobFailed, time.Now())
	markJob(t, c, "cp-3", batchv1.JobFailed, time.Now())
	checkPod := func(node string, state corev1.ContainerState) *corev1.Pod {
		return &corev1.Pod{
			Name: etcdctlCheckJobName(node) + "-x", Namespace: ExecutorNamespace,
			Labels: map[string]string{"job-name": etcdctlCheckJobName(node)},
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: etcdctlCheckContainer, State: state}}},
		}
	}
	for _, p := range []*corev1.Pod{
		checkPod("cp-2", corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1,
			Message: "https://127.0.0.1:2379 is unhealthy: failed to commit proposal: context deadline exceeded\n" +
				"Error: unhealthy cluster\n",
		}}),
		checkPod("cp-3", corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
			Reason:  "ErrImageNeverPull",
			Message: `Container image "registry.k8s.io/etcd:3.6.5-0" is not present with pull policy of Never`,
		}}),
	} {
		if err := c.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
	}

	done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, "")
	if err != nil || !done || status.Healthy {
		t.Fatalf("done=%v status=%+v err=%v, want an unhealthy verdict", done, status, err)
	}
	for _, want := range []string{
		"cp-2: https://127.0.0.1:2379 is unhealthy: failed to commit proposal",
		"cp-3: ErrImageNeverPull: Container image",
	} {
		if !strings.Contains(status.Reason, want) {
			t.Errorf("reason %q does not contain %q", status.Reason, want)
		}
	}
}

func TestCheckEtcdQuorumViaEtcdctl_NoNodesTriviallyHealthy(t *testing.T) {
	c := newAdapterTestClient()
	done, status, err := CheckEtcdQuorumViaEtcdctl(context.Background(), c, nil, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !done || !status.Healthy {
		t.Errorf("expected done=true healthy=true for no nodes, got done=%v status=%+v", done, status)
	}
}

func TestCheckEtcdQuorumViaEtcdctl_CreatesJobsAndWaits(t *testing.T) {
	c := newEtcdTestClient("cp-1", "cp-2", "cp-3")
	nodes := []corev1.Node{testNode("cp-1"), testNode("cp-2"), testNode("cp-3")}

	done, _, err := CheckEtcdQuorumViaEtcdctl(context.Background(), c, nodes, "uid-cp")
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

			done, status, err := CheckEtcdQuorumViaEtcdctl(context.Background(), c, nodes, "")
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
	c := newEtcdTestClient("cp-1", "cp-2", "cp-3")
	nodes := []corev1.Node{testNode("cp-1"), testNode("cp-2"), testNode("cp-3")}

	if done, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, ""); err != nil || done {
		t.Fatalf("pass 1: done=%v err=%v, want jobs created and not done", done, err)
	}

	markJob(t, c, "cp-1", batchv1.JobComplete, time.Now())
	markJob(t, c, "cp-3", batchv1.JobComplete, time.Now())
	if done, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, ""); err != nil || done {
		t.Fatalf("pass 2: done=%v err=%v, want not done while cp-2 runs", done, err)
	}
	for _, n := range []string{"cp-1", "cp-3"} {
		if !jobExists(t, c, n) {
			t.Fatalf("pass 2 deleted the finished check on %s while cp-2 was still running", n)
		}
	}

	markJob(t, c, "cp-2", batchv1.JobComplete, time.Now())
	done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, "")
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
			leftover := buildEtcdctlHealthCheckJob("cp-1", testEtcdPod("cp-1", "3.6.5-0"))
			leftover.Annotations = annotations
			if err := c.Create(ctx, leftover); err != nil {
				t.Fatal(err)
			}
			markJob(t, c, "cp-1", batchv1.JobComplete, time.Now())
			if done, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, ""); err != nil || done {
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
		c := newEtcdTestClient("cp-1")
		if _, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, ""); err != nil {
			t.Fatal(err)
		}
		markJob(t, c, "cp-1", batchv1.JobComplete, time.Now().Add(-10*time.Minute))
		done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, "")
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
	c := newEtcdTestClient("cp-1", "cp-2", "cp-3")
	nodes := []corev1.Node{testNode("cp-1"), testNode("cp-2"), testNode("cp-3")}

	if _, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, ""); err != nil {
		t.Fatal(err)
	}
	markJob(t, c, "cp-1", batchv1.JobComplete, time.Now())
	markJob(t, c, "cp-2", batchv1.JobComplete, time.Now())
	markJob(t, c, "cp-3", batchv1.JobFailed, time.Now())
	done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, nodes, "")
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
