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
	"errors"
	"fmt"
	"hash/fnv"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// testEtcdPod is the etcd static pod kubeadm runs on node, with the image
// tag given and kubeadm's certs volume.
func testEtcdPod(node, tag string) *corev1.Pod {
	return &corev1.Pod{
		Name:        "etcd-" + node,
		Namespace:   "kube-system",
		Labels:      map[string]string{"component": "etcd", "tier": "control-plane"},
		Annotations: map[string]string{corev1.MirrorPodAnnotationKey: "hash"},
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

// etcdStatusOutput is what etcdctl endpoint status --write-out=json prints
// for a member with the sizes given; quota 0 leaves it out, as etcd v3.5
// does.
func etcdStatusOutput(size, inUse, quota int64) string {
	out := fmt.Sprintf(`[{"Endpoint":"https://127.0.0.1:2379","Status":{"header":{"cluster_id":1},`+
		`"version":"3.6.8","dbSize":%d,"dbSizeInUse":%d`, size, inUse)
	if quota > 0 {
		out += fmt.Sprintf(`,"dbSizeQuota":%d`, quota)
	}
	return out + "}}]\n"
}

// testMemberID is the etcd member ID of the member on node in these
// tests.
func testMemberID(node string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(node))
	return h.Sum64()
}

// etcdMembersOutput is what etcdctl member list --write-out=json prints on
// node, listing members by name. A name starting with "learner:" is a
// learner; an empty one is a member that never started, which has none.
func etcdMembersOutput(node string, members ...string) string {
	entries := make([]string, 0, len(members))
	for _, m := range members {
		name, learner := strings.CutPrefix(m, "learner:")
		entry := fmt.Sprintf(`{"ID":%d,"peerURLs":["https://10.0.0.%d:2380"]`, testMemberID(name), len(entries)+10)
		if name != "" {
			entry += fmt.Sprintf(`,"name":%q`, name)
		}
		if learner {
			entry += `,"isLearner":true`
		}
		entries = append(entries, entry+"}")
	}
	return fmt.Sprintf(`{"header":{"cluster_id":1,"member_id":%d,"raft_term":2},"members":[%s]}`,
		testMemberID(node), strings.Join(entries, ","))
}

// roomyEtcd reports every member's database far below its quota, and a
// member list naming the node's own member.
func roomyEtcd(_ context.Context, job *batchv1.Job, container string) (string, error) {
	if container == etcdctlMembersContainer {
		node := job.Spec.Template.Spec.NodeName
		return etcdMembersOutput(node, node), nil
	}
	return etcdStatusOutput(100<<20, 80<<20, 2<<30), nil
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

// TestBuildEtcdctlHealthCheckJob_ReportsMatchTheCheck: beside the health
// check, one container reports the member's database size and one etcd's
// member list, each with exactly the health check's image, access and
// confinement.
func TestBuildEtcdctlHealthCheckJob_ReportsMatchTheCheck(t *testing.T) {
	pod := buildEtcdctlHealthCheckJob("cp-1", testEtcdPod("cp-1", "3.6.5-0")).Spec.Template.Spec
	if len(pod.Containers) != 3 {
		t.Fatalf("containers = %d, want the health check, the status report and the member list", len(pod.Containers))
	}
	container := pod.Containers[0]
	for i, want := range []struct{ name, command string }{
		{etcdctlStatusContainer, "endpoint status --write-out=json"},
		{etcdctlMembersContainer, "member list --write-out=json"},
	} {
		report := pod.Containers[i+1]
		if report.Name != want.name || !strings.HasSuffix(strings.Join(report.Args, " "), want.command) {
			t.Errorf("container %q runs %v, want %s running %s", report.Name, report.Args, want.name, want.command)
		}
		if report.Image != container.Image || report.ImagePullPolicy != container.ImagePullPolicy ||
			!reflect.DeepEqual(report.SecurityContext, container.SecurityContext) ||
			!reflect.DeepEqual(report.VolumeMounts, container.VolumeMounts) ||
			!reflect.DeepEqual(report.Args[:4], container.Args[:4]) {
			t.Errorf("container %+v differs from the health check %+v beyond its command", report, container)
		}
	}
}

// completeEtcdChecks runs a check on each node and marks every one
// finished: healthy, unless listed in failed.
func completeEtcdChecks(t *testing.T, c client.Client, nodes []corev1.Node, failed ...string) {
	t.Helper()
	if _, _, err := CheckEtcdQuorumViaEtcdctl(context.Background(), c, roomyEtcd, nodes, ""); err != nil {
		t.Fatal(err)
	}
	for _, n := range nodes {
		state := batchv1.JobComplete
		if slices.Contains(failed, n.Name) {
			state = batchv1.JobFailed
		}
		markJob(t, c, n.Name, state, time.Now())
	}
}

// TestCheckEtcdQuorumViaEtcdctl_RefusesADatabaseNearItsQuota: a member
// that reaches its space quota raises NOSPACE and etcd refuses every write,
// which would stop the upgrade partway. The quota counts the database
// file, free pages included.
func TestCheckEtcdQuorumViaEtcdctl_RefusesADatabaseNearItsQuota(t *testing.T) {
	const mib = int64(1) << 20
	for _, tc := range []struct {
		name string
		// quotaFlag is the etcd pod's --quota-backend-bytes, if any.
		quotaFlag string
		output    func(context.Context, *batchv1.Job, string) (string, error)
		want      string
	}{{
		name:   "reported quota with room",
		output: fixedOutput(etcdStatusOutput(1800*mib, 1700*mib, 2048*mib)),
	}, {
		name:   "reported quota nearly reached",
		output: fixedOutput(etcdStatusOutput(1900*mib, 600*mib, 2048*mib)),
		want:   "cp-1: its database is 1900 MiB of a 2048 MiB quota, 92%, with 600 MiB of it in use",
	}, {
		name:   "exactly the limit",
		output: fixedOutput(etcdStatusOutput(900*mib, 900*mib, 1000*mib)),
		want:   "its database is 900 MiB of a 1000 MiB quota, 90%",
	}, {
		name:      "quota from the pod's flag, as etcd v3.5 reports none",
		quotaFlag: "--quota-backend-bytes=8589934592",
		output:    fixedOutput(etcdStatusOutput(1900*mib, 600*mib, 0)),
	}, {
		name:   "etcd's default quota when the flag is unset",
		output: fixedOutput(etcdStatusOutput(1900*mib, 600*mib, 0)),
		want:   "of a 2048 MiB quota, 92%",
	}, {
		name:   "output that is not etcdctl's JSON",
		output: fixedOutput("Error: context deadline exceeded\n"),
		want:   `cp-1: could not read its database size from "Error: context deadline exceeded"`,
	}, {
		name: "output that cannot be read",
		output: func(context.Context, *batchv1.Job, string) (string, error) {
			return "", errors.New("pods \"x\" is forbidden")
		},
		want: `cp-1: could not read its database size: pods "x" is forbidden`,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			etcdPods := make([]client.Object, 0, 3)
			nodes := []corev1.Node{testNode("cp-1"), testNode("cp-2"), testNode("cp-3")}
			for _, n := range nodes {
				pod := testEtcdPod(n.Name, "3.5.24-0")
				pod.Spec.Containers[0].Command = []string{"etcd", "--data-dir=/var/lib/etcd"}
				if tc.quotaFlag != "" {
					pod.Spec.Containers[0].Command = append(pod.Spec.Containers[0].Command, tc.quotaFlag)
				}
				etcdPods = append(etcdPods, pod)
			}
			c := newAdapterTestClient(etcdPods...)
			completeEtcdChecks(t, c, nodes)
			// Only cp-1 reports what the case says; the others have room.
			output := func(ctx context.Context, job *batchv1.Job, container string) (string, error) {
				if container == etcdctlMembersContainer {
					return roomyEtcd(ctx, job, container)
				}
				if container != etcdctlStatusContainer {
					t.Errorf("read container %q, want %q", container, etcdctlStatusContainer)
				}
				if job.Name == etcdctlCheckJobName("cp-1") {
					return tc.output(ctx, job, container)
				}
				return roomyEtcd(ctx, job, container)
			}

			done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, output, nodes, "")
			if err != nil || !done {
				t.Fatalf("done=%v err=%v, want a verdict", done, err)
			}
			if tc.want == "" {
				if !status.Healthy {
					t.Errorf("refused with %q, want it to pass", status.Reason)
				}
				return
			}
			if status.Healthy || !strings.Contains(status.Reason, tc.want) ||
				!strings.Contains(status.Reason, "too close to its space quota") {
				t.Errorf("healthy=%v reason %q, want a refusal containing %q", status.Healthy, status.Reason, tc.want)
			}
			if status.HealthyMembers != 3 {
				t.Errorf("healthy members = %d, want 3: a full database says nothing about quorum", status.HealthyMembers)
			}
		})
	}
}

func fixedOutput(out string) func(context.Context, *batchv1.Job, string) (string, error) {
	return func(context.Context, *batchv1.Job, string) (string, error) { return out, nil }
}

// TestCheckEtcdQuorumViaEtcdctl_SaysHowToClearAnAlarm: with an alarm
// active, etcdctl reports every member unhealthy. The reason says what the
// alarm means and that it has to be cleared, since it outlives its cause.
func TestCheckEtcdQuorumViaEtcdctl_SaysHowToClearAnAlarm(t *testing.T) {
	ctx := context.Background()
	c := newEtcdTestClient("cp-1")
	nodes := []corev1.Node{testNode("cp-1")}
	completeEtcdChecks(t, c, nodes, "cp-1")
	if err := c.Create(ctx, &corev1.Pod{
		Name: etcdctlCheckJobName("cp-1") + "-x", Namespace: ExecutorNamespace,
		Labels: map[string]string{"job-name": etcdctlCheckJobName("cp-1")},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name: etcdctlCheckContainer,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1,
				Message: "https://127.0.0.1:2379 is unhealthy: failed to commit proposal: Active Alarm(s): NOSPACE \n" +
					"Error: unhealthy cluster\n"}},
		}}},
	}); err != nil {
		t.Fatal(err)
	}

	_, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, nodes, "")
	if err != nil || status.Healthy {
		t.Fatalf("healthy=%v err=%v, want a refusal", status.Healthy, err)
	}
	for _, want := range []string{"Active Alarm(s): NOSPACE", "etcdctl alarm disarm", "refuses every write"} {
		if !strings.Contains(status.Reason, want) {
			t.Errorf("reason %q does not contain %q", status.Reason, want)
		}
	}
}

// TestJobOutputVia_ReadsTheSucceededPodsContainerLog: the size report is
// read from the log of the Job's pod that succeeded, for the one
// container asked for.
func TestJobOutputVia_ReadsTheSucceededPodsContainerLog(t *testing.T) {
	var gotPath, gotContainer string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotContainer = r.URL.Path, r.URL.Query().Get("container")
		_, _ = w.Write([]byte("printed\n"))
	}))
	defer srv.Close()
	job := &batchv1.Job{Name: "kuo-etcdctl-1", Namespace: ExecutorNamespace}
	pod := func(name string, phase corev1.PodPhase) *corev1.Pod {
		return &corev1.Pod{Name: name, Namespace: ExecutorNamespace,
			Labels: map[string]string{"job-name": job.Name}, Status: corev1.PodStatus{Phase: phase}}
	}
	c := newAdapterTestClient(pod("first-try", corev1.PodFailed), pod("second-try", corev1.PodSucceeded))

	got, err := JobOutputVia(c, &rest.Config{Host: srv.URL})(context.Background(), job, etcdctlStatusContainer)
	if err != nil {
		t.Fatal(err)
	}
	if got != "printed\n" || gotPath != "/api/v1/namespaces/"+ExecutorNamespace+"/pods/second-try/log" ||
		gotContainer != etcdctlStatusContainer {
		t.Errorf("got %q from %s container %q, want the succeeded pod's %s log", got, gotPath, gotContainer,
			etcdctlStatusContainer)
	}
}

// TestCheckEtcdQuorumViaEtcdctl_EachNodeUsesItsOwnEtcdImage: mid-upgrade
// the members run different etcd versions, and each node has only its
// own etcd image.
func TestCheckEtcdQuorumViaEtcdctl_EachNodeUsesItsOwnEtcdImage(t *testing.T) {
	ctx := context.Background()
	c := newAdapterTestClient(testEtcdPod("cp-1", "3.6.5-0"), testEtcdPod("cp-2", "3.5.24-0"))
	nodes := []corev1.Node{testNode("cp-1"), testNode("cp-2")}
	if _, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, nodes, ""); err != nil {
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

// TestCheckEtcdQuorumViaEtcdctl_CountsEtcdsOwnMembers: etcd counts its
// quorum over its voting members, which can outnumber the control-plane
// nodes: a node removed without etcdctl member remove leaves its member
// behind, and no node's own health check ever sees it. With three healthy
// nodes and that member, etcd has four voters and needs three, so
// restarting any one node loses quorum. Learners do not vote.
func TestCheckEtcdQuorumViaEtcdctl_CountsEtcdsOwnMembers(t *testing.T) {
	cluster := []string{"cp-1", "cp-2", "cp-3"}
	for _, tc := range []struct {
		name    string
		members []string
		// refused is what the reason for refusing to restart cp-1 must
		// contain, or "" when it may go ahead.
		refused string
		total   int
	}{{
		name:    "one member per control-plane node",
		members: cluster,
		total:   3,
	}, {
		name:    "a member left behind by a removed node",
		members: append(slices.Clone(cluster), "cp-old"),
		refused: "etcd also counts members no healthy control-plane node runs: cp-old at https://10.0.0.13:2380",
		total:   4,
	}, {
		name:    "a member added but never started",
		members: append(slices.Clone(cluster), ""),
		refused: "an unstarted member at https://10.0.0.13:2380",
		total:   4,
	}, {
		name:    "a learner",
		members: append(slices.Clone(cluster), "learner:cp-4"),
		total:   3,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			c := newEtcdTestClient(cluster...)
			nodes := []corev1.Node{testNode("cp-1"), testNode("cp-2"), testNode("cp-3")}
			completeEtcdChecks(t, c, nodes)
			output := func(ctx context.Context, job *batchv1.Job, container string) (string, error) {
				if container == etcdctlMembersContainer {
					return etcdMembersOutput(job.Spec.Template.Spec.NodeName, tc.members...), nil
				}
				return roomyEtcd(ctx, job, container)
			}

			done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, output, nodes, "")
			if err != nil || !done || !status.Healthy {
				t.Fatalf("done=%v healthy=%v err=%v reason %q, want a healthy verdict", done, status.Healthy, err, status.Reason)
			}
			if status.TotalMembers != tc.total || status.HealthyMembers != 3 {
				t.Errorf("members %d healthy %d, want %d and 3", status.TotalMembers, status.HealthyMembers, tc.total)
			}
			ok, why := status.ToleratesLosing([]string{"cp-1"})
			switch {
			case tc.refused == "" && !ok:
				t.Errorf("refused to restart cp-1: %s", why)
			case tc.refused != "" && (ok || !strings.Contains(why, tc.refused)):
				t.Errorf("tolerates=%v reason %q, want a refusal containing %q", ok, why, tc.refused)
			}
		})
	}

	t.Run("a member list that cannot be read refuses", func(t *testing.T) {
		ctx := context.Background()
		c := newEtcdTestClient(cluster...)
		nodes := []corev1.Node{testNode("cp-1"), testNode("cp-2"), testNode("cp-3")}
		completeEtcdChecks(t, c, nodes)
		output := func(ctx context.Context, job *batchv1.Job, container string) (string, error) {
			if container == etcdctlMembersContainer && job.Spec.Template.Spec.NodeName == "cp-2" {
				return "Error: context deadline exceeded\n", nil
			}
			return roomyEtcd(ctx, job, container)
		}
		done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, output, nodes, "")
		if err != nil || !done || status.Healthy || !strings.Contains(status.Reason, "member list on cp-2") {
			t.Errorf("done=%v healthy=%v err=%v reason %q, want a refusal naming cp-2's member list",
				done, status.Healthy, err, status.Reason)
		}
	})
}

// TestEtcdPodsByNode_OnlyKubeadmsStaticPod: the pod found supplies the
// image, cert paths and data path used on the node, so another pod in
// kube-system carrying etcd's component label is not taken for it.
func TestEtcdPodsByNode_OnlyKubeadmsStaticPod(t *testing.T) {
	ctx := context.Background()
	decoy := func(name, node string, mutate func(*corev1.Pod)) *corev1.Pod {
		pod := testEtcdPod(node, "3.4.0-0")
		pod.Name = name
		mutate(pod)
		return pod
	}
	notMirror := func(p *corev1.Pod) { p.Annotations = nil }
	noTier := func(p *corev1.Pod) { delete(p.Labels, "tier") }
	c := newAdapterTestClient(
		testEtcdPod("cp-1", "3.6.5-0"),
		// Named to list after cp-1's etcd pod, so a decoy that counted
		// would replace it.
		decoy("zz-etcd-backup", "cp-1", notMirror),
		decoy("zz-etcd-defrag", "cp-1", noTier),
		decoy("zz-etcd-backup-2", "cp-2", notMirror),
		decoy("zz-etcd-defrag-2", "cp-2", noTier),
	)

	byNode, err := etcdPodsByNode(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	if pod, ok := byNode["cp-1"]; !ok || pod.Name != "etcd-cp-1" {
		t.Errorf("cp-1 has %q (found %v), want etcd-cp-1", pod.GetName(), ok)
	}
	if pod, ok := byNode["cp-2"]; ok {
		t.Errorf("cp-2 has %s, want no etcd pod: it has only pods that are not kubeadm's", pod.Name)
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

	done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, nodes, "")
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
	if _, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, nodes, ""); err != nil {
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
	if _, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, nodes, ""); err != nil {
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

	done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, nodes, "")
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
	done, status, err := CheckEtcdQuorumViaEtcdctl(context.Background(), c, roomyEtcd, nil, "")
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

	done, _, err := CheckEtcdQuorumViaEtcdctl(context.Background(), c, roomyEtcd, nodes, "uid-cp")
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
					Spec:        batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{NodeName: o.name}}},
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

			done, status, err := CheckEtcdQuorumViaEtcdctl(context.Background(), c, roomyEtcd, nodes, "")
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

	if done, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, nodes, ""); err != nil || done {
		t.Fatalf("pass 1: done=%v err=%v, want jobs created and not done", done, err)
	}

	markJob(t, c, "cp-1", batchv1.JobComplete, time.Now())
	markJob(t, c, "cp-3", batchv1.JobComplete, time.Now())
	if done, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, nodes, ""); err != nil || done {
		t.Fatalf("pass 2: done=%v err=%v, want not done while cp-2 runs", done, err)
	}
	for _, n := range []string{"cp-1", "cp-3"} {
		if !jobExists(t, c, n) {
			t.Fatalf("pass 2 deleted the finished check on %s while cp-2 was still running", n)
		}
	}

	markJob(t, c, "cp-2", batchv1.JobComplete, time.Now())
	done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, nodes, "")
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
			if done, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, nodes, ""); err != nil || done {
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
		if _, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, nodes, ""); err != nil {
			t.Fatal(err)
		}
		markJob(t, c, "cp-1", batchv1.JobComplete, time.Now().Add(-10*time.Minute))
		done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, nodes, "")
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

	if _, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, nodes, ""); err != nil {
		t.Fatal(err)
	}
	markJob(t, c, "cp-1", batchv1.JobComplete, time.Now())
	markJob(t, c, "cp-2", batchv1.JobComplete, time.Now())
	markJob(t, c, "cp-3", batchv1.JobFailed, time.Now())
	done, status, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, nodes, "")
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
