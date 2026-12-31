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
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
)

// testNode returns a Node shaped like a real one from a live cluster -
// in particular with Status.NodeInfo.Architecture populated, which
// BeginBatch needs to look up the pinned artifact checksums.
func testNode(name string) corev1.Node {
	return corev1.Node{
		Name:   name,
		Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{Architecture: "amd64"}},
	}
}

func newAdapterTestClient(objs ...client.Object) client.Client {
	return fake.NewClientBuilder().WithScheme(adapterTestScheme()).WithObjects(objs...).Build()
}

func adapterTestScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = batchv1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	return scheme
}

func jobUpgradeMode(t *testing.T, c client.Client, nodeName, targetVersion string) string {
	t.Helper()
	return jobEnv(t, c, nodeName, targetVersion, "", "UPGRADE_MODE")
}

func jobEnv(
	t *testing.T,
	c client.Client,
	nodeName, targetVersion string,
	stage upgradev1alpha1.UpgradeStage,
	name string,
) string {
	t.Helper()
	var job batchv1.Job
	key := client.ObjectKey{Namespace: ExecutorNamespace, Name: jobNameFor(nodeName, targetVersion, stage)}
	if err := c.Get(context.Background(), key, &job); err != nil {
		t.Fatalf("expected job to exist: %v", err)
	}
	for _, env := range job.Spec.Template.Spec.Containers[0].Env {
		if env.Name == name {
			return env.Value
		}
	}
	t.Fatalf("%s env var not found on job", name)
	return ""
}

func TestAdapter_Precheck_WorkerGroupSkipsEtcdCheck(t *testing.T) {
	// No CP nodes seeded at all, and no RestConfig - if a worker group's
	// Precheck tried to run the etcd-quorum check, this would fail.
	c := newAdapterTestClient()
	a := &Adapter{}
	group := &upgradev1alpha1.NodeGroupUpgrade{
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Role: upgradev1alpha1.RoleWorker},
	}
	uc := provider.UpgradeContext{Client: c, Group: group}

	ready, _, err := a.Precheck(context.Background(), uc)
	if err != nil {
		t.Fatalf("Precheck: %v", err)
	}
	if !ready {
		t.Errorf("expected a worker group to be ready (no control-plane nodes to gate on, etcd check not applicable)")
	}
}

// TestAdapter_Precheck_WaitsForAnUpgradeJobOfADeletedGroup: a group deleted
// mid-upgrade leaves its upgrade Job running, and the group recreated in
// its place must not start another node until that Job is done. Its own
// Jobs, finished ones, read-only checks and Jobs on nodes outside the group
// do not hold it.
func TestAdapter_Precheck_WaitsForAnUpgradeJobOfADeletedGroup(t *testing.T) {
	ctx := context.Background()
	group := &upgradev1alpha1.NodeGroupUpgrade{
		UID:  "new",
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Role: upgradev1alpha1.RoleWorker, Nodes: []string{"w1", "w2"}},
	}
	upgradeJob := func(node, owner string, done bool) *batchv1.Job {
		j := buildUpgradeJob(node, "v1.32.13", "", stepsFor("", false), pinnedChecksums{})
		j.Labels[groupUIDLabel] = owner
		if done {
			j.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
		}
		return j
	}
	preflight := buildPreflightJob("w2", "v1.32.13", "node", pinnedChecksums{}, "")
	preflight.Labels[groupUIDLabel] = "old"

	for name, tc := range map[string]struct {
		jobs     []client.Object
		wantWait bool
	}{
		"running for a deleted group":    {jobs: []client.Object{upgradeJob("w2", "old", false)}, wantWait: true},
		"running for this group":         {jobs: []client.Object{upgradeJob("w2", "new", false)}},
		"finished for a deleted group":   {jobs: []client.Object{upgradeJob("w2", "old", true)}},
		"running on a node outside it":   {jobs: []client.Object{upgradeJob("w9", "old", false)}},
		"a preflight of a deleted group": {jobs: []client.Object{preflight}},
	} {
		t.Run(name, func(t *testing.T) {
			uc := provider.UpgradeContext{Client: newAdapterTestClient(tc.jobs...), Group: group}
			ready, reason, err := (&Adapter{}).Precheck(ctx, uc)
			if err != nil {
				t.Fatal(err)
			}
			if ready == tc.wantWait {
				t.Fatalf("ready=%v reason=%q, want waiting=%v", ready, reason, tc.wantWait)
			}
			if tc.wantWait && !strings.Contains(reason, "w2") {
				t.Errorf("reason %q does not name the node", reason)
			}
		})
	}
}

func TestAdapter_Precheck_ControlPlaneGroupRequiresRestConfig(t *testing.T) {
	c := newAdapterTestClient()
	a := &Adapter{}
	group := &upgradev1alpha1.NodeGroupUpgrade{
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Role: upgradev1alpha1.RoleControlPlane},
	}
	uc := provider.UpgradeContext{Client: c, Group: group} // RestConfig deliberately nil

	if _, _, err := a.Precheck(context.Background(), uc); err == nil {
		t.Fatalf("expected Precheck to fail loudly when RestConfig is missing for a control-plane group")
	}
}

// TestAdapter_Precheck_ExternalEtcd: with an external etcd no control-plane
// node runs an etcd pod, so a control-plane batch is gated on the API
// servers reaching etcd alone, and starts. A stacked etcd still waits for
// each node's own etcd pod to check, and a ClusterConfiguration that cannot
// be read stops the batch with the reason.
func TestAdapter_Precheck_ExternalEtcd(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz/etcd" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)
	node := testNode("cp-1")
	node.Labels = map[string]string{k8sutil.ControlPlaneLabelKey: ""}
	node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	node.Status.Addresses = []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "127.0.0.1"}}
	apiServer := &corev1.Pod{
		Name: "kube-apiserver-cp-1", Namespace: "kube-system",
		Labels: map[string]string{"component": "kube-apiserver"},
		Annotations: map[string]string{
			corev1.MirrorPodAnnotationKey:                                     "hash",
			"kubeadm.kubernetes.io/kube-apiserver.advertise-address.endpoint": strings.TrimPrefix(srv.URL, "https://"),
		},
		Spec: corev1.PodSpec{NodeName: "cp-1"},
	}
	external := "apiVersion: kubeadm.k8s.io/v1beta4\nkind: ClusterConfiguration\nkubernetesVersion: v1.30.14\n" +
		"etcd:\n  external:\n    endpoints: [\"https://10.0.0.50:2379\"]\n" +
		"    caFile: /etc/etcd/ca.crt\n    certFile: /etc/etcd/client.crt\n    keyFile: /etc/etcd/client.key\n"

	for _, tc := range []struct {
		name, config string
		wantReady    bool
		wantReason   string
	}{
		{"external etcd", external, true, ""},
		{"stacked etcd", testClusterConfiguration, false, "etcd pod"},
		{"unreadable configuration", "etcd: [", false, "cannot read the ClusterConfiguration"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cm := kubeadmConfig()
			cm.Data["ClusterConfiguration"] = tc.config
			c := newAdapterTestClient(node.DeepCopy(), apiServer.DeepCopy(), cm)
			uc := provider.UpgradeContext{
				Client: c, Group: preflightGroup(upgradev1alpha1.RoleControlPlane, "cp-1"),
				RestConfig: &rest.Config{Host: srv.URL, Insecure: true},
			}
			ready, reason, err := (&Adapter{}).Precheck(context.Background(), uc)
			if err != nil {
				t.Fatalf("Precheck: %v", err)
			}
			if ready != tc.wantReady || !strings.Contains(reason, tc.wantReason) {
				t.Errorf("ready = %v, reason %q; want ready = %v, reason containing %q",
					ready, reason, tc.wantReady, tc.wantReason)
			}
		})
	}
}

func TestAdapter_BeginBatch_FirstControlPlaneNodeUsesApply(t *testing.T) {
	c := newAdapterTestClient()
	a := &Adapter{}
	group := &upgradev1alpha1.NodeGroupUpgrade{
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Role: upgradev1alpha1.RoleControlPlane},
	}
	uc := provider.UpgradeContext{Client: c, Group: group, TargetVersion: "v1.30.0"}

	err := a.BeginBatch(context.Background(), uc, []corev1.Node{testNode("cp-1")})
	if err != nil {
		t.Fatalf("BeginBatch: %v", err)
	}

	if mode := jobUpgradeMode(t, c, "cp-1", "v1.30.0"); mode != "apply" {
		t.Errorf("expected first control-plane node to use 'apply', got: %s", mode)
	}
}

func TestAdapter_BeginBatch_SubsequentControlPlaneNodeUsesNode(t *testing.T) {
	c := newAdapterTestClient()
	a := &Adapter{}
	completedAt := metav1.Now()
	group := &upgradev1alpha1.NodeGroupUpgrade{
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Role: upgradev1alpha1.RoleControlPlane},
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{
			NodeProgress: []upgradev1alpha1.NodeProgress{
				{Name: "cp-1", Phase: "Ready", ToVersion: "v1.30.0", CompletedAt: &completedAt},
			},
		},
	}
	uc := provider.UpgradeContext{Client: c, Group: group, TargetVersion: "v1.30.0"}

	err := a.BeginBatch(context.Background(), uc, []corev1.Node{testNode("cp-2")})
	if err != nil {
		t.Fatalf("BeginBatch: %v", err)
	}

	if mode := jobUpgradeMode(t, c, "cp-2", "v1.30.0"); mode != "node" {
		t.Errorf("expected subsequent control-plane node to use 'node', got: %s", mode)
	}
}

// TestAdapter_BeginBatch_PassedOverNodesDoNotCountAsApply: a node passed
// over as already at the target, such as one whose kubelet was upgraded
// out of band, or deferred to a later pass, had no components upgraded by
// the group, so "kubeadm upgrade apply" has not run and the next node runs
// it. Given "node" instead, every node would find nothing to upgrade to.
func TestAdapter_BeginBatch_PassedOverNodesDoNotCountAsApply(t *testing.T) {
	completedAt := metav1.Now()
	for _, phase := range []string{"AlreadyAtTarget", "Deferred"} {
		t.Run(phase, func(t *testing.T) {
			c := newAdapterTestClient()
			group := &upgradev1alpha1.NodeGroupUpgrade{
				Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Role: upgradev1alpha1.RoleControlPlane},
				Status: upgradev1alpha1.NodeGroupUpgradeStatus{
					Stage: upgradev1alpha1.StageControlPlaneComponents,
					NodeProgress: []upgradev1alpha1.NodeProgress{
						{Name: "cp-1", Phase: phase, ToVersion: "v1.30.0", CompletedAt: &completedAt},
					},
				},
			}
			uc := provider.UpgradeContext{Client: c, Group: group, TargetVersion: "v1.30.0"}
			if err := (&Adapter{}).BeginBatch(context.Background(), uc, []corev1.Node{testNode("cp-2")}); err != nil {
				t.Fatalf("BeginBatch: %v", err)
			}
			if mode := jobEnv(t, c, "cp-2", "v1.30.0", upgradev1alpha1.StageControlPlaneComponents,
				"UPGRADE_MODE"); mode != "apply" {
				t.Errorf("UPGRADE_MODE = %q, want apply", mode)
			}
		})
	}
}

func TestAdapter_BeginBatch_WorkerNeverUsesApply(t *testing.T) {
	c := newAdapterTestClient()
	a := &Adapter{}
	group := &upgradev1alpha1.NodeGroupUpgrade{
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Role: upgradev1alpha1.RoleWorker},
	}
	uc := provider.UpgradeContext{Client: c, Group: group, TargetVersion: "v1.30.0"}

	err := a.BeginBatch(context.Background(), uc, []corev1.Node{testNode("worker-1")})
	if err != nil {
		t.Fatalf("BeginBatch: %v", err)
	}

	if mode := jobUpgradeMode(t, c, "worker-1", "v1.30.0"); mode != "node" {
		t.Errorf("expected worker node to never use apply, got: %s", mode)
	}
}

func TestAdapter_BeginBatch_IdempotentOnRetry(t *testing.T) {
	c := newAdapterTestClient()
	a := &Adapter{}
	group := &upgradev1alpha1.NodeGroupUpgrade{
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Role: upgradev1alpha1.RoleWorker},
	}
	uc := provider.UpgradeContext{Client: c, Group: group, TargetVersion: "v1.30.0"}
	batch := []corev1.Node{testNode("worker-1")}

	if err := a.BeginBatch(context.Background(), uc, batch); err != nil {
		t.Fatalf("first BeginBatch: %v", err)
	}
	if err := a.BeginBatch(context.Background(), uc, batch); err != nil {
		t.Fatalf("second BeginBatch should be a no-op, got error: %v", err)
	}
}

func TestAdapter_PollBatch_MapsJobConditions(t *testing.T) {
	completeJob := &batchv1.Job{
		Name: jobNameFor("done-node", "v1.30.0", ""), Namespace: ExecutorNamespace,
		Spec: batchv1.JobSpec{
			TTLSecondsAfterFinished: ptr.To(int32(600)),
			Template:                corev1.PodTemplateSpec{Spec: corev1.PodSpec{NodeName: "done-node"}},
		},
		Status: batchv1.JobStatus{
			Conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}},
		},
	}
	failedJob := &batchv1.Job{
		Name: jobNameFor("failed-node", "v1.30.0", ""), Namespace: ExecutorNamespace,
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{NodeName: "failed-node"}}},
		Status: batchv1.JobStatus{
			Conditions: []batchv1.JobCondition{
				{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Message: "boom"},
			},
		},
	}
	runningJob := &batchv1.Job{
		Name: jobNameFor("running-node", "v1.30.0", ""), Namespace: ExecutorNamespace,
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{NodeName: "running-node"}}},
	}

	c := newAdapterTestClient(completeJob, failedJob, runningJob)
	a := &Adapter{}
	uc := provider.UpgradeContext{Client: c, TargetVersion: "v1.30.0"}

	batch := []corev1.Node{
		{Name: "done-node"},
		{Name: "failed-node"},
		{Name: "running-node"},
	}

	results, err := a.PollBatch(context.Background(), uc, batch)
	if err != nil {
		t.Fatalf("PollBatch: %v", err)
	}

	want := map[string]provider.NodePhase{
		"done-node":    provider.NodePhaseUpgraded,
		"failed-node":  provider.NodePhaseFailed,
		"running-node": provider.NodePhaseInProgress,
	}
	for _, r := range results {
		if r.Phase != want[r.NodeName] {
			t.Errorf("node %q: got phase %v, want %v", r.NodeName, r.Phase, want[r.NodeName])
		}
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(completeJob), completeJob); err != nil {
		t.Fatal(err)
	}
	if ttl := completeJob.Spec.TTLSecondsAfterFinished; ttl == nil || *ttl != 600 {
		t.Errorf("completed upgrade job TTL = %v, want its 600s kept", ttl)
	}
}

// TestAdapter_AJobOfAnotherNodeIsNotThisNodes: executor Jobs are found by
// a name derived from the node and step. Should another node's Job ever
// hold that name, its result must not be taken as this node's: each place
// that looks a Job up by name refuses it, naming both nodes.
func TestAdapter_AJobOfAnotherNodeIsNotThisNodes(t *testing.T) {
	ctx := context.Background()
	// misplaced returns job, finished, as if it ran on node other.
	misplaced := func(job *batchv1.Job, other string) *batchv1.Job {
		job.Spec.Template.Spec.NodeName = other
		job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
		return job
	}
	const wantSaid = `runs on node "elsewhere"`

	t.Run("preflight", func(t *testing.T) {
		job := misplaced(buildPreflightJob("w-1", preflightTarget, "node", pinnedChecksums{}, ""), "elsewhere")
		c := newAdapterTestClient(nodeAt("w-1", "v1.30.14"), kubeadmConfig(), job)
		uc := provider.UpgradeContext{Client: c, Log: logr.Discard(),
			Group: preflightGroup(upgradev1alpha1.RoleWorker, "w-1"), TargetVersion: preflightTarget}
		done, failure, err := (&Adapter{}).Preflight(ctx, uc)
		if err != nil || !done || !strings.Contains(failure, wantSaid) {
			t.Errorf("got (%v, %q, %v), want a refusal saying %s", done, failure, err, wantSaid)
		}
	})
	t.Run("upgrade poll", func(t *testing.T) {
		job := misplaced(buildUpgradeJob("w-1", "v1.31.14", "", upgradeSteps{kubeadmMode: "node", kubelet: true},
			pinnedChecksums{}), "elsewhere")
		c := newAdapterTestClient(job)
		uc := provider.UpgradeContext{Client: c, Log: logr.Discard(), TargetVersion: "v1.31.14"}
		results, err := (&Adapter{}).PollBatch(ctx, uc, []corev1.Node{testNode("w-1")})
		if err != nil || len(results) != 1 || results[0].Phase != provider.NodePhaseFailed ||
			!strings.Contains(results[0].Error.Error(), wantSaid) {
			t.Errorf("got %+v (%v), want w-1 failed saying %s", results, err, wantSaid)
		}
	})
	t.Run("upgrade start", func(t *testing.T) {
		job := buildUpgradeJob("w-1", "v1.31.14", "", upgradeSteps{kubeadmMode: "node", kubelet: true}, pinnedChecksums{})
		c := newAdapterTestClient(misplaced(job.DeepCopy(), "elsewhere"))
		uc := provider.UpgradeContext{Client: c, Log: logr.Discard(), TargetVersion: "v1.31.14"}
		job.Labels[groupUIDLabel] = "uid-mine"
		if err := createOrClaimJob(ctx, uc, job); err == nil || !strings.Contains(err.Error(), wantSaid) {
			t.Errorf("err = %v, want one saying %s", err, wantSaid)
		}
	})
	t.Run("etcd check", func(t *testing.T) {
		job := misplaced(buildEtcdctlHealthCheckJob("cp-1", testEtcdPod("cp-1", "3.6.5-0")), "elsewhere")
		job.Annotations = map[string]string{createdAtAnnotation: time.Now().UTC().Format(time.RFC3339)}
		c := newEtcdTestClient("cp-1")
		if err := c.Create(ctx, job); err != nil {
			t.Fatal(err)
		}
		_, _, err := CheckEtcdQuorumViaEtcdctl(ctx, c, roomyEtcd, []corev1.Node{testNode("cp-1")}, "")
		if err == nil || !strings.Contains(err.Error(), wantSaid) {
			t.Errorf("err = %v, want one saying %s", err, wantSaid)
		}
	})
	t.Run("etcd snapshot", func(t *testing.T) {
		file := etcdSnapshotFileName(snapshotName, "v1.33.2")
		job := misplaced(buildEtcdSnapshotJob("cp-1", file, snapshotName+"-", testEtcdPod("cp-1", "3.6.5-0")), "elsewhere")
		c := newEtcdTestClient("cp-1")
		if err := c.Create(ctx, job); err != nil {
			t.Fatal(err)
		}
		a := &Adapter{output: fixedOutput(etcdutlStatus)}
		done, snapshots, failure, err := a.SnapshotEtcd(ctx, snapshotContext(c, "cp-1"), snapshotName)
		if err != nil || !done || snapshots != nil || !strings.Contains(failure, wantSaid) {
			t.Errorf("got (%v, %v, %q, %v), want a failure saying %s", done, snapshots, failure, err, wantSaid)
		}
	})
}

// TestExecutorJobNames_CarryA64BitHash: a Job name is the only link from a
// node and step to its Job, so it carries 64 bits of hash, and differs for
// each node, target, stage and kind of Job.
func TestExecutorJobNames_CarryA64BitHash(t *testing.T) {
	names := map[string]string{
		"upgrade":   jobNameFor("w-1", "v1.31.14", ""),
		"stage":     jobNameFor("w-1", "v1.31.14", upgradev1alpha1.StageKubelet),
		"target":    jobNameFor("w-1", "v1.32.13", ""),
		"node":      jobNameFor("w-2", "v1.31.14", ""),
		"preflight": preflightJobName("w-1", "v1.31.14"),
		"etcdctl":   etcdctlCheckJobName("w-1"),
		"snapshot":  etcdSnapshotJobName("w-1", "up-1234abcd-v1.31.14.db"),
	}
	hash := regexp.MustCompile(`^kuo-[a-z-]+-([0-9a-f]+)$`)
	seen := map[string]string{}
	for what, name := range names {
		m := hash.FindStringSubmatch(name)
		if m == nil || len(m[1]) != 16 {
			t.Errorf("%s job name %q does not end in 64 bits of hex", what, name)
		}
		if other, dup := seen[name]; dup {
			t.Errorf("%s and %s jobs share the name %s", what, other, name)
		}
		seen[name] = what
	}
}

// TestExecutorJobNames_StayTheSameAcrossReleases: a manager upgraded
// mid-upgrade finds the Jobs the one before it started by these names,
// and one named differently is a second Job for the same step. A node's
// executor Jobs and their pods are also found by the node label, which
// keeps a second Job off the node whatever it is named (see
// executorBusy), so every kind of executor Job and its pods carry it,
// under a key that stays the same. Both are fixed here so that a change
// to them is a decision, made with a way to find the earlier ones,
// rather than a side effect.
func TestExecutorJobNames_StayTheSameAcrossReleases(t *testing.T) {
	if nodeNameLabel != "upgrade.ningendo7.github.io/node" {
		t.Errorf("node label key %q, want upgrade.ningendo7.github.io/node", nodeNameLabel)
	}
	etcdPod := testEtcdPod("cp-1", "3.6.5-0")
	for kind, job := range map[string]*batchv1.Job{
		"upgrade":   buildUpgradeJob("cp-1", "v1.31.14", "", upgradeSteps{kubelet: true}, pinnedChecksums{}),
		"preflight": buildPreflightJob("cp-1", "v1.31.14", "node", pinnedChecksums{}, ""),
		"etcdctl":   buildEtcdctlHealthCheckJob("cp-1", etcdPod),
		"snapshot":  buildEtcdSnapshotJob("cp-1", "up-1234abcd-v1.31.14.db", "up-1234abcd-", etcdPod),
	} {
		if job.Labels[nodeNameLabel] != "cp-1" || job.Spec.Template.Labels[nodeNameLabel] != "cp-1" {
			t.Errorf("%s job labels %v, its pods' %v; want both to name node cp-1 under %s",
				kind, job.Labels, job.Spec.Template.Labels, nodeNameLabel)
		}
	}

	for got, want := range map[string]string{
		jobNameFor("w-1", "v1.31.14", ""):                                           "kuo-upgrade-eb9a6bd2abaf3dc9",
		jobNameFor("cp-1", "v1.31.14", upgradev1alpha1.StageControlPlaneComponents): "kuo-upgrade-ca4bb0e9c44370d9",
		jobNameFor("cp-1", "v1.31.14", upgradev1alpha1.StageKubelet):                "kuo-upgrade-43b9ddb66d587196",
		preflightJobName("w-1", "v1.31.14"):                                         "kuo-preflight-f2a1af0e0704f1ec",
		etcdctlCheckJobName("cp-1"):                                                 "kuo-etcdctl-a94c2ad7bb9a6a22",
		etcdSnapshotJobName("cp-1", "up-1234abcd-v1.31.14.db"):                      "kuo-etcd-snapshot-cf5783dfe7676da6",
	} {
		if got != want {
			t.Errorf("job name %s, want %s", got, want)
		}
	}
}

// TestSlimJob_KeepsWhatIsReadFromTheCache: every reader of a cached
// executor Job answers the same on the cache's slim copy as on the whole
// Job, for each kind of Job, and of the pod template, with its
// environment, ClusterConfiguration and volumes, the copy keeps nothing
// else.
func TestSlimJob_KeepsWhatIsReadFromTheCache(t *testing.T) {
	etcdPod := testEtcdPod("cp-1", "3.6.5-0")
	sums, err := pinnedSumsFor(preflightTarget, testNode("cp-1"))
	if err != nil {
		t.Fatal(err)
	}
	clusterConfig := strings.Repeat("apiServer:\n  extraArgs:\n    audit-log-maxage: \"30\"\n", 40)
	created := time.Now().Add(-time.Minute)
	for kind, job := range map[string]*batchv1.Job{
		"upgrade": buildUpgradeJob("cp-1", preflightTarget, "", upgradeSteps{kubelet: true}, sums),
		"control-plane components": buildUpgradeJob("cp-1", preflightTarget, upgradev1alpha1.StageControlPlaneComponents,
			upgradeSteps{}, sums),
		"preflight": buildPreflightJob("cp-1", preflightTarget, "apply", sums, clusterConfig),
		"etcdctl":   buildEtcdctlHealthCheckJob("cp-1", etcdPod),
		"snapshot":  buildEtcdSnapshotJob("cp-1", "up-1234abcd-v1.31.14.db", "up-1234abcd-", etcdPod),
	} {
		job.UID = "uid-1"
		job.Labels[groupUIDLabel] = "group-uid"
		job.Annotations = map[string]string{createdAtAnnotation: created.UTC().Format(time.RFC3339)}
		job.ManagedFields = []metav1.ManagedFieldsEntry{{Manager: "kube-controller-manager"}}
		completedAt := metav1.Now()
		job.Status = batchv1.JobStatus{
			Conditions:     []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}},
			CompletionTime: &completedAt,
		}
		out, err := SlimJob(job.DeepCopy())
		if err != nil {
			t.Fatal(err)
		}
		slim, ok := out.(*batchv1.Job)
		if !ok {
			t.Fatalf("%s: SlimJob returned %T", kind, out)
		}

		if jobNode(slim) != jobNode(job) || checkJobNode(slim, "cp-1") != nil {
			t.Errorf("%s: cached copy runs on %q, want %q", kind, jobNode(slim), jobNode(job))
		}
		if readOnlyJob(slim) != readOnlyJob(job) {
			t.Errorf("%s: cached copy read-only %v, want %v", kind, readOnlyJob(slim), readOnlyJob(job))
		}
		cutoff := created.Add(time.Hour)
		if jobConditionState(slim) != jobConditionState(job) || createdBefore(slim, cutoff) != createdBefore(job, cutoff) {
			t.Errorf("%s: cached copy's state or age differs from the Job's", kind)
		}
		if !reflect.DeepEqual(slim.Status, job.Status) || !reflect.DeepEqual(slim.Labels, job.Labels) ||
			!reflect.DeepEqual(slim.Annotations, job.Annotations) || slim.UID != job.UID ||
			!reflect.DeepEqual(slim.Spec.TTLSecondsAfterFinished, job.Spec.TTLSecondsAfterFinished) {
			t.Errorf("%s: cached copy lost its status, labels, annotations, UID or TTL: %+v", kind, slim)
		}
		if slim.ManagedFields != nil {
			t.Errorf("%s: cached copy keeps managed fields", kind)
		}
		var names []corev1.Container
		for _, c := range job.Spec.Template.Spec.Containers {
			names = append(names, corev1.Container{Name: c.Name})
		}
		want := corev1.PodTemplateSpec{Spec: corev1.PodSpec{NodeName: "cp-1", Containers: names}}
		if !reflect.DeepEqual(slim.Spec.Template, want) {
			t.Errorf("%s: cached pod template %+v, want only its node and container names", kind, slim.Spec.Template)
		}
	}

	node := &corev1.Node{Name: "n"}
	if out, err := SlimJob(node); err != nil || out != node {
		t.Errorf("SlimJob(Node) = %v, %v; want it passed through", out, err)
	}
}

// missingJobGroup is a worker group whose node w-1 started upgrading
// startedAgo ago.
func missingJobGroup(startedAgo time.Duration) *upgradev1alpha1.NodeGroupUpgrade {
	started := metav1.NewTime(time.Now().Add(-startedAgo))
	return &upgradev1alpha1.NodeGroupUpgrade{
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Role: upgradev1alpha1.RoleWorker},
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{
			NodeProgress: []upgradev1alpha1.NodeProgress{{Name: "w-1", StartedAt: &started}},
		},
	}
}

// TestAdapter_PollBatch_RecreatesMissingJob: a Job deleted mid-upgrade is
// created again, and the node stays in progress instead of failing.
func TestAdapter_PollBatch_RecreatesMissingJob(t *testing.T) {
	c := newAdapterTestClient()
	a := &Adapter{}
	uc := provider.UpgradeContext{Client: c, Group: missingJobGroup(time.Minute), TargetVersion: "v1.31.14"}

	results, err := a.PollBatch(context.Background(), uc, []corev1.Node{testNode("w-1")})
	if err != nil {
		t.Fatalf("PollBatch: %v", err)
	}
	if len(results) != 1 || results[0].Phase != provider.NodePhaseInProgress {
		t.Fatalf("results = %+v, want w-1 in progress", results)
	}
	if mode := jobUpgradeMode(t, c, "w-1", "v1.31.14"); mode != "node" {
		t.Errorf("recreated job UPGRADE_MODE = %q, want node", mode)
	}
}

// executorPod is a pod of executor Job job on node, in phase.
func executorPod(job, node string, phase corev1.PodPhase) *corev1.Pod {
	return &corev1.Pod{
		Name: job + "-abcde", Namespace: ExecutorNamespace,
		Labels: map[string]string{batchv1.JobNameLabel: job, nodeNameLabel: node},
		Status: corev1.PodStatus{Phase: phase},
	}
}

// executorJob is executor Job name on node, with condition cond true, or
// none for one still running.
func executorJob(name, node string, cond batchv1.JobConditionType) *batchv1.Job {
	job := &batchv1.Job{
		Name: name, Namespace: ExecutorNamespace,
		Labels: map[string]string{nodeNameLabel: node},
	}
	if cond != "" {
		job.Status.Conditions = []batchv1.JobCondition{{Type: cond, Status: corev1.ConditionTrue}}
	}
	return job
}

// TestAdapter_PollBatch_MissingJobWaitsForItsPods: while an executor Job
// has not finished on the node, or a pod of one still runs there, no new
// Job is created, so two upgrades never run on the host at once. That pod
// may be the deleted Job's own; the Job may be one named another way, as
// by a manager of another version during an upgrade of the operator, and
// have no pod yet. A Job or pod that has stopped, or is on another node,
// holds nothing up.
func TestAdapter_PollBatch_MissingJobWaitsForItsPods(t *testing.T) {
	name := jobNameFor("w-1", "v1.31.14", "")
	cases := []struct {
		name     string
		obj      client.Object
		wantWait bool
	}{
		{"the deleted Job's pod", executorPod(name, "w-1", corev1.PodRunning), true},
		{"another version's Job's pod", executorPod("kuo-upgrade-0123456789abcdef", "w-1", corev1.PodPending), true},
		{"another version's Job with no pod yet", executorJob("kuo-upgrade-0123456789abcdef", "w-1", ""), true},
		{"a pod that finished", executorPod("kuo-upgrade-0123456789abcdef", "w-1", corev1.PodSucceeded), false},
		{"a Job that finished", executorJob("kuo-upgrade-0123456789abcdef", "w-1", batchv1.JobComplete), false},
		{"a Job that failed", executorJob("kuo-upgrade-0123456789abcdef", "w-1", batchv1.JobFailed), false},
		{"a Job on another node", executorJob(jobNameFor("w-2", "v1.31.14", ""), "w-2", ""), false},
		{"a pod on another node", executorPod(jobNameFor("w-2", "v1.31.14", ""), "w-2", corev1.PodRunning), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newAdapterTestClient(tc.obj)
			a := &Adapter{}
			uc := provider.UpgradeContext{Client: c, Group: missingJobGroup(time.Minute), TargetVersion: "v1.31.14"}

			results, err := a.PollBatch(context.Background(), uc, []corev1.Node{testNode("w-1")})
			if err != nil {
				t.Fatalf("PollBatch: %v", err)
			}
			if len(results) != 1 || results[0].Phase != provider.NodePhaseInProgress {
				t.Fatalf("results = %+v, want w-1 in progress", results)
			}
			var job batchv1.Job
			err = c.Get(context.Background(), client.ObjectKey{Namespace: ExecutorNamespace, Name: name}, &job)
			if created := err == nil; created == tc.wantWait {
				t.Errorf("job created: %v (get err = %v), want %v", created, err, !tc.wantWait)
			}
		})
	}
}

// TestAdapter_BeginBatch_WaitsForAnotherExecutorPodOnTheNode: a batch
// does not start a node's upgrade beside a running pod of another
// executor Job there; the node's other batch members start, and the node
// starts once that pod has stopped. (The Job of that pod is not in the
// client, as after it was deleted without its pods.)
func TestAdapter_BeginBatch_WaitsForAnotherExecutorPodOnTheNode(t *testing.T) {
	other := executorPod("kuo-upgrade-0123456789abcdef", "w-1", corev1.PodRunning)
	c := newAdapterTestClient(other)
	a := &Adapter{}
	ctx := context.Background()
	uc := provider.UpgradeContext{Client: c, Group: missingJobGroup(time.Minute), TargetVersion: "v1.31.14"}
	batch := []corev1.Node{testNode("w-1"), testNode("w-2")}
	exists := func(node string) bool {
		t.Helper()
		var job batchv1.Job
		err := c.Get(ctx, client.ObjectKey{Namespace: ExecutorNamespace, Name: jobNameFor(node, "v1.31.14", "")}, &job)
		if err != nil && !apierrors.IsNotFound(err) {
			t.Fatal(err)
		}
		return err == nil
	}

	if err := a.BeginBatch(ctx, uc, batch); err != nil {
		t.Fatal(err)
	}
	if exists("w-1") || !exists("w-2") {
		t.Fatalf("jobs: w-1 %v, w-2 %v; want only w-2's while another executor pod runs on w-1",
			exists("w-1"), exists("w-2"))
	}

	other.Status.Phase = corev1.PodSucceeded
	if err := c.Status().Update(ctx, other); err != nil {
		t.Fatal(err)
	}
	if err := a.BeginBatch(ctx, uc, batch); err != nil {
		t.Fatal(err)
	}
	if !exists("w-1") {
		t.Error("no job for w-1 once the other executor pod finished")
	}
}

// TestAdapter_PollBatch_MissingJobFailsAfterWindow: a node whose Job keeps
// going missing long after its upgrade started fails rather than looping.
// The window is measured by the operator's own clock: a start that only
// reads old, as after a clock step or a takeover by a replica whose clock
// runs ahead, gets its Job created again first.
func TestAdapter_PollBatch_MissingJobFailsAfterWindow(t *testing.T) {
	c := newAdapterTestClient()
	now := time.Now()
	a := &Adapter{clock: func() time.Time { return now }}
	uc := provider.UpgradeContext{
		Client: c, Group: missingJobGroup(missingJobWindow + time.Minute), TargetVersion: "v1.31.14",
	}
	poll := func() provider.NodeResult {
		t.Helper()
		results, err := a.PollBatch(context.Background(), uc, []corev1.Node{testNode("w-1")})
		if err != nil || len(results) != 1 {
			t.Fatalf("PollBatch: %+v, %v", results, err)
		}
		return results[0]
	}

	if r := poll(); r.Phase != provider.NodePhaseInProgress {
		t.Fatalf("first sight of the missing Job: %+v, want it created again and w-1 in progress", r)
	}
	name := jobNameFor("w-1", "v1.31.14", "")
	if err := c.Delete(context.Background(), &batchv1.Job{Name: name, Namespace: ExecutorNamespace}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(missingJobWindow + time.Minute)
	if r := poll(); r.Phase != provider.NodePhaseFailed || r.Error == nil {
		t.Fatalf("Job missing again past the window: %+v, want w-1 failed with an error", r)
	}
}

// TestAdapter_PollBatch_ReportsWhyTheJobFailed: the failure carries the
// line of executor output that explains it, from the latest failed pod,
// rather than only the Job's "reached the backoff limit".
func TestAdapter_PollBatch_ReportsWhyTheJobFailed(t *testing.T) {
	name := jobNameFor("cp1", "v1.31.14", upgradev1alpha1.StageControlPlaneComponents)
	job := &batchv1.Job{
		Name: name, Namespace: ExecutorNamespace,
		Spec: batchv1.JobSpec{
			TTLSecondsAfterFinished: ptr.To(int32(600)),
			Template:                corev1.PodTemplateSpec{Spec: corev1.PodSpec{NodeName: "cp1"}},
		},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
			Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Message: "Job has reached the specified backoff limit",
		}}},
	}
	failedPod := func(podName, message string, finished time.Time) *corev1.Pod {
		return &corev1.Pod{
			Name:      podName,
			Namespace: ExecutorNamespace,
			Labels:    map[string]string{"job-name": name},
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
				Name: "kubeadm-upgrade",
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 1, Message: message, FinishedAt: metav1.NewTime(finished),
				}},
			}}},
		}
	}
	now := time.Now()
	c := newAdapterTestClient(
		job,
		failedPod(
			"older",
			"[upgrade] Running cluster health checks\nsomething earlier went wrong\n",
			now.Add(-time.Minute),
		),
		failedPod("latest", "[upgrade/staticpods] Writing new Static Pod manifests\n"+
			"[upgrade/apply] FATAL: etcd cluster is not healthy: failed to dial endpoint https://192.168.252.7:2379\n"+
			"To see the stack trace of this error execute with --v=5 or higher\n", now),
	)
	group := &upgradev1alpha1.NodeGroupUpgrade{
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{Stage: upgradev1alpha1.StageControlPlaneComponents},
	}
	uc := provider.UpgradeContext{Client: c, TargetVersion: "v1.31.14", Group: group}

	results, err := (&Adapter{}).PollBatch(
		context.Background(),
		uc,
		[]corev1.Node{{Name: "cp1"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].Phase != provider.NodePhaseFailed || results[0].Error == nil {
		t.Fatalf("got %+v, want one failed result", results)
	}
	msg := results[0].Error.Error()
	if !strings.Contains(msg, "FATAL: etcd cluster is not healthy") {
		t.Errorf("failure %q does not say why the job failed", msg)
	}
	if strings.Contains(msg, "stack trace") || strings.Contains(msg, "earlier") {
		t.Errorf("failure %q picked the wrong line", msg)
	}
	// The status keeps one line; the Job keeps the rest until the upgrade
	// is deleted.
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(job), job); err != nil {
		t.Fatal(err)
	}
	if ttl := job.Spec.TTLSecondsAfterFinished; ttl != nil {
		t.Errorf("failed upgrade job keeps a TTL of %ds, want none so its log stays", *ttl)
	}
}

// TestAdapter_PollBatch_ReportsARolledBackKubeadm: a Job failed by its pod
// failure policy is one whose kubeadm rolled back, and the failure says so
// and why, not which rule of the policy matched.
func TestAdapter_PollBatch_ReportsARolledBackKubeadm(t *testing.T) {
	name := jobNameFor("cp1", "v1.35.11", upgradev1alpha1.StageControlPlaneComponents)
	job := &batchv1.Job{
		Name: name, Namespace: ExecutorNamespace,
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{NodeName: "cp1"}}},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
			Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: batchv1.JobReasonPodFailurePolicy,
			Message: "Container kubeadm-upgrade for pod kube-system/" + name + "-abcde failed with exit code 112 " +
				"matching FailJob rule at index 0",
		}}},
	}
	pod := &corev1.Pod{
		Name: name + "-abcde", Namespace: ExecutorNamespace, Labels: map[string]string{"job-name": name},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name: upgradeContainer,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: kubeadmRolledBackExit,
				Message: "error: error execution phase control-plane: couldn't complete the static pod upgrade\n" +
					"To see the stack trace of this error execute with --v=5 or higher\n" +
					"kubeadm restored the static Pod manifests it had replaced; not retrying\n" +
					"kube-apiserver did not start: Error: unknown flag: --bogus\n",
			}},
		}}},
	}
	group := &upgradev1alpha1.NodeGroupUpgrade{
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{Stage: upgradev1alpha1.StageControlPlaneComponents},
	}
	uc := provider.UpgradeContext{Client: newAdapterTestClient(job, pod), TargetVersion: "v1.35.11", Group: group}

	results, err := (&Adapter{}).PollBatch(context.Background(), uc, []corev1.Node{{Name: "cp1"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].Phase != provider.NodePhaseFailed || results[0].Error == nil {
		t.Fatalf("got %+v, want one failed result", results)
	}
	msg := results[0].Error.Error()
	for _, want := range []string{
		"put back the static Pod manifests", "kube-apiserver did not start: Error: unknown flag: --bogus",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("failure %q does not contain %q", msg, want)
		}
	}
	if strings.Contains(msg, "FailJob rule") {
		t.Errorf("failure %q names the policy rule rather than what happened", msg)
	}
}

// workerGroup is a worker group with the given UID, so its Jobs are
// labelled as its own.
func workerGroup(uid string) *upgradev1alpha1.NodeGroupUpgrade {
	return &upgradev1alpha1.NodeGroupUpgrade{
		Name: "workers", UID: types.UID(uid),
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Role: upgradev1alpha1.RoleWorker},
	}
}

func leftoverJob(owner string, cond batchv1.JobConditionType) *batchv1.Job {
	job := buildUpgradeJob("w1", "v1.31.14", "", stepsFor("", false), pinnedChecksums{})
	job.UID = types.UID("old-job")
	job.Labels[groupUIDLabel] = owner
	if cond != "" {
		job.Status.Conditions = []batchv1.JobCondition{
			{Type: cond, Status: corev1.ConditionTrue, Message: "Job has reached the specified backoff limit"},
		}
	}
	return job
}

// TestAdapter_BeginBatch_LeftoverJobsFromAnotherUpgrade: deleting a failed
// upgrade and creating it again asks for the same Job names. A finished
// Job from the old upgrade must be replaced, not read as the new one's
// result; a running one must be adopted, never run twice on the host.
func TestAdapter_BeginBatch_LeftoverJobsFromAnotherUpgrade(t *testing.T) {
	cases := []struct {
		name         string
		cond         batchv1.JobConditionType
		wantReplaced bool
		wantPhase    provider.NodePhase
	}{
		{"failed job is replaced", batchv1.JobFailed, true, provider.NodePhaseInProgress},
		{"completed job is replaced", batchv1.JobComplete, true, provider.NodePhaseInProgress},
		{"running job is adopted", "", false, provider.NodePhaseInProgress},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			objs := []client.Object{leftoverJob("old-group", tc.cond)}
			if tc.cond == "" {
				// The running Job's pod, which is the one the group adopts.
				objs = append(objs, executorPod(jobNameFor("w1", "v1.31.14", ""), "w1", corev1.PodRunning))
			}
			c := newAdapterTestClient(objs...)
			uc := provider.UpgradeContext{Client: c, TargetVersion: "v1.31.14", Group: workerGroup("new-group")}
			batch := []corev1.Node{testNode("w1")}

			if err := (&Adapter{}).BeginBatch(ctx, uc, batch); err != nil {
				t.Fatalf("BeginBatch: %v", err)
			}
			var job batchv1.Job
			key := client.ObjectKey{Namespace: ExecutorNamespace, Name: jobNameFor("w1", "v1.31.14", "")}
			if err := c.Get(ctx, key, &job); err != nil {
				t.Fatal(err)
			}
			if job.Labels[groupUIDLabel] != "new-group" {
				t.Errorf("job owner = %q, want new-group", job.Labels[groupUIDLabel])
			}
			if replaced := job.UID != "old-job"; replaced != tc.wantReplaced {
				t.Errorf("replaced = %v, want %v", replaced, tc.wantReplaced)
			}

			results, err := (&Adapter{}).PollBatch(ctx, uc, batch)
			if err != nil {
				t.Fatal(err)
			}
			if results[0].Phase != tc.wantPhase {
				t.Errorf("PollBatch phase = %v (%v), want %v", results[0].Phase, results[0].Error, tc.wantPhase)
			}
		})
	}
}

// TestAdapter_PollBatch_RejectsAnotherUpgradesJob: a Job owned by another
// group is never taken as this group's result.
func TestAdapter_PollBatch_RejectsAnotherUpgradesJob(t *testing.T) {
	c := newAdapterTestClient(leftoverJob("old-group", batchv1.JobComplete))
	uc := provider.UpgradeContext{Client: c, TargetVersion: "v1.31.14", Group: workerGroup("new-group")}
	results, err := (&Adapter{}).PollBatch(
		context.Background(),
		uc,
		[]corev1.Node{{Name: "w1"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if results[0].Phase != provider.NodePhaseFailed || !strings.Contains(results[0].Error.Error(), "another upgrade") {
		t.Fatalf("got %v (%v), want a failure naming the other upgrade", results[0].Phase, results[0].Error)
	}
}

// strandedFixture mirrors a pod left behind by a node reboot: it started at
// podStart, the node became Ready again at readyAt, and the kubelet left it
// Pending with an empty waiting state.
func strandedFixture(podStart, readyAt time.Time) (*corev1.Pod, *corev1.Node) {
	start := metav1.NewTime(podStart)
	pod := &corev1.Pod{
		Name: "kuo-upgrade-x-abcde", Namespace: ExecutorNamespace,
		Status: corev1.PodStatus{
			Phase:     corev1.PodPending,
			StartTime: &start,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "kubeadm-upgrade", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}},
			}},
		},
	}
	node := testNode("w1")
	node.Status.Conditions = []corev1.NodeCondition{{
		Type: corev1.NodeReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(readyAt),
	}}
	return pod, &node
}

// TestStrandedByNodeRestart: a pod is stranded once it has been seen
// unstarted since its node came back for strandedPodGrace, timed by the
// operator's clock, so a node clock minutes off either way neither releases
// a pod the moment it is seen nor holds one stranded for many minutes.
func TestStrandedByNodeRestart(t *testing.T) {
	now := time.Now()
	cases := []struct {
		name string
		// podStart and readyAt are by the node's clock.
		podStart, readyAt time.Time
		mutate            func(*corev1.Pod, *corev1.Node)
		// wantAtFirst is the verdict when first seen, want the one after
		// strandedPodGrace of seeing the same.
		wantAtFirst, want bool
	}{
		{name: "node came back, pod never restarted", want: true},
		{name: "node clock 30 minutes behind",
			podStart: now.Add(-36 * time.Minute), readyAt: now.Add(-33 * time.Minute), want: true},
		{name: "node clock 10 minutes ahead",
			podStart: now.Add(4 * time.Minute), readyAt: now.Add(7 * time.Minute), want: true},
		{name: "node has been Ready since before the pod started", mutate: func(p *corev1.Pod, _ *corev1.Node) {
			start := metav1.NewTime(now.Add(-time.Minute))
			p.Status.StartTime = &start
		}},
		{name: "node is not Ready", mutate: func(_ *corev1.Pod, n *corev1.Node) {
			n.Status.Conditions[0].Status = corev1.ConditionFalse
		}},
		{name: "container is running", mutate: func(p *corev1.Pod, _ *corev1.Node) {
			p.Status.Phase = corev1.PodRunning
			p.Status.ContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
		}},
		{name: "pod already being deleted", mutate: func(p *corev1.Pod, _ *corev1.Node) {
			ts := metav1.NewTime(now)
			p.DeletionTimestamp = &ts
		}},
		{name: "pod never started", mutate: func(p *corev1.Pod, _ *corev1.Node) { p.Status.StartTime = nil }},
		{name: "reboot so quick the node stayed Ready: container lost", mutate: func(p *corev1.Pod, n *corev1.Node) {
			n.Status.Conditions[0].LastTransitionTime = metav1.NewTime(now.Add(-time.Hour))
			p.Status.Phase = corev1.PodRunning
			p.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: 137, Reason: "ContainerStatusUnknown",
				Message: "The container could not be located when the pod was terminated",
			}}
		}, wantAtFirst: true, want: true},
		{name: "container lost but the pod already failed", mutate: func(p *corev1.Pod, _ *corev1.Node) {
			p.Status.Phase = corev1.PodFailed
			p.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: 137, Reason: "ContainerStatusUnknown",
			}}
		}},
		{name: "container exited normally", mutate: func(p *corev1.Pod, n *corev1.Node) {
			n.Status.Conditions[0].LastTransitionTime = metav1.NewTime(now.Add(-time.Hour))
			p.Status.Phase = corev1.PodRunning
			p.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: 0, Reason: "Completed",
			}}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.podStart.IsZero() {
				tc.podStart, tc.readyAt = now.Add(-6*time.Minute), now.Add(-3*time.Minute)
			}
			pod, node := strandedFixture(tc.podStart, tc.readyAt)
			if tc.mutate != nil {
				tc.mutate(pod, node)
			}
			a := &Adapter{}
			if got := a.strandedByNodeRestart(pod, node, now); got != tc.wantAtFirst {
				t.Errorf("when first seen: strandedByNodeRestart = %v, want %v", got, tc.wantAtFirst)
			}
			if got := a.strandedByNodeRestart(pod, node, now.Add(strandedPodGrace+time.Second)); got != tc.want {
				t.Errorf("after the grace period: strandedByNodeRestart = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestAdapter_PollBatch_ReleasesPodStrandedByNodeRestart: polling a running
// Job deletes its stranded pod so the Job controller retries the upgrade.
func TestAdapter_PollBatch_ReleasesPodStrandedByNodeRestart(t *testing.T) {
	now := time.Now()
	job := buildUpgradeJob("w1", "v1.31.14", "", stepsFor("", false), pinnedChecksums{})
	pod, node := strandedFixture(now.Add(-6*time.Minute), now.Add(-3*time.Minute))
	pod.Labels = map[string]string{"job-name": job.Name}
	c := newAdapterTestClient(job, pod)
	uc := provider.UpgradeContext{Client: c, TargetVersion: "v1.31.14"}

	clock := now
	a := &Adapter{clock: func() time.Time { return clock }}
	if _, err := a.PollBatch(context.Background(), uc, []corev1.Node{*node}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), &corev1.Pod{}); err != nil {
		t.Fatalf("pod deleted when first seen stranded (err %v), want it given strandedPodGrace", err)
	}
	clock = now.Add(strandedPodGrace + time.Second)
	results, err := a.PollBatch(context.Background(), uc, []corev1.Node{*node})
	if err != nil {
		t.Fatal(err)
	}
	if results[0].Phase != provider.NodePhaseInProgress {
		t.Errorf("phase = %v, want InProgress while the Job retries", results[0].Phase)
	}
	err = c.Get(context.Background(), client.ObjectKeyFromObject(pod), &corev1.Pod{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("stranded pod not deleted (err %v)", err)
	}
}

// TestAdapter_Abandon: deleting a group stops its Jobs that can no longer
// do useful work, and leaves an upgrade Job running on a live node to
// finish, returning its node, which must stay cordoned until then. A
// running preflight or etcd health check Job is stopped even there:
// neither changes anything on the node.
func TestAdapter_Abandon(t *testing.T) {
	ctx := context.Background()
	job := func(node, owner string, cond batchv1.JobConditionType) *batchv1.Job {
		j := buildUpgradeJob(node, "v1.32.13", "", stepsFor("", false), pinnedChecksums{})
		j.Labels[groupUIDLabel] = owner
		if cond != "" {
			j.Status.Conditions = []batchv1.JobCondition{{Type: cond, Status: corev1.ConditionTrue}}
		}
		return j
	}
	node := func(name string, ready corev1.ConditionStatus) *corev1.Node {
		n := testNode(name)
		n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: ready}}
		return &n
	}
	jobs := map[string]*batchv1.Job{
		"finished":         job("done", "mine", batchv1.JobFailed),
		"on a dead node":   job("dead", "mine", ""),
		"on a gone node":   job("gone", "mine", ""),
		"on a live node":   job("live", "mine", ""),
		"of another group": job("other", "theirs", batchv1.JobFailed),
	}
	preflight := buildPreflightJob("live", "v1.32.13", "node", pinnedChecksums{}, "")
	preflight.Labels[groupUIDLabel] = "mine"
	jobs["preflight on a live node"] = preflight
	etcdCheck := buildEtcdctlHealthCheckJob("live", testEtcdPod("live", "3.5.24-0"))
	etcdCheck.Labels[groupUIDLabel] = "mine"
	jobs["etcd health check on a live node"] = etcdCheck
	// A node name may be longer than a label value, so its Jobs' labels
	// cannot carry it whole.
	jobs["on a live node with a long name"] = job(longNodeName, "mine", "")
	longPreflight := buildPreflightJob(longNodeName, "v1.32.13", "node", pinnedChecksums{}, "")
	longPreflight.Labels[groupUIDLabel] = "mine"
	jobs["preflight on a live node with a long name"] = longPreflight
	wantKept := map[string]bool{"on a live node": true, "of another group": true, "on a live node with a long name": true}

	objs := make([]client.Object, 0, 4+len(jobs))
	objs = append(objs,
		node("done", corev1.ConditionTrue),
		node("dead", corev1.ConditionUnknown),
		node("live", corev1.ConditionTrue),
		node(longNodeName, corev1.ConditionTrue),
	)
	for _, j := range jobs {
		objs = append(objs, j)
	}
	c := newAdapterTestClient(objs...)
	uc := provider.UpgradeContext{Client: c, Group: workerGroup("mine")}
	running, err := (&Adapter{}).Abandon(ctx, uc)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(running)
	if want := []string{"live", longNodeName}; !slices.Equal(running, want) {
		t.Errorf("running = %v, want the live nodes whose upgrade Jobs were left %v", running, want)
	}
	for name, j := range jobs {
		err := c.Get(ctx, client.ObjectKeyFromObject(j), &batchv1.Job{})
		if kept := err == nil; kept != wantKept[name] {
			t.Errorf("job %s: kept = %v, want %v (err %v)", name, kept, wantKept[name], err)
		}
	}
}

func TestExplainingLine(t *testing.T) {
	refusal := "no pinned checksum for kubeadm v1.99.0; refusing an unverifiable fetch"
	cases := []struct{ in, want string }{
		{in: "fetching kubeadm\n" + refusal + "\n", want: refusal},
		{
			in:   "a\n[upgrade/node] FATAL: boom\nTo see the stack trace of this error execute with --v=5 or higher",
			want: "[upgrade/node] FATAL: boom",
		},
		{
			in: "\t[WARNING SystemVerification]: mkdir /sys/fs/cgroup/freezer-test: permission denied\n" +
				"error execution phase preflight: [preflight] Some fatal errors occurred:\n" +
				"\t[ERROR SystemVerification]: missing required cgroups: freezer\n" +
				"[preflight] If you know what you are doing, you can make a check non-fatal with " +
				"`--ignore-preflight-errors=...`\n" +
				"To see the stack trace of this error execute with --v=5 or higher",
			want: "[ERROR SystemVerification]: missing required cgroups: freezer",
		},
		{
			in:   "[ERROR Port-6443]: Port 6443 is in use\n[ERROR Swap]: running with swap on is not supported\n",
			want: "[ERROR Port-6443]: Port 6443 is in use; [ERROR Swap]: running with swap on is not supported",
		},
		{
			in: `{"level":"warn","msg":"retrying of unary invoker failed"}` + "\n" +
				"https://127.0.0.1:2379 is unhealthy: failed to commit proposal: context deadline exceeded\n" +
				"Error: unhealthy cluster\n",
			want: "https://127.0.0.1:2379 is unhealthy: failed to commit proposal: context deadline exceeded",
		},
		{in: "", want: ""},
		{in: strings.Repeat("x", 400), want: strings.Repeat("x", 300) + "..."},
		{in: strings.Repeat("x", 299) + "é", want: strings.Repeat("x", 299) + "..."},
		{
			in:   "fetching kubelet\n  0 81.6M    0     0\r 52 81.6M   52 42.4M\r100 81.6M  100 81.6M\n",
			want: "100 81.6M  100 81.6M",
		},
	}
	for _, tc := range cases {
		in, want := tc.in, tc.want
		if got := explainingLine(in); got != want {
			t.Errorf("explainingLine(%.40q) = %q, want %q", in, got, want)
		}
	}
}

// FuzzExplainingLine: whatever a Job printed, the group's status gets one
// line of at most 300 bytes and an ellipsis, as valid UTF-8 as the output
// was, and kubeadm's [ERROR ...] lines whenever it printed any.
func FuzzExplainingLine(f *testing.F) {
	for _, seed := range []string{
		"", "fetching kubeadm\nno pinned checksum\n", "[ERROR Swap]: on\n[ERROR Port-6443]: in use\n",
		"a\n[upgrade/node] FATAL: boom\nTo see the stack trace of this error execute with --v=5 or higher",
		"https://127.0.0.1:2379 is unhealthy: failed to commit proposal\nError: unhealthy cluster\n",
		strings.Repeat("x", 299) + "é", strings.Repeat("[ERROR Swap]: é\n", 30), "\r\n\r\n", "0\r0",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, output string) {
		got := explainingLine(output)
		if len(got) > 300+len("...") {
			t.Fatalf("explainingLine gave %d bytes, want at most 303", len(got))
		}
		if strings.ContainsAny(got, "\n\r") {
			t.Fatalf("explainingLine gave more than one line: %q", got)
		}
		if utf8.ValidString(output) && !utf8.ValidString(got) {
			t.Fatalf("explainingLine(%q) = %q, not valid UTF-8", output, got)
		}
		hasError := false
		for line := range strings.SplitSeq(output, "\n") {
			hasError = hasError || strings.HasPrefix(strings.TrimSpace(line), "[ERROR")
		}
		if hasError && !strings.HasPrefix(got, "[ERROR") {
			t.Fatalf("explainingLine(%q) = %q, want kubeadm's [ERROR] lines", output, got)
		}
	})
}

func TestAdapter_StagesControlPlane(t *testing.T) {
	if !provider.StagesControlPlane(&Adapter{}) {
		t.Fatal("expected the kubeadm adapter to upgrade control-plane groups in two stages")
	}
}

// TestAdapter_BeginBatch_ComponentsThenKubeletStage walks one control-plane
// node through both stages: the components Job runs kubeadm apply only,
// and the later kubelet Job is a separate Job that runs no kubeadm, even
// though the components Job still exists.
func TestAdapter_BeginBatch_ComponentsThenKubeletStage(t *testing.T) {
	c := newAdapterTestClient()
	a := &Adapter{}
	group := &upgradev1alpha1.NodeGroupUpgrade{
		Spec:   upgradev1alpha1.NodeGroupUpgradeSpec{Role: upgradev1alpha1.RoleControlPlane},
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{Stage: upgradev1alpha1.StageControlPlaneComponents},
	}
	uc := provider.UpgradeContext{Client: c, Group: group, TargetVersion: "v1.30.0"}
	batch := []corev1.Node{testNode("cp-1")}

	if err := a.BeginBatch(context.Background(), uc, batch); err != nil {
		t.Fatalf("components BeginBatch: %v", err)
	}
	stage := upgradev1alpha1.StageControlPlaneComponents
	if got := jobEnv(t, c, "cp-1", "v1.30.0", stage, "UPGRADE_MODE"); got != "apply" {
		t.Errorf("components stage UPGRADE_MODE = %q, want apply", got)
	}
	if got := jobEnv(t, c, "cp-1", "v1.30.0", stage, "UPGRADE_KUBELET"); got != "false" {
		t.Errorf("components stage UPGRADE_KUBELET = %q, want false", got)
	}

	// The kubelet stage starts once the components stage is done.
	var components batchv1.Job
	key := client.ObjectKey{Namespace: ExecutorNamespace, Name: jobNameFor("cp-1", "v1.30.0", stage)}
	if err := c.Get(context.Background(), key, &components); err != nil {
		t.Fatal(err)
	}
	components.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	if err := c.Status().Update(context.Background(), &components); err != nil {
		t.Fatal(err)
	}

	group.Status.Stage = upgradev1alpha1.StageKubelet
	if err := a.BeginBatch(context.Background(), uc, batch); err != nil {
		t.Fatalf("kubelet BeginBatch: %v", err)
	}
	stage = upgradev1alpha1.StageKubelet
	if got := jobEnv(t, c, "cp-1", "v1.30.0", stage, "UPGRADE_MODE"); got != "none" {
		t.Errorf("kubelet stage UPGRADE_MODE = %q, want none", got)
	}
	if got := jobEnv(t, c, "cp-1", "v1.30.0", stage, "UPGRADE_KUBELET"); got != "true" {
		t.Errorf("kubelet stage UPGRADE_KUBELET = %q, want true", got)
	}

	results, err := a.PollBatch(context.Background(), uc, batch)
	if err != nil {
		t.Fatalf("PollBatch: %v", err)
	}
	if len(results) != 1 || results[0].Phase != provider.NodePhaseInProgress {
		t.Errorf("expected the kubelet stage to poll its own (still running) Job, got %+v", results)
	}
}

func TestAdapter_Verify_ComponentsStageRequiresRestConfig(t *testing.T) {
	c := newAdapterTestClient()
	a := &Adapter{}
	group := &upgradev1alpha1.NodeGroupUpgrade{
		Spec:   upgradev1alpha1.NodeGroupUpgradeSpec{Role: upgradev1alpha1.RoleControlPlane},
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{Stage: upgradev1alpha1.StageControlPlaneComponents},
	}
	uc := provider.UpgradeContext{Client: c, Group: group, TargetVersion: "v1.30.0"}
	if _, _, err := a.Verify(context.Background(), uc); err == nil {
		t.Fatal("expected Verify to fail loudly without a RestConfig, not pass the components stage unchecked")
	}
}

// TestAdapter_Postcheck: after a hop, a control-plane group passes only
// when its API server serves the target, reports etcd healthy, and the
// kube-proxy and CoreDNS add-ons have rolled out. A kube-proxy pod that
// cannot start because its node is down does not hold it, nor does an
// add-on the cluster does not run. A worker group has nothing to check.
func TestAdapter_Postcheck(t *testing.T) {
	const target = "v1.31.14"
	kubeProxy := func(desired, updated, available int32) *appsv1.DaemonSet {
		return &appsv1.DaemonSet{
			Name: kubeProxyDaemonSet, Namespace: "kube-system", Generation: 2,
			Status: appsv1.DaemonSetStatus{ObservedGeneration: 2, DesiredNumberScheduled: desired,
				UpdatedNumberScheduled: updated, NumberAvailable: available},
		}
	}
	coreDNS := func(updated, available int32) *appsv1.Deployment {
		return &appsv1.Deployment{
			Name: coreDNSDeployment, Namespace: "kube-system", Generation: 3,
			Spec: appsv1.DeploymentSpec{Replicas: ptr.To(int32(2))},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2,
				UpdatedReplicas: updated, AvailableReplicas: available},
		}
	}
	downNode := testNode("w-down")
	downNode.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionUnknown}}

	for _, tc := range []struct {
		name       string
		version    string
		etcdStatus int
		objs       []client.Object
		wantOK     bool
		wantReason string
	}{
		{name: "healthy", version: target, etcdStatus: http.StatusOK,
			objs: []client.Object{kubeProxy(3, 3, 3), coreDNS(2, 2)}, wantOK: true},
		{name: "API server behind", version: "v1.30.14", etcdStatus: http.StatusOK,
			objs: []client.Object{kubeProxy(3, 3, 3), coreDNS(2, 2)}, wantReason: "serves v1.30.14"},
		{name: "etcd unhealthy", version: target, etcdStatus: http.StatusInternalServerError,
			objs: []client.Object{kubeProxy(3, 3, 3), coreDNS(2, 2)}, wantReason: "etcd"},
		{name: "kube-proxy rolling out", version: target, etcdStatus: http.StatusOK,
			objs: []client.Object{kubeProxy(3, 2, 3), coreDNS(2, 2)}, wantReason: "kube-system/kube-proxy has updated 2 of 3"},
		{name: "kube-proxy pod on a down node", version: target, etcdStatus: http.StatusOK,
			objs: []client.Object{kubeProxy(3, 2, 2), coreDNS(2, 2), &downNode}, wantOK: true},
		{name: "CoreDNS rolling out", version: target, etcdStatus: http.StatusOK,
			objs: []client.Object{kubeProxy(3, 3, 3), coreDNS(2, 1)}, wantReason: "kube-system/coredns has 1 of 2"},
		{name: "no add-ons", version: target, etcdStatus: http.StatusOK, wantOK: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/readyz":
					_, _ = w.Write([]byte("ok"))
				case "/version":
					_, _ = fmt.Fprintf(w, `{"gitVersion":%q}`, tc.version)
				case "/healthz/etcd":
					w.WriteHeader(tc.etcdStatus)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(srv.Close)
			node := testNode("cp-1")
			node.Labels = map[string]string{k8sutil.ControlPlaneLabelKey: ""}
			node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
			apiServer := &corev1.Pod{
				Name: "kube-apiserver-cp-1", Namespace: "kube-system",
				Labels: map[string]string{"component": "kube-apiserver"},
				Annotations: map[string]string{
					corev1.MirrorPodAnnotationKey:                                     "hash",
					"kubeadm.kubernetes.io/kube-apiserver.advertise-address.endpoint": strings.TrimPrefix(srv.URL, "https://"),
				},
				Spec: corev1.PodSpec{NodeName: "cp-1"},
			}
			c := newAdapterTestClient(append([]client.Object{&node, apiServer}, tc.objs...)...)
			uc := provider.UpgradeContext{
				Client: c, Group: preflightGroup(upgradev1alpha1.RoleControlPlane, "cp-1", "cp-gone"),
				TargetVersion: target, RestConfig: &rest.Config{Host: srv.URL, Insecure: true},
			}
			ok, reason, err := (&Adapter{}).Postcheck(context.Background(), uc)
			if err != nil {
				t.Fatalf("Postcheck: %v", err)
			}
			if ok != tc.wantOK || !strings.Contains(reason, tc.wantReason) {
				t.Errorf("got (%v, %q), want (%v, reason containing %q)", ok, reason, tc.wantOK, tc.wantReason)
			}
		})
	}

	t.Run("a worker group has nothing to check", func(t *testing.T) {
		uc := provider.UpgradeContext{Client: newAdapterTestClient(coreDNS(0, 0)),
			Group: preflightGroup(upgradev1alpha1.RoleWorker, "w-1"), TargetVersion: target}
		if ok, reason, err := (&Adapter{}).Postcheck(context.Background(), uc); err != nil || !ok {
			t.Errorf("got (%v, %q, %v), want a pass", ok, reason, err)
		}
	})
	t.Run("a control plane without a RestConfig is an error", func(t *testing.T) {
		uc := provider.UpgradeContext{Client: newAdapterTestClient(),
			Group: preflightGroup(upgradev1alpha1.RoleControlPlane, "cp-1"), TargetVersion: target}
		if _, _, err := (&Adapter{}).Postcheck(context.Background(), uc); err == nil {
			t.Error("expected an error, not a pass with the API servers unchecked")
		}
	})
}

func nodeAt(name, kubeletVersion string) *corev1.Node {
	n := testNode(name)
	n.Status.NodeInfo.KubeletVersion = kubeletVersion
	return &n
}

func preflightGroup(role upgradev1alpha1.NodeGroupRole, nodes ...string) *upgradev1alpha1.NodeGroupUpgrade {
	return &upgradev1alpha1.NodeGroupUpgrade{
		Name: "group", UID: types.UID("group-uid"),
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{Role: role, Nodes: nodes},
	}
}

func getPreflightJob(t *testing.T, c client.Client, nodeName, target string) (batchv1.Job, bool) {
	t.Helper()
	var job batchv1.Job
	key := client.ObjectKey{Namespace: ExecutorNamespace, Name: preflightJobName(nodeName, target)}
	err := c.Get(context.Background(), key, &job)
	if apierrors.IsNotFound(err) {
		return job, false
	}
	if err != nil {
		t.Fatalf("getting preflight job for %s: %v", nodeName, err)
	}
	return job, true
}

// preflightTarget is the target of the preflight tests, one with pinned
// checksums.
const preflightTarget = "v1.31.14"

// finishPreflightJob marks a node's preflight Job for preflightTarget
// finished. A failed one
// gets a pod whose termination message is output.
func finishPreflightJob(t *testing.T, c client.Client, nodeName string, cond batchv1.JobConditionType, output string) {
	t.Helper()
	job, ok := getPreflightJob(t, c, nodeName, preflightTarget)
	if !ok {
		t.Fatalf("expected a preflight job for %s", nodeName)
	}
	job.Status.Conditions = []batchv1.JobCondition{{Type: cond, Status: corev1.ConditionTrue}}
	if err := c.Status().Update(context.Background(), &job); err != nil {
		t.Fatal(err)
	}
	if output == "" {
		return
	}
	pod := &corev1.Pod{
		Name: job.Name + "-pod", Namespace: ExecutorNamespace,
		Labels: map[string]string{"job-name": job.Name},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name: "kubeadm-preflight",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: 1, Message: output, FinishedAt: metav1.Now(),
			}},
		}}},
	}
	if err := c.Create(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
}

// TestAdapter_Preflight_ChecksEveryNodeBelowTargetAtOnce: every node the
// upgrade will touch is checked before any is, the one that will run
// "upgrade apply" with apply's checks and the rest with "upgrade node"'s.
func TestAdapter_Preflight_ChecksEveryNodeBelowTargetAtOnce(t *testing.T) {
	const target = preflightTarget
	c := newAdapterTestClient(
		nodeAt("cp-1", "v1.30.14"), nodeAt("cp-2", "v1.30.14"), nodeAt("cp-3", target), kubeadmConfig(),
	)
	group := preflightGroup(upgradev1alpha1.RoleControlPlane, "cp-3", "cp-1", "gone", "cp-2")
	uc := provider.UpgradeContext{Client: c, Group: group, TargetVersion: target}
	a := &Adapter{}

	done, failure, err := a.Preflight(context.Background(), uc)
	if err != nil || done || failure != "" {
		t.Fatalf("first pass = (%v, %q, %v), want still running", done, failure, err)
	}
	for node, wantMode := range map[string]string{"cp-1": "apply", "cp-2": "node"} {
		job, ok := getPreflightJob(t, c, node, target)
		if !ok {
			t.Fatalf("expected a preflight job for %s", node)
		}
		if got := envValue(job.Spec.Template.Spec.Containers[0], "PREFLIGHT_MODE"); got != wantMode {
			t.Errorf("%s PREFLIGHT_MODE = %q, want %q", node, got, wantMode)
		}
		if job.Labels[groupUIDLabel] != "group-uid" {
			t.Errorf("%s job not labelled with the group, got %v", node, job.Labels)
		}
	}
	if _, ok := getPreflightJob(t, c, "cp-3", target); ok {
		t.Errorf("expected no preflight for a node already at the target")
	}

	finishPreflightJob(t, c, "cp-1", batchv1.JobComplete, "")
	if done, _, _ := a.Preflight(context.Background(), uc); done {
		t.Fatalf("expected to keep waiting while cp-2's check runs")
	}
	if _, ok := getPreflightJob(t, c, "cp-1", target); !ok {
		t.Fatalf("a finished check must be kept until every node's is in")
	}

	finishPreflightJob(t, c, "cp-2", batchv1.JobComplete, "")
	// The caller waits for every group, so it asks again after this
	// group's verdict; the answer must not change, nor anything rerun.
	for pass := range 2 {
		done, failure, err = a.Preflight(context.Background(), uc)
		if err != nil || !done || failure != "" {
			t.Fatalf("pass %d after every check finished = (%v, %q, %v), want passed", pass, done, failure, err)
		}
	}
	for _, node := range []string{"cp-1", "cp-2"} {
		job, ok := getPreflightJob(t, c, node, target)
		if !ok || jobConditionState(&job) != jobComplete {
			t.Errorf("expected %s's finished preflight job kept as its verdict", node)
		}
	}
}

func TestAdapter_Preflight_ModeForEachNode(t *testing.T) {
	const target = preflightTarget
	completed := metav1.Now()
	laterControlPlaneHop := preflightGroup(upgradev1alpha1.RoleControlPlane, "n-1", "n-2")
	laterControlPlaneHop.Status.NodeProgress = []upgradev1alpha1.NodeProgress{
		{Name: "n-0", Phase: "Ready", ToVersion: target, CompletedAt: &completed},
	}
	cases := []struct {
		name  string
		group *upgradev1alpha1.NodeGroupUpgrade
		// joined, when set, is passed as PreflightNodes.
		joined []string
		want   map[string]string
		// absent names nodes that must get no preflight job.
		absent []string
	}{
		{
			name:   "control-plane node that joined later is checked alone, never as apply",
			group:  preflightGroup(upgradev1alpha1.RoleControlPlane, "n-1"),
			joined: []string{"n-2"},
			want:   map[string]string{"n-2": "node"},
			absent: []string{"n-1"},
		},
		{
			name:  "workers never run apply",
			group: preflightGroup(upgradev1alpha1.RoleWorker, "n-1", "n-2"),
			want:  map[string]string{"n-1": "node", "n-2": "node"},
		},
		{
			name:  "control plane after apply already ran for this target",
			group: laterControlPlaneHop,
			want:  map[string]string{"n-1": "node", "n-2": "node"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newAdapterTestClient(nodeAt("n-1", "v1.30.14"), nodeAt("n-2", "v1.30.14"), kubeadmConfig())
			uc := provider.UpgradeContext{Client: c, Group: tc.group, TargetVersion: target, PreflightNodes: tc.joined}
			if _, _, err := (&Adapter{}).Preflight(context.Background(), uc); err != nil {
				t.Fatal(err)
			}
			for _, node := range tc.absent {
				if _, ok := getPreflightJob(t, c, node, target); ok {
					t.Errorf("expected no preflight job for %s", node)
				}
			}
			for node, want := range tc.want {
				job, ok := getPreflightJob(t, c, node, target)
				if !ok {
					t.Fatalf("expected a preflight job for %s", node)
				}
				if got := envValue(job.Spec.Template.Spec.Containers[0], "PREFLIGHT_MODE"); got != want {
					t.Errorf("%s PREFLIGHT_MODE = %q, want %q", node, got, want)
				}
			}
		})
	}
}

// testClusterConfiguration stands in for the ClusterConfiguration kubeadm
// keeps in kube-system/kubeadm-config.
const testClusterConfiguration = "apiServer: {}\napiVersion: kubeadm.k8s.io/v1beta4\n" +
	"imageRepository: mirror.example.com/k8s\nkind: ClusterConfiguration\nkubernetesVersion: v1.30.14\n"

func kubeadmConfig() *corev1.ConfigMap {
	return &corev1.ConfigMap{
		Name: kubeadmConfigName, Namespace: kubeadmConfigNamespace,
		Data: map[string]string{"ClusterConfiguration": testClusterConfiguration},
	}
}

// TestAdapter_Preflight_PullsControlPlaneImages: a control-plane node's
// preflight gets the cluster's ClusterConfiguration, from which it lists
// and pulls the target images before any node is touched; a worker's does
// not. Without a ClusterConfiguration to read, the upgrade cannot go ahead,
// and says why.
func TestAdapter_Preflight_PullsControlPlaneImages(t *testing.T) {
	const target = preflightTarget
	t.Run("control plane and workers", func(t *testing.T) {
		c := newAdapterTestClient(nodeAt("cp-1", "v1.30.14"), nodeAt("w-1", "v1.30.14"), kubeadmConfig())
		for node, role := range map[string]upgradev1alpha1.NodeGroupRole{
			"cp-1": upgradev1alpha1.RoleControlPlane, "w-1": upgradev1alpha1.RoleWorker,
		} {
			uc := provider.UpgradeContext{Client: c, Group: preflightGroup(role, node), TargetVersion: target}
			if _, failure, err := (&Adapter{}).Preflight(context.Background(), uc); err != nil || failure != "" {
				t.Fatalf("%s: got (%q, %v)", node, failure, err)
			}
		}
		cp, _ := getPreflightJob(t, c, "cp-1", target)
		container := cp.Spec.Template.Spec.Containers[0]
		if got := envValue(container, clusterConfigurationEnv); got != testClusterConfiguration {
			t.Errorf("control-plane %s = %q, want the cluster's ClusterConfiguration", clusterConfigurationEnv, got)
		}
		if got := envValue(container, imagePullBudgetEnv); got != strconv.Itoa(int(imagePullBudget/time.Second)) {
			t.Errorf("%s = %q, want %s in seconds", imagePullBudgetEnv, got, imagePullBudget)
		}
		w, _ := getPreflightJob(t, c, "w-1", target)
		for _, name := range []string{clusterConfigurationEnv, imagePullBudgetEnv} {
			if got := envValue(w.Spec.Template.Spec.Containers[0], name); got != "" {
				t.Errorf("worker preflight has %s=%q; workers pull no control-plane images", name, got)
			}
		}
	})

	forbidden := interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey,
		obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.ConfigMap); ok {
			return apierrors.NewForbidden(corev1.Resource("configmaps"), key.Name, errors.New("no RBAC"))
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	for _, tc := range []struct {
		name   string
		client client.Client
		want   string
	}{
		{"no kubeadm-config", newAdapterTestClient(nodeAt("cp-1", "v1.30.14")), "kube-system/kubeadm-config does not exist"},
		{"not allowed to read it", fake.NewClientBuilder().WithScheme(adapterTestScheme()).
			WithObjects(nodeAt("cp-1", "v1.30.14"), kubeadmConfig()).WithInterceptorFuncs(forbidden).Build(),
			"cannot read kube-system/kubeadm-config"},
	} {
		// A worker group is refused too: kubeadm upgrade reads the cluster
		// configuration on every node, not only to pull images.
		for _, role := range []upgradev1alpha1.NodeGroupRole{upgradev1alpha1.RoleControlPlane, upgradev1alpha1.RoleWorker} {
			t.Run(tc.name+"/"+string(role), func(t *testing.T) {
				uc := provider.UpgradeContext{
					Client: tc.client, Group: preflightGroup(role, "cp-1"), TargetVersion: target,
				}
				done, failure, err := (&Adapter{}).Preflight(context.Background(), uc)
				if err != nil || !done || !strings.Contains(failure, tc.want) {
					t.Fatalf("got (%v, %q, %v), want a finished refusal containing %q", done, failure, err, tc.want)
				}
				if _, ok := getPreflightJob(t, tc.client, "cp-1", target); ok {
					t.Errorf("expected no preflight job without a ClusterConfiguration")
				}
			})
		}
	}
}

// TestAdapter_Preflight_ReportsWhichNodeRefusedAndWhy: the failure names
// the node and kubeadm's own [ERROR ...] line, and the failed Job is kept
// so its logs can still be read.
func TestAdapter_Preflight_ReportsWhichNodeRefusedAndWhy(t *testing.T) {
	const target = preflightTarget
	c := newAdapterTestClient(nodeAt("w-1", "v1.30.14"), nodeAt("w-2", "v1.30.14"), kubeadmConfig())
	uc := provider.UpgradeContext{
		Client: c, Group: preflightGroup(upgradev1alpha1.RoleWorker, "w-1", "w-2"), TargetVersion: target,
	}
	a := &Adapter{}
	if _, _, err := a.Preflight(context.Background(), uc); err != nil {
		t.Fatal(err)
	}
	finishPreflightJob(t, c, "w-1", batchv1.JobComplete, "")
	finishPreflightJob(t, c, "w-2", batchv1.JobFailed,
		"kubeadm v1.31.14 preflight (node) failed on w-2:\n"+
			"[preflight] Running pre-flight checks\n"+
			"[ERROR SystemVerification]: could not create freezer cgroup: permission denied\n"+
			"[preflight] If you know what you are doing, you can make a check non-fatal with `--ignore-preflight-errors=...`\n")

	done, failure, err := a.Preflight(context.Background(), uc)
	if err != nil || !done {
		t.Fatalf("got (%v, %q, %v), want a finished verdict", done, failure, err)
	}
	if !strings.Contains(failure, "node w-2") || !strings.Contains(failure, "[ERROR SystemVerification]") {
		t.Errorf("failure %q does not name the node and kubeadm's reason", failure)
	}
	if strings.Contains(failure, "w-1") {
		t.Errorf("failure %q blames a node that passed", failure)
	}
	failed, ok := getPreflightJob(t, c, "w-2", target)
	if !ok {
		t.Fatalf("expected the failed preflight job to be kept for its logs")
	}
	if ttl := failed.Spec.TTLSecondsAfterFinished; ttl != nil {
		t.Errorf("failed preflight job keeps a TTL of %ds, want none so its log stays", *ttl)
	}
	if passed, _ := getPreflightJob(t, c, "w-1", target); passed.Spec.TTLSecondsAfterFinished == nil {
		t.Errorf("passed preflight job lost its TTL, want it cleaned up as before")
	}
}

// TestAdapter_Preflight_ReplacesAnotherUpgradesJob: a failed upgrade's
// kept preflight Job has the same name the next upgrade asks for, and its
// result says nothing about the node now.
func TestAdapter_Preflight_ReplacesAnotherUpgradesJob(t *testing.T) {
	const target = preflightTarget
	old := buildPreflightJob("w-1", target, "node", pinnedChecksums{}, "")
	old.Labels[groupUIDLabel] = "old-group"
	old.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
	c := newAdapterTestClient(nodeAt("w-1", "v1.30.14"), old, kubeadmConfig())
	uc := provider.UpgradeContext{
		Client: c, Group: preflightGroup(upgradev1alpha1.RoleWorker, "w-1"), TargetVersion: target,
	}
	a := &Adapter{}

	done, failure, err := a.Preflight(context.Background(), uc)
	if err != nil || done || failure != "" {
		t.Fatalf("got (%v, %q, %v), want the old result discarded and still running", done, failure, err)
	}
	if _, ok := getPreflightJob(t, c, "w-1", target); ok {
		t.Fatalf("expected the other upgrade's job to be deleted")
	}
	if _, _, err := a.Preflight(context.Background(), uc); err != nil {
		t.Fatal(err)
	}
	job, ok := getPreflightJob(t, c, "w-1", target)
	if !ok || job.Labels[groupUIDLabel] != "group-uid" {
		t.Fatalf("expected a fresh job for this group, got %v (exists %v)", job.Labels, ok)
	}
}

// TestAdapter_Preflight_ReadsItsJobsFromTheCacheOncePerPass: a pass costs
// one List of the cached executor Jobs, not a request per node. The List
// asks the cache not to copy its objects, so none is handed to a write,
// which would change the cache's own copy in place. A delete refused
// because the name holds a Job other than the one seen waits a pass.
func TestAdapter_Preflight_ReadsItsJobsFromTheCacheOncePerPass(t *testing.T) {
	const target = preflightTarget
	old := buildPreflightJob("w-3", target, "node", pinnedChecksums{}, "")
	old.Labels[groupUIDLabel] = "old-group"
	store := fake.NewClientBuilder().WithScheme(adapterTestScheme()).WithObjects(
		nodeAt("w-1", "v1.30.14"), nodeAt("w-2", "v1.30.14"), nodeAt("w-3", "v1.30.14"), old, kubeadmConfig(),
	).Build()

	// Like the cache's, each listed Job shares its maps and slices with an
	// object the List keeps.
	var cached []*batchv1.Job
	sharedWith := func(obj client.Object) string {
		labels := obj.GetLabels()
		for _, job := range cached {
			if labels != nil && reflect.ValueOf(labels).UnsafePointer() == reflect.ValueOf(job.Labels).UnsafePointer() {
				return job.Name
			}
		}
		return ""
	}
	lists, gets, conflicts := 0, 0, 1
	c := interceptor.NewClient(store, interceptor.Funcs{
		List: func(ctx context.Context, w client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			jobs, ok := list.(*batchv1.JobList)
			if !ok {
				return w.List(ctx, list, opts...)
			}
			lists++
			if o := (&client.ListOptions{}).ApplyOptions(opts); o.UnsafeDisableDeepCopy == nil || !*o.UnsafeDisableDeepCopy {
				t.Errorf("Jobs listed with the cache copying each one")
			}
			if err := w.List(ctx, jobs, opts...); err != nil {
				return err
			}
			for i := range jobs.Items {
				kept := jobs.Items[i].DeepCopy()
				cached = append(cached, kept)
				jobs.Items[i] = *kept
			}
			return nil
		},
		Get: func(ctx context.Context, w client.WithWatch, key client.ObjectKey, obj client.Object,
			opts ...client.GetOption) error {
			if _, ok := obj.(*batchv1.Job); ok {
				gets++
			}
			return w.Get(ctx, key, obj, opts...)
		},
		Patch: func(ctx context.Context, w client.WithWatch, obj client.Object, patch client.Patch,
			opts ...client.PatchOption) error {
			if name := sharedWith(obj); name != "" {
				t.Errorf("Patch was handed the cache's own copy of %s", name)
			}
			return w.Patch(ctx, obj, patch, opts...)
		},
		Delete: func(ctx context.Context, w client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if name := sharedWith(obj); name != "" {
				t.Errorf("Delete was handed the cache's own copy of %s", name)
			}
			if conflicts > 0 {
				conflicts--
				return apierrors.NewConflict(batchv1.Resource("jobs"), obj.GetName(),
					errors.New("Precondition failed: UID in precondition: a, UID in object meta: b"))
			}
			return w.Delete(ctx, obj, opts...)
		},
	})
	uc := provider.UpgradeContext{
		Client: c, Group: preflightGroup(upgradev1alpha1.RoleWorker, "w-1", "w-2", "w-3"), TargetVersion: target,
	}
	a := &Adapter{}

	for pass, what := range []string{"refused delete of w-3's", "delete of w-3's", "creation of w-3's"} {
		if done, failure, err := a.Preflight(context.Background(), uc); err != nil || done || failure != "" {
			t.Fatalf("pass %d (%s job) = (%v, %q, %v), want still running", pass+1, what, done, failure, err)
		}
	}
	if job, ok := getPreflightJob(t, store, "w-3", target); !ok || job.Labels[groupUIDLabel] != "group-uid" {
		t.Fatalf("w-3's job %v (exists %v), want this group's", job.Labels, ok)
	}
	finishPreflightJob(t, store, "w-1", batchv1.JobComplete, "")
	finishPreflightJob(t, store, "w-2", batchv1.JobFailed, "")
	finishPreflightJob(t, store, "w-3", batchv1.JobComplete, "")

	done, failure, err := a.Preflight(context.Background(), uc)
	if err != nil || !done || !strings.Contains(failure, "node w-2") || strings.Contains(failure, "w-1") {
		t.Fatalf("verdict = (%v, %q, %v), want w-2 refused", done, failure, err)
	}
	if failed, _ := getPreflightJob(t, store, "w-2", target); failed.Spec.TTLSecondsAfterFinished != nil {
		t.Errorf("failed preflight job keeps its TTL, want it kept for its log")
	}
	if lists != 4 || gets != 0 {
		t.Errorf("4 passes made %d Job Lists and %d Job Gets, want one List each and no Get", lists, gets)
	}
}

func TestAdapter_Preflight_RefusesUnpinnedTarget(t *testing.T) {
	c := newAdapterTestClient(nodeAt("w-1", "v1.30.14"))
	uc := provider.UpgradeContext{
		Client: c, Group: preflightGroup(upgradev1alpha1.RoleWorker, "w-1"), TargetVersion: "v1.99.0",
	}
	done, failure, err := (&Adapter{}).Preflight(context.Background(), uc)
	if err != nil || !done || !strings.Contains(failure, "refusing") {
		t.Fatalf("got (%v, %q, %v), want a finished refusal", done, failure, err)
	}
	if _, ok := getPreflightJob(t, c, "w-1", "v1.99.0"); ok {
		t.Errorf("expected no job for a target whose kubeadm cannot be verified")
	}
}

// TestImagePullFailure: an executor pod that has not been able to pull its
// image for longer than imagePullGrace fails its node with the kubelet's
// reason; a shorter failure is left for the kubelet to retry.
// TestImagePullFailure: a pod fails its node once it has been seen unable
// to pull its image for imagePullGrace, timed by the operator's clock. The
// pod's start time is the node's clock: a node minutes behind would fail
// it on its first failed pull, one minutes ahead only long after.
func TestImagePullFailure(t *testing.T) {
	now := time.Now()
	pod := func(startedAgo time.Duration, reason string) corev1.Pod {
		start := metav1.NewTime(now.Add(-startedAgo))
		return corev1.Pod{Status: corev1.PodStatus{
			StartTime: &start,
			ContainerStatuses: []corev1.ContainerStatus{{
				Image: "kuo.local/executor:missing",
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
					Reason: reason, Message: "pull access denied",
				}},
			}},
		}}
	}
	cases := []struct {
		name string
		pod  corev1.Pod
		// seenFor is how long the operator has seen the pod in this state.
		seenFor time.Duration
		want    bool
	}{
		{"backing off, seen for 6m", pod(6*time.Minute, "ImagePullBackOff"), 6 * time.Minute, true},
		{"failed pull, seen for 6m", pod(6*time.Minute, "ErrImagePull"), 6 * time.Minute, true},
		{"backing off, seen for 1m", pod(time.Minute, "ImagePullBackOff"), time.Minute, false},
		{"still creating, seen for 6m", pod(6*time.Minute, "ContainerCreating"), 6 * time.Minute, false},
		{"node clock 30m behind, first seen now", pod(30*time.Minute, "ImagePullBackOff"), 0, false},
		{"node clock 10m ahead, seen for 6m", pod(-10*time.Minute, "ImagePullBackOff"), 6 * time.Minute, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := &Adapter{}
			a.imagePullFailure([]corev1.Pod{tc.pod}, now.Add(-tc.seenFor))
			got := a.imagePullFailure([]corev1.Pod{tc.pod}, now)
			if (got != "") != tc.want {
				t.Errorf("imagePullFailure = %q, want failure %v", got, tc.want)
			}
			if tc.want && (!strings.Contains(got, "kuo.local/executor:missing") ||
				!strings.Contains(got, "pull access denied")) {
				t.Errorf("imagePullFailure = %q, want the image and the kubelet's message", got)
			}
		})
	}

	t.Run("a pull that recovers and fails again starts its grace period again", func(t *testing.T) {
		a := &Adapter{}
		failing := pod(time.Hour, "ImagePullBackOff")
		a.imagePullFailure([]corev1.Pod{failing}, now.Add(-6*time.Minute))
		recovered := failing
		recovered.Status.ContainerStatuses = []corev1.ContainerStatus{{State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}}}
		a.imagePullFailure([]corev1.Pod{recovered}, now.Add(-time.Minute))
		if got := a.imagePullFailure([]corev1.Pod{failing}, now); got != "" {
			t.Errorf("imagePullFailure = %q, want the grace period restarted", got)
		}
	})
}

// TestCountNotReadyNodes_ReadsWithoutCopying: the add-on check after each
// control-plane node counts the cluster's Nodes that are not Ready, which
// only reads them, so it lists them from the cache without copying every
// Node in the cluster each time.
func TestCountNotReadyNodes_ReadsWithoutCopying(t *testing.T) {
	ready := nodeAt("ready", "v1.31.0")
	ready.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	notReady := nodeAt("not-ready", "v1.31.0")
	notReady.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}
	unknown := nodeAt("no-condition", "v1.31.0")
	copied := 0
	c := fake.NewClientBuilder().WithScheme(adapterTestScheme()).WithObjects(ready, notReady, unknown).
		WithInterceptorFuncs(interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch,
			list client.ObjectList, opts ...client.ListOption) error {
			if _, nodes := list.(*corev1.NodeList); nodes &&
				!slices.Contains(opts, client.ListOption(client.UnsafeDisableDeepCopy)) {
				copied++
			}
			return c.List(ctx, list, opts...)
		}}).Build()

	n, err := countNotReadyNodes(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Errorf("counted %d Nodes not Ready, want 2", n)
	}
	if copied > 0 {
		t.Errorf("listed the Nodes with a copy of each %d times", copied)
	}
}
