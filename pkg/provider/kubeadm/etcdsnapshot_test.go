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
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
)

// etcdutlStatus is what etcdutl snapshot status --write-out=json prints.
const etcdutlStatus = `{"hash":901558465,"revision":4182,"totalKey":1203,"totalSize":52428800,"version":"3.6.0"}` + "\n"

// testEtcdSnapshotJob is the snapshot Job for cp-1, whose etcd keeps its
// data in /data/etcd.
func testEtcdSnapshotJob() *batchv1.Job {
	etcdPod := testEtcdPod("cp-1", "3.6.5-0")
	etcdPod.Spec.Volumes[1].HostPath.Path = "/data/etcd"
	return buildEtcdSnapshotJob("cp-1", "up-1234abcd-v1.33.2.db", "up-1234abcd-", etcdPod)
}

// TestBuildEtcdSnapshotJob_SavesWithTheNodesOwnEtcd: the room check runs
// first, then etcdctl saves the node's own member and etcdutl reads the
// file back, both from the node's etcd image, which is never pulled.
func TestBuildEtcdSnapshotJob_SavesWithTheNodesOwnEtcd(t *testing.T) {
	job := testEtcdSnapshotJob()
	spec := job.Spec.Template.Spec
	names := make([]string, 0, len(spec.InitContainers)+len(spec.Containers))
	for _, c := range append(slices.Clone(spec.InitContainers), spec.Containers...) {
		names = append(names, c.Name)
	}
	want := []string{etcdSnapshotRoomContainer, etcdSnapshotSaveContainer, etcdSnapshotVerifyContainer}
	if !slices.Equal(names, want) {
		t.Fatalf("containers run in order %v, want %v", names, want)
	}

	room, save, verify := spec.InitContainers[0], spec.InitContainers[1], spec.Containers[0]
	if room.Image != ExecutorImage {
		t.Errorf("room check image %q, want the executor image", room.Image)
	}
	for _, c := range []corev1.Container{save, verify} {
		if c.Image != "registry.k8s.io/etcd:3.6.5-0" || c.ImagePullPolicy != corev1.PullNever {
			t.Errorf("container %s: want the node's etcd image, never pulled, got %q %s", c.Name, c.Image, c.ImagePullPolicy)
		}
	}
	const file = "/snapshots/up-1234abcd-v1.33.2.db"
	if args := strings.Join(save.Args, " "); !strings.Contains(args, "--endpoints=https://127.0.0.1:2379") ||
		strings.Contains(args, "--cluster") || !strings.HasSuffix(args, "snapshot save "+file) {
		t.Errorf("save must run etcdctl snapshot save against the node's own member, got %q", args)
	}
	if args := strings.Join(verify.Args, " "); args != "snapshot status "+file+" --write-out=json" ||
		!slices.Equal(verify.Command, []string{etcdutlPath}) {
		t.Errorf("verify runs %v %q, want etcdutl snapshot status", verify.Command, args)
	}
	if env := envOf(room); env["UPGRADE_PREFIX"] != "up-1234abcd-" || env["ETCD_DATA"] != etcdDataMount ||
		env["KUBEADM_DIR"] != kubeadmDirMount {
		t.Errorf("room check env %v", env)
	}
	rules := job.Spec.PodFailurePolicy.Rules
	if len(rules) != 1 || *rules[0].OnExitCodes.ContainerName != etcdSnapshotRoomContainer {
		t.Errorf("a node without room must fail the Job at once, got %+v", job.Spec.PodFailurePolicy)
	}
	if !readOnlyJob(job) {
		t.Error("a snapshot Job must count as one that is safe to stop, for Abandon")
	}
}

// TestSnapshotStatusCommand: each etcd image is read back with a command
// it carries, as listed from the images on registry.k8s.io: etcdutl from
// v3.5.23 and v3.6.5 on, etcdctl in an older v3.5 image, and the v3.5
// etcdctl that an older v3.6 image carries beside its own.
func TestSnapshotStatusCommand(t *testing.T) {
	const digest = "@sha256:4f8c1c0a3a8e2f1d6b7c9e0a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e"
	for image, want := range map[string]string{
		"registry.k8s.io/etcd:3.5.15-0":                   etcdctlPath,
		"registry.k8s.io/etcd:3.5.21-0":                   etcdctlPath,
		"registry.k8s.io/etcd:3.5.23-0":                   etcdutlPath,
		"registry.k8s.io/etcd:3.6.0-0":                    etcdctl35Path,
		"registry.k8s.io/etcd:3.6.4-0":                    etcdctl35Path,
		"registry.k8s.io/etcd:3.6.5-0":                    etcdutlPath,
		"registry.k8s.io/etcd:3.7.0-0":                    etcdutlPath,
		"registry.k8s.io/etcd:3.5.15-0" + digest:          etcdctlPath,
		"mirror.example.com:5000/etcd:3.6.2-0":            etcdctl35Path,
		"mirror.example.com:5000/k8s/etcd:v3.5.9":         etcdctlPath,
		"registry.k8s.io/etcd" + digest:                   etcdutlPath,
		"mirror.example.com:5000/etcd:latest":             etcdutlPath,
		"mirror.example.com:5000/etcd-3.5.15/etcd:pinned": etcdutlPath,
	} {
		if got := snapshotStatusCommand(image); got != want {
			t.Errorf("%s: %s, want %s", image, got, want)
		}
	}
	job := buildEtcdSnapshotJob("cp-1", "up-1234abcd-v1.31.14.db", "up-1234abcd-", testEtcdPod("cp-1", "3.5.15-0"))
	if verify := job.Spec.Template.Spec.Containers[0]; !slices.Equal(verify.Command, []string{etcdctlPath}) {
		t.Errorf("the snapshot of a v3.5.15 member is read back with %v, want etcdctl", verify.Command)
	}
}

// TestReadEtcdSnapshot_AfterADeprecationNotice: etcdctl of v3.5 says on
// stderr, which the log holds too, that snapshot status is deprecated,
// before the JSON.
func TestReadEtcdSnapshot_AfterADeprecationNotice(t *testing.T) {
	printed := "Deprecated: Use `etcdutl snapshot status` instead.\n\n" +
		`{"hash":2512349141,"revision":2,"totalKey":7,"totalSize":20480}` + "\n"
	job := &batchv1.Job{Name: "kuo-etcd-snapshot-x"}
	snapshot, why := readEtcdSnapshot(context.Background(), fixedOutput(printed), job)
	if why != "" || snapshot.Revision != 2 || snapshot.SizeBytes != 20480 {
		t.Errorf("got %+v, %q; want revision 2 and 20480 bytes", snapshot, why)
	}
}

// TestSetEtcdSnapshotKeepOthers: the manager's setting reaches the room
// check, and only a plain whole number of 0 or more is taken.
func TestSetEtcdSnapshotKeepOthers(t *testing.T) {
	t.Cleanup(func() { etcdSnapshotKeepOthers = 2 })
	for _, bad := range []string{"-1", "02", "+2", "two", "1.5", ""} {
		if err := SetEtcdSnapshotKeepOthers(bad); err == nil {
			t.Errorf("SetEtcdSnapshotKeepOthers(%q) succeeded, want an error", bad)
		}
	}
	for _, good := range []string{"0", "5"} {
		if err := SetEtcdSnapshotKeepOthers(good); err != nil {
			t.Fatalf("SetEtcdSnapshotKeepOthers(%q): %v", good, err)
		}
		room := testEtcdSnapshotJob().Spec.Template.Spec.InitContainers[0]
		if got := envOf(room)["KEEP_OTHERS"]; got != good {
			t.Errorf("KEEP_OTHERS = %q, want %q", got, good)
		}
	}
}

// TestBuildEtcdSnapshotJob_Unprivileged: the pod shares only the host's
// network, has no API token, and no container has a capability. Only the
// snapshot directory is writable. Only the room check sees etcd's data
// directory, and /etc/kubernetes only as its manifests, both read-only:
// it reads sizes, and the PKI stays out of reach.
func TestBuildEtcdSnapshotJob_Unprivileged(t *testing.T) {
	spec := testEtcdSnapshotJob().Spec.Template.Spec
	if spec.NodeName != "cp-1" || !spec.HostNetwork || spec.HostPID {
		t.Errorf("want pinned to cp-1 on the host network only, got node %q hostNetwork %v hostPID %v",
			spec.NodeName, spec.HostNetwork, spec.HostPID)
	}
	if spec.AutomountServiceAccountToken == nil || *spec.AutomountServiceAccountToken {
		t.Error("the pod must not get an API token")
	}
	for _, c := range append(slices.Clone(spec.InitContainers), spec.Containers...) {
		sc := c.SecurityContext
		if sc == nil || len(sc.Capabilities.Add) > 0 || !slices.Equal(sc.Capabilities.Drop, []corev1.Capability{"ALL"}) ||
			sc.ReadOnlyRootFilesystem == nil || !*sc.ReadOnlyRootFilesystem {
			t.Errorf("container %s: want every capability dropped and a read-only root, got %+v", c.Name, sc)
		}
		for _, m := range c.VolumeMounts {
			if m.Name != "snapshots" && !m.ReadOnly {
				t.Errorf("container %s mounts %s writable", c.Name, m.Name)
			}
		}
	}

	hostPaths := map[string]string{}
	for _, v := range spec.Volumes {
		hostPaths[v.Name] = v.HostPath.Path
	}
	if hostPaths["snapshots"] != EtcdSnapshotDir || hostPaths["etcd-data"] != "/data/etcd" ||
		hostPaths["kubeadm-manifests"] != "/etc/kubernetes/manifests" {
		t.Errorf("host paths %v: want the snapshot directory, the pod's etcd data directory and the manifests", hostPaths)
	}
	for name, p := range hostPaths {
		if p == "/etc/kubernetes/pki/etcd" || p == "/etc/kubernetes/pki" || p == "/etc/kubernetes" {
			t.Errorf("volume %s mounts the whole of %s", name, p)
		}
	}
	for _, c := range append(slices.Clone(spec.InitContainers), spec.Containers...) {
		for _, m := range c.VolumeMounts {
			if (m.Name == "etcd-data" || m.Name == "kubeadm-manifests") && c.Name != etcdSnapshotRoomContainer {
				t.Errorf("container %s mounts %s, which only the room check needs", c.Name, m.Name)
			}
		}
	}
}

func envOf(c corev1.Container) map[string]string {
	env := map[string]string{}
	for _, e := range c.Env {
		env[e.Name] = e.Value
	}
	return env
}

// snapshotContext is a control-plane group of the nodes given, and the
// client the test seeds.
func snapshotContext(c client.Client, nodes ...string) provider.UpgradeContext {
	return provider.UpgradeContext{
		Client:        c,
		Log:           logr.Discard(),
		Group:         preflightGroup(upgradev1alpha1.RoleControlPlane, nodes...),
		TargetVersion: "v1.33.2",
	}
}

const snapshotName = "up-1234abcd"

// finishSnapshotJob marks node's snapshot Job finished. A failed one gets a
// pod whose failed container is container, with output as its message.
func finishSnapshotJob(t *testing.T, c client.Client, node string, cond batchv1.JobConditionType,
	container, output string) {
	t.Helper()
	var job batchv1.Job
	key := client.ObjectKey{Namespace: ExecutorNamespace,
		Name: etcdSnapshotJobName(node, etcdSnapshotFileName(snapshotName, "v1.33.2"))}
	if err := c.Get(context.Background(), key, &job); err != nil {
		t.Fatalf("getting the snapshot job of %s: %v", node, err)
	}
	done := metav1.NewTime(time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC))
	job.Status.Conditions = []batchv1.JobCondition{{Type: cond, Status: corev1.ConditionTrue}}
	job.Status.CompletionTime = &done
	if err := c.Status().Update(context.Background(), &job); err != nil {
		t.Fatal(err)
	}
	if output == "" {
		return
	}
	pod := &corev1.Pod{
		Name: job.Name + "-pod", Namespace: ExecutorNamespace,
		Labels: map[string]string{jobNameLabel: job.Name},
		Status: corev1.PodStatus{InitContainerStatuses: []corev1.ContainerStatus{{
			Name: container,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: 1, Message: output, FinishedAt: metav1.Now(),
			}},
		}}},
	}
	if err := c.Create(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
}

// TestAdapter_SnapshotEtcd_SavesEachMemberAndSaysWhere: every node of the
// group that runs an etcd pod saves its own member, at once, and the
// result says where each file is. A node without one has no member to
// save. Once every Job has finished, asking again gives the same result
// without saving again.
func TestAdapter_SnapshotEtcd_SavesEachMemberAndSaysWhere(t *testing.T) {
	c := newEtcdTestClient("cp-1", "cp-2")
	a := &Adapter{output: fixedOutput(etcdutlStatus)}
	uc := snapshotContext(c, "cp-1", "cp-2", "cp-without-etcd")

	done, snapshots, failure, err := a.SnapshotEtcd(context.Background(), uc, snapshotName)
	if err != nil || done || failure != "" || snapshots != nil {
		t.Fatalf("want to wait for the snapshots, got done=%v %v %q %v", done, snapshots, failure, err)
	}
	var jobs batchv1.JobList
	if err := c.List(context.Background(), &jobs); err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 2 {
		t.Fatalf("want a snapshot job on each node with an etcd pod, got %d", len(jobs.Items))
	}
	for _, j := range jobs.Items {
		if j.Labels[groupUIDLabel] != "group-uid" {
			t.Errorf("job %s is not labelled with its group, which Abandon finds it by", j.Name)
		}
	}

	finishSnapshotJob(t, c, "cp-1", batchv1.JobComplete, "", "")
	if done, _, _, _ := a.SnapshotEtcd(context.Background(), uc, snapshotName); done {
		t.Fatal("must wait for every node's snapshot")
	}
	finishSnapshotJob(t, c, "cp-2", batchv1.JobComplete, "", "")

	for range 2 {
		done, snapshots, failure, err = a.SnapshotEtcd(context.Background(), uc, snapshotName)
		if err != nil || !done || failure != "" {
			t.Fatalf("want done, got done=%v %q %v", done, failure, err)
		}
		finished := metav1.NewTime(time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC))
		if len(snapshots) != 2 || !snapshots[0].TakenAt.Equal(&finished) {
			t.Fatalf("snapshots %+v, want two taken when their Jobs finished", snapshots)
		}
		want := upgradev1alpha1.EtcdSnapshot{
			Node: "cp-1", Path: EtcdSnapshotDir + "/up-1234abcd-v1.33.2.db", ToVersion: "v1.33.2",
			Revision: 4182, SizeBytes: 52428800,
		}
		snapshots[0].TakenAt = nil
		if snapshots[0] != want || snapshots[1].Node != "cp-2" {
			t.Errorf("snapshots %+v, want first %+v", snapshots, want)
		}
	}
}

// TestAdapter_SnapshotEtcd_SaysWhyANodeCouldNotSave: a node that could not
// save, or whose snapshot cannot be read back, is named with the reason,
// including one an init container gave.
func TestAdapter_SnapshotEtcd_SaysWhyANodeCouldNotSave(t *testing.T) {
	c := newEtcdTestClient("cp-1", "cp-2")
	a := &Adapter{output: fixedOutput("Error: snapshot file has no data\n")}
	uc := snapshotContext(c, "cp-1", "cp-2")
	if _, _, _, err := a.SnapshotEtcd(context.Background(), uc, snapshotName); err != nil {
		t.Fatal(err)
	}
	finishSnapshotJob(t, c, "cp-1", batchv1.JobFailed, etcdSnapshotRoomContainer,
		"Removing old etcd snapshot a.db\nNot enough disk space for an etcd snapshot in /snapshots: it needs 50 MiB")
	finishSnapshotJob(t, c, "cp-2", batchv1.JobComplete, "", "")

	done, snapshots, failure, err := a.SnapshotEtcd(context.Background(), uc, snapshotName)
	if err != nil || !done || snapshots != nil {
		t.Fatalf("want a verdict with no snapshots, got done=%v %v %v", done, snapshots, err)
	}
	for _, want := range []string{
		"node cp-1: Not enough disk space for an etcd snapshot",
		`node cp-2: could not read the snapshot's status from "Error: snapshot file has no data"`,
	} {
		if !strings.Contains(failure, want) {
			t.Errorf("failure %q does not say %q", failure, want)
		}
	}
	for node, wantKept := range map[string]bool{"cp-1": true, "cp-2": false} {
		var job batchv1.Job
		key := client.ObjectKey{Namespace: ExecutorNamespace,
			Name: etcdSnapshotJobName(node, etcdSnapshotFileName(snapshotName, "v1.33.2"))}
		if err := c.Get(context.Background(), key, &job); err != nil {
			t.Fatal(err)
		}
		if kept := job.Spec.TTLSecondsAfterFinished == nil; kept != wantKept {
			t.Errorf("%s snapshot job kept until the upgrade is deleted: %v, want %v", node, kept, wantKept)
		}
	}
}

// TestAdapter_SnapshotEtcd_NothingToSave: only a control-plane group saves
// etcd, and one whose nodes run no etcd pod uses an etcd the operator does
// not upgrade.
func TestAdapter_SnapshotEtcd_NothingToSave(t *testing.T) {
	c := newEtcdTestClient("cp-1")
	a := &Adapter{output: fixedOutput(etcdutlStatus)}
	workers := snapshotContext(c, "cp-1")
	workers.Group.Spec.Role = upgradev1alpha1.RoleWorker
	external := snapshotContext(newAdapterTestClient(), "cp-1")

	for name, uc := range map[string]provider.UpgradeContext{"workers": workers, "external etcd": external} {
		done, snapshots, failure, err := a.SnapshotEtcd(context.Background(), uc, snapshotName)
		if err != nil || !done || failure != "" || snapshots != nil {
			t.Errorf("%s: want done with nothing saved, got done=%v %v %q %v", name, done, snapshots, failure, err)
		}
		var jobs batchv1.JobList
		if err := uc.Client.List(context.Background(), &jobs); err != nil || len(jobs.Items) != 0 {
			t.Errorf("%s: created %d jobs (%v)", name, len(jobs.Items), err)
		}
	}

	if _, _, failure, _ := a.SnapshotEtcd(context.Background(), snapshotContext(c, "cp-1"), "../../etc/x"); failure == "" {
		t.Error("a name that is not one plain file name must be refused")
	}
}

// TestEtcdSnapshotRoomScript runs the room check against a directory of
// snapshots: it removes unfinished ones and all but the newest two of
// other upgrades, keeps every one of this upgrade, and fails, saying why,
// when the snapshot and kubeadm's copy of etcd's data would leave too
// little free.
func TestEtcdSnapshotRoomScript(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("sh not available")
	}
	run := func(t *testing.T, dir, data, kubeadmDir string, env ...string) (string, error) {
		return runRoomScript(t, sh, dir, data, kubeadmDir, env...)
	}
	setup := roomScriptFixture

	// The current upgrade's snapshot is kept whatever the count.
	for keep, want := range map[string][]string{
		"2": {"notes.txt", "old-3-v1.31.1.db", "old-4-v1.31.2.db", "up-1234abcd-v1.32.9.db"},
		"0": {"notes.txt", "up-1234abcd-v1.32.9.db"},
	} {
		t.Run("makes room keeping "+keep, func(t *testing.T) {
			dir, data, kubeadmDir := setup(t, 0)
			out, err := run(t, dir, data, kubeadmDir, "MIN_FREE_KIB=0", "MIN_FREE_PERCENT=0", "KEEP_OTHERS="+keep)
			if err != nil {
				t.Fatalf("room check failed: %v\n%s", err, out)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			left := make([]string, 0, len(entries))
			for _, e := range entries {
				left = append(left, e.Name())
			}
			if !slices.Equal(left, want) {
				t.Errorf("left %v, want %v\n%s", left, want, out)
			}
			if info, err := os.Stat(dir); err != nil || info.Mode().Perm() != 0o700 {
				t.Errorf("the snapshot directory must be readable by root only, got %v (%v)", info.Mode(), err)
			}
		})
	}

	t.Run("refuses a snapshot that would fill the disk", func(t *testing.T) {
		dir, data, kubeadmDir := setup(t, 0)
		// A database larger than any disk this runs on, without writing it.
		if err := os.Truncate(filepath.Join(data, "member/snap/db"), 1<<50); err != nil {
			t.Skipf("cannot make a sparse file here: %v", err)
		}
		out, err := run(t, dir, data, kubeadmDir, "MIN_FREE_KIB=0", "MIN_FREE_PERCENT=0")
		lines := strings.Split(strings.TrimSpace(out), "\n")
		last := lines[len(lines)-1]
		if err == nil || !strings.HasPrefix(last, "Not enough disk space to upgrade this control-plane node: ") ||
			!strings.Contains(last, "needs 1073741824 MiB") || !strings.Contains(last, "kubeadm-backup-etcd-*") ||
			!strings.Contains(last, "defragmenting each member in turn") {
			t.Errorf("want a refusal on the last line naming kubeadm's copies and defragmenting, got %v\n%s", err, out)
		}
	})

	// The free space left must cover kubeadm's copy of the data directory
	// as well as the snapshot: with room for the snapshot and only half
	// the copy, it refuses. df reports a fixed free space, since the real
	// one moves while other tests and builds write to the same disk.
	t.Run("counts kubeadm's copy of etcd's data", func(t *testing.T) {
		const walKiB = 64 * 1024
		const availKiB = 10 * 1024 * 1024
		dir, data, kubeadmDir := setup(t, walKiB)
		bin := t.TempDir()
		df := fmt.Sprintf("#!/bin/sh\necho 'Filesystem 1024-blocks Used Available Capacity Mounted on'\n"+
			"echo '/dev/test %d 0 %d 0%% /'\n", availKiB, availKiB)
		if err := os.WriteFile(filepath.Join(bin, "df"), []byte(df), 0o700); err != nil {
			t.Fatal(err)
		}
		path := "PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH")
		keep := availKiB - 5 - walKiB/2
		out, err := run(t, dir, data, kubeadmDir, fmt.Sprintf("MIN_FREE_KIB=%d", keep), "MIN_FREE_PERCENT=0", path)
		if err == nil || !strings.Contains(out, "the etcd snapshot with kubeadm's copy of etcd's data needs") {
			t.Errorf("want a refusal counting both copies, got %v\n%s", err, out)
		}

		out, err = run(t, dir, data, kubeadmDir, fmt.Sprintf("MIN_FREE_KIB=%d", keep-walKiB), "MIN_FREE_PERCENT=0", path)
		if err != nil {
			t.Errorf("want room once the copy fits, got %v\n%s", err, out)
		}
	})

	// On separate filesystems each copy is checked against its own.
	t.Run("checks each filesystem for its own copy", func(t *testing.T) {
		dir, data, _ := setup(t, 0)
		kubeadmDir, err := os.MkdirTemp("/dev/shm", "kubeadm-")
		if err != nil {
			t.Skipf("no /dev/shm here: %v", err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(kubeadmDir) })
		out, err := run(t, dir, data, kubeadmDir, "MIN_FREE_KIB=0", "MIN_FREE_PERCENT=0")
		if strings.Contains(out, "with kubeadm's copy") {
			t.Skip("/dev/shm is on the same filesystem here")
		}
		if err != nil || !strings.Contains(out, "Room for the etcd snapshot (") ||
			!strings.Contains(out, "Room for kubeadm's copy of etcd's data (") {
			t.Errorf("want a check of each filesystem, got %v\n%s", err, out)
		}
	})

	t.Run("keeps a share of the disk free", func(t *testing.T) {
		dir, data, kubeadmDir := setup(t, 0)
		out, err := run(t, dir, data, kubeadmDir, "MIN_FREE_KIB=0", "MIN_FREE_PERCENT=100")
		if err == nil || !strings.Contains(out, "MiB of it must stay free") {
			t.Errorf("want a refusal, got %v\n%s", err, out)
		}
	})
}

// FuzzEtcdSnapshotRoomScript: the room check's shell arithmetic agrees with
// its rule for any sizes a filesystem and etcd can report. Writing the
// snapshot (the database file's size, rounded up to a KiB) and kubeadm's
// copy (all of etcd's data) must leave free on each filesystem the larger
// of MIN_FREE_PERCENT of it and MIN_FREE_KIB, both copies counted against
// one filesystem when they share it. df, du and ls -ln are stood in for, to
// report the sizes; sizes stay below an exbibyte, which no disk reaches.
func FuzzEtcdSnapshotRoomScript(f *testing.F) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		f.Skip("sh not available")
	}
	bin := f.TempDir()
	for name, script := range map[string]string{
		"df": "#!/bin/sh\necho 'Filesystem 1024-blocks Used Available Capacity Mounted on'\n" +
			"if [ \"$3\" = \"$KUBEADM_DIR\" ] && [ \"$SAME_FS\" != 1 ]; then\n" +
			"  echo \"/dev/b $TOTAL_B_KIB 0 $AVAIL_B_KIB 0% /b\"\nelse\n" +
			"  echo \"/dev/a $TOTAL_A_KIB 0 $AVAIL_A_KIB 0% /a\"\nfi\n",
		"du": "#!/bin/sh\necho \"$DATA_KIB $3\"\n",
		"ls": "#!/bin/sh\nif [ \"$1\" = -ln ]; then echo \"-rw------- 1 0 0 $DB_BYTES Dec 30 10:00 $3\"; " +
			"else exec /bin/ls \"$@\"; fi\n",
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o700); err != nil {
			f.Fatal(err)
		}
	}
	const gib = 1 << 20 // KiB
	f.Add(uint64(100*gib), uint64(30*gib), uint64(50*gib), uint64(50*gib), uint64(2<<30), uint64(2*gib), uint8(20),
		uint64(2*gib), true)
	f.Add(uint64(100*gib), uint64(21*gib), uint64(100*gib), uint64(80*gib), uint64(1<<30), uint64(gib), uint8(20),
		uint64(2*gib), false)
	// Exactly the room needed: 10 GiB and a KiB for the copies, and 20 GiB to keep.
	f.Add(uint64(100*gib), uint64(30*gib+1), uint64(0), uint64(0), uint64(1023), uint64(10*gib), uint8(20),
		uint64(0), true)
	f.Add(uint64(10), uint64(10), uint64(10), uint64(10), uint64(0), uint64(0), uint8(0), uint64(0), true)
	const huge = 1<<50 - 1
	f.Add(uint64(huge), uint64(huge), uint64(huge), uint64(huge), uint64(huge*1024), uint64(huge), uint8(100),
		uint64(huge), false)
	f.Fuzz(func(t *testing.T, totalA, availA, totalB, availB, dbBytes, dataKiB uint64, percent uint8,
		minFreeKiB uint64, sameFS bool) {
		const maxKiB = 1 << 50 // an exbibyte
		totalA, totalB = totalA%maxKiB, totalB%maxKiB
		availA, availB = availA%(totalA+1), availB%(totalB+1)
		dbBytes, dataKiB, minFreeKiB = dbBytes%(maxKiB*1024), dataKiB%maxKiB, minFreeKiB%maxKiB
		pct := uint64(percent % 101)

		snapshotKiB := dbBytes/1024 + 1
		fits := func(total, avail, need uint64) bool {
			return avail >= need+max(total*pct/100, minFreeKiB)
		}
		want := fits(totalA, availA, snapshotKiB+dataKiB)
		if !sameFS {
			want = fits(totalA, availA, snapshotKiB) && fits(totalB, availB, dataKiB)
		}

		same := "0"
		if sameFS {
			same = "1"
		}
		kubeadmDir := t.TempDir()
		out, err := runRoomScript(t, sh, t.TempDir(), t.TempDir(), kubeadmDir,
			"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "SAME_FS="+same,
			fmt.Sprintf("TOTAL_A_KIB=%d", totalA), fmt.Sprintf("AVAIL_A_KIB=%d", availA),
			fmt.Sprintf("TOTAL_B_KIB=%d", totalB), fmt.Sprintf("AVAIL_B_KIB=%d", availB),
			fmt.Sprintf("DB_BYTES=%d", dbBytes), fmt.Sprintf("DATA_KIB=%d", dataKiB),
			fmt.Sprintf("MIN_FREE_PERCENT=%d", pct), fmt.Sprintf("MIN_FREE_KIB=%d", minFreeKiB))
		refused := strings.Contains(out, "Not enough disk space")
		if want == (err != nil) || want == refused {
			t.Fatalf("room %v, want %v (refused %v)\n%s", err == nil, want, refused, out)
		}
	})
}

// runRoomScript runs the room check with sh against a snapshot directory,
// an etcd data directory and a directory standing for /etc/kubernetes.
func runRoomScript(t *testing.T, sh, dir, data, kubeadmDir string, env ...string) (string, error) {
	cmd := exec.CommandContext(t.Context(), sh, "-c", etcdSnapshotRoomScript, "room")
	cmd.Env = append(os.Environ(), append([]string{
		"SNAPSHOT_DIR=" + dir, "UPGRADE_PREFIX=up-1234abcd-", "ETCD_DATA=" + data,
		"KUBEADM_DIR=" + kubeadmDir, "KEEP_OTHERS=2",
	}, env...)...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// roomScriptFixture returns a snapshot directory holding snapshots of this
// upgrade and others, an etcd data directory with a 4 KiB database and
// walKiB of log, and a directory beside them.
func roomScriptFixture(t *testing.T, walKiB int) (dir, data, kubeadmDir string) {
	dir = t.TempDir()
	data = t.TempDir()
	kubeadmDir = t.TempDir()
	for name, size := range map[string]int{"member/snap/db": 4096, "member/wal/0.wal": walKiB * 1024} {
		p := filepath.Join(data, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, make([]byte, size), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	files := []string{
		"up-1234abcd-v1.32.9.db", // this upgrade's first hop, the oldest
		"old-1-v1.30.1.db", "old-2-v1.30.2.db", "old-3-v1.31.1.db", "old-4-v1.31.2.db",
		"cut-v1.31.3.db.part", "notes.txt",
	}
	for i, f := range files {
		p := filepath.Join(dir, f)
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		at := time.Now().Add(time.Duration(i-len(files)) * time.Hour)
		if err := os.Chtimes(p, at, at); err != nil {
			t.Fatal(err)
		}
	}
	return dir, data, kubeadmDir
}
