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
	_ "embed"
	"encoding/json"
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	obs "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/observability"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
)

// EtcdSnapshotDir is where each control-plane node keeps the etcd
// snapshots taken before its control plane is upgraded. It is outside
// etcd's data directory, which kubeadm and etcd manage, and outside
// /etc/kubernetes, which control-plane backups and tools copy around.
const EtcdSnapshotDir = "/var/lib/kubernetes-upgrade-operator/etcd-snapshots"

// etcdSnapshotRoomScript runs before each snapshot; see the script.
//
//go:embed etcd-snapshot-room.sh
var etcdSnapshotRoomScript string

// The containers of an etcd snapshot Job, in the order they run.
const (
	etcdSnapshotRoomContainer   = "etcd-snapshot-room"
	etcdSnapshotSaveContainer   = "etcd-snapshot-save"
	etcdSnapshotVerifyContainer = "etcd-snapshot-verify"
)

const (
	etcdSnapshotMount     = "/snapshots"
	etcdDataMount         = "/etcd-data"
	kubeadmDirMount       = "/kubeadm-manifests"
	kubeadmEtcdDataVolume = "etcd-data"
	defaultEtcdDataDir    = "/var/lib/etcd"
	etcdutlPath           = "/usr/local/bin/etcdutl"
	// etcd images of v3.6.0 to v3.6.4 carry this etcdctl of v3.5 beside
	// their own, which has no snapshot status.
	etcdctl35Path = "/usr/local/bin/etcdctl-3.5.21"
)

// etcdImageVersion reads the etcd version from the tag of a kubeadm etcd
// image, such as registry.k8s.io/etcd:3.5.15-0. ok is false for an image
// named by digest alone or with a tag of another form.
var etcdImageVersion = regexp.MustCompile(`:v?(\d+)\.(\d+)\.(\d+)[^:/]*(@|$)`)

// snapshotStatusCommand is the command, in the etcd image, that reads a
// snapshot's status. The registry.k8s.io etcd images carry etcdutl from
// v3.5.23 and v3.6.5 on. Before that, a v3.5 image has only etcdctl, whose
// snapshot status v3.5 still has, and a v3.6 image has the v3.5 etcdctl
// as well, which reads a v3.6 snapshot. An image whose version cannot be
// read from its tag is taken to carry etcdutl.
func snapshotStatusCommand(image string) string {
	m := etcdImageVersion.FindStringSubmatch(image)
	if m == nil {
		return etcdutlPath
	}
	major, _ := strconv.Atoi(m[1])
	minor, _ := strconv.Atoi(m[2])
	patch, _ := strconv.Atoi(m[3])
	switch {
	case major != 3:
		return etcdutlPath
	case minor < 5 || minor == 5 && patch < 23:
		return etcdctlPath
	case minor == 6 && patch < 5:
		return etcdctl35Path
	default:
		return etcdutlPath
	}
}

// etcdSnapshotJobDeadline bounds one snapshot pod. etcd recommends a
// space quota of at most 8 GiB, a database a control-plane disk writes
// within a few minutes.
const etcdSnapshotJobDeadline = 15 * time.Minute

// etcdSnapshotKeepOthers is how many snapshots of earlier upgrades each
// node keeps beside the current upgrade's, all of which it keeps: they are
// what a problem found days after the upgrade is restored from.
var etcdSnapshotKeepOthers = 2

// SetEtcdSnapshotKeepOthers sets how many snapshots of earlier upgrades
// each control-plane node keeps, from the manager's
// ETCD_SNAPSHOT_KEEP_OTHERS. 0 keeps only the current upgrade's.
func SetEtcdSnapshotKeepOthers(value string) error {
	n, err := strconv.Atoi(value)
	if err != nil || n < 0 || strconv.Itoa(n) != value {
		return fmt.Errorf("%q is not a whole number of snapshots, 0 or more", value)
	}
	etcdSnapshotKeepOthers = n
	return nil
}

// etcdSnapshotFile only allows names that are safe as one file name on
// the host and in the room script's environment.
var etcdSnapshotFile = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{0,200}\.db$`)

// etcdSnapshotFileName is the file of name's snapshot before the hop to
// targetVersion.
func etcdSnapshotFileName(name, targetVersion string) string {
	return name + "-" + targetVersion + ".db"
}

// etcdSnapshotJobName names a node's snapshot Job for one file, the same
// way jobNameFor does for upgrade Jobs.
func etcdSnapshotJobName(nodeName, file string) string {
	return executorJobName("kuo-etcd-snapshot-", "etcd-snapshot@"+nodeName+"@"+file)
}

// etcdDataDir is the host directory holding a kubeadm etcd pod's data,
// read from the pod as etcdCertsDir reads its certs.
func etcdDataDir(pod *corev1.Pod) string {
	for _, v := range pod.Spec.Volumes {
		if v.Name == kubeadmEtcdDataVolume && v.HostPath != nil {
			return v.HostPath.Path
		}
	}
	return defaultEtcdDataDir
}

// buildEtcdSnapshotJob constructs the Job that saves nodeName's own etcd
// member to file in EtcdSnapshotDir on that node. upgradePrefix starts the
// file names of every snapshot of this upgrade. Three containers run in
// turn:
//   - room, from the executor image, removes unfinished and old snapshots
//     and fails when the snapshot and the copy of etcd's data that kubeadm
//     makes as it upgrades the node would leave the disk too full (see
//     etcd-snapshot-room.sh). It reads etcd's data directory only for its
//     size, from a read-only mount, and finds the filesystem of
//     /etc/kubernetes, where kubeadm puts its copy, from a read-only
//     mount of /etc/kubernetes/manifests, which holds no keys.
//   - save runs etcdctl snapshot save, which writes file.part and renames
//     it once etcd has sent all of it.
//   - verify runs snapshot status (see snapshotStatusCommand), which
//     reads the whole file and fails on one that is cut short or corrupt,
//     and prints the revision and size the operator records.
//
// save and verify come from the image of the node's etcd pod, as the
// etcdctl health check does, so the snapshot is written and checked by
// the etcd version that wrote the data, and nothing is pulled. Every
// container runs as root, the owner of the client key and the snapshot
// directory, with every capability dropped.
func buildEtcdSnapshotJob(nodeName, file, upgradePrefix string, etcdPod *corev1.Pod) *batchv1.Job {
	volumes, certMounts := etcdClientVolumes(etcdPod)
	volumes = append(volumes,
		corev1.Volume{Name: "snapshots", HostPath: &corev1.HostPathVolumeSource{
			Path: EtcdSnapshotDir, Type: ptr.To(corev1.HostPathDirectoryOrCreate),
		}},
		corev1.Volume{Name: "etcd-data", HostPath: &corev1.HostPathVolumeSource{
			Path: etcdDataDir(etcdPod), Type: ptr.To(corev1.HostPathDirectory),
		}},
		corev1.Volume{Name: "kubeadm-manifests", HostPath: &corev1.HostPathVolumeSource{
			Path: "/etc/kubernetes/manifests", Type: ptr.To(corev1.HostPathDirectory),
		}},
	)
	snapshots := corev1.VolumeMount{Name: "snapshots", MountPath: etcdSnapshotMount}
	target := path.Join(etcdSnapshotMount, file)

	room := corev1.Container{
		Name:    etcdSnapshotRoomContainer,
		Image:   ExecutorImage,
		Command: []string{"/bin/sh", "-c", etcdSnapshotRoomScript, etcdSnapshotRoomContainer},
		Env: []corev1.EnvVar{
			{Name: "SNAPSHOT_DIR", Value: etcdSnapshotMount},
			{Name: "UPGRADE_PREFIX", Value: upgradePrefix},
			{Name: "ETCD_DATA", Value: etcdDataMount},
			{Name: "KUBEADM_DIR", Value: kubeadmDirMount},
			{Name: "KEEP_OTHERS", Value: fmt.Sprint(etcdSnapshotKeepOthers)},
		},
		VolumeMounts: []corev1.VolumeMount{
			snapshots,
			{Name: "etcd-data", MountPath: etcdDataMount, ReadOnly: true},
			{Name: "kubeadm-manifests", MountPath: kubeadmDirMount, ReadOnly: true},
		},
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          rootWithoutCapabilities(),
	}
	save := corev1.Container{
		Name:            etcdSnapshotSaveContainer,
		Image:           etcdImage(etcdPod),
		ImagePullPolicy: corev1.PullNever,
		Command:         []string{etcdctlPath},
		Args:            append(etcdctlConnection(), "snapshot", "save", target),
		VolumeMounts:    append(certMounts, snapshots),
		// etcdctl reports why a save failed on its last line.
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          rootWithoutCapabilities(),
	}
	readOnlySnapshots := snapshots
	readOnlySnapshots.ReadOnly = true
	verify := corev1.Container{
		Name:                     etcdSnapshotVerifyContainer,
		Image:                    etcdImage(etcdPod),
		ImagePullPolicy:          corev1.PullNever,
		Command:                  []string{snapshotStatusCommand(etcdImage(etcdPod))},
		Args:                     []string{"snapshot", "status", target, "--write-out=json"},
		VolumeMounts:             []corev1.VolumeMount{readOnlySnapshots},
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          rootWithoutCapabilities(),
	}

	labels := map[string]string{nodeNameLabel: sanitizeLabelValue(nodeName)}
	return &batchv1.Job{
		Name:      etcdSnapshotJobName(nodeName, file),
		Namespace: ExecutorNamespace,
		Labels:    labels,
		Spec: batchv1.JobSpec{
			// One retry absorbs a save that was cut off, for instance by its
			// member restarting. Not having the room is the node's answer.
			BackoffLimit:            ptr.To(int32(1)),
			PodFailurePolicy:        failJobOn(etcdSnapshotRoomContainer, []int32{1}),
			TTLSecondsAfterFinished: ptr.To(int32(600)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					ServiceAccountName:           executorServiceAccount,
					AutomountServiceAccountToken: ptr.To(false),
					RestartPolicy:                corev1.RestartPolicyNever,
					PriorityClassName:            executorPriorityClass,
					NodeName:                     nodeName,
					HostNetwork:                  true,
					ActiveDeadlineSeconds:        ptr.To(int64(etcdSnapshotJobDeadline / time.Second)),
					Tolerations:                  []corev1.Toleration{{Operator: corev1.TolerationOpExists}},
					Volumes:                      volumes,
					InitContainers:               []corev1.Container{room, save},
					Containers:                   []corev1.Container{verify},
				},
			},
		},
	}
}

// SnapshotEtcd saves etcd on each node of a control-plane group that runs
// a kubeadm etcd pod, from that node's own member, to
// EtcdSnapshotDir/NAME-TARGET.db on the node (see buildEtcdSnapshotJob).
// Each node keeps every snapshot of this upgrade, whose name is the same
// on every hop, and the newest etcdSnapshotKeepOthers of other upgrades.
// A group whose nodes run no etcd pod uses an external etcd, which the
// operator does not upgrade, so there is nothing to save.
//
// The Jobs are left in place once all have finished, so asking again gives
// the same result without saving again: one that succeeded until its TTL,
// one that failed until the upgrade is deleted (see keepFailedJob).
func (a *Adapter) SnapshotEtcd(ctx context.Context, uc provider.UpgradeContext, name string) (
	bool, []upgradev1alpha1.EtcdSnapshot, string, error) {
	if uc.Group == nil || uc.Group.Spec.Role != upgradev1alpha1.RoleControlPlane {
		return true, nil, "", nil
	}
	file := etcdSnapshotFileName(name, uc.TargetVersion)
	if !etcdSnapshotFile.MatchString(file) {
		return true, nil, fmt.Sprintf("cannot name an etcd snapshot %q", file), nil
	}
	etcdPods, err := etcdPodsByNode(ctx, uc.Client)
	if err != nil {
		return false, nil, "", err
	}

	pending := 0
	var finished []batchv1.Job
	for _, nodeName := range uc.Group.Spec.Nodes {
		var job batchv1.Job
		key := client.ObjectKey{Namespace: ExecutorNamespace, Name: etcdSnapshotJobName(nodeName, file)}
		getErr := uc.Reader().Get(ctx, key, &job)
		switch {
		case apierrors.IsNotFound(getErr):
			etcdPod, ok := etcdPods[nodeName]
			if !ok {
				continue
			}
			newJob := buildEtcdSnapshotJob(nodeName, file, name+"-", etcdPod)
			if owner := groupUID(uc.Group); owner != "" {
				newJob.Labels[groupUIDLabel] = owner
			}
			if err := uc.Client.Create(ctx, newJob); err != nil && !apierrors.IsAlreadyExists(err) {
				return false, nil, "", fmt.Errorf("creating etcd snapshot job for node %q: %w", nodeName, err)
			}
			uc.Log.Info("Started etcd snapshot", "node", nodeName, "file", path.Join(EtcdSnapshotDir, file))
			pending++
			continue
		case getErr != nil:
			return false, nil, "", fmt.Errorf("getting etcd snapshot job for node %q: %w", nodeName, getErr)
		}
		if err := checkJobNode(&job, nodeName); err != nil {
			return true, nil, err.Error(), nil //nolint:nilerr // a failed snapshot is the verdict, not a retryable error
		}
		if jobConditionState(&job) == jobRunning {
			pending++
			continue
		}
		finished = append(finished, job)
	}
	if pending > 0 {
		return false, nil, "", nil
	}

	output := a.output
	if output == nil {
		output = JobOutputVia(uc.Reader(), uc.RestConfig)
	}
	var snapshots []upgradev1alpha1.EtcdSnapshot
	var failures []string
	for i := range finished {
		job := &finished[i]
		node := jobNode(job)
		if jobConditionState(job) != jobComplete {
			obs.ExecutorJobTotal.WithLabelValues("Kubeadm", "etcd_snapshot", "failed").Inc()
			keepFailedJob(ctx, uc, job)
			detail := jobFailureDetail(ctx, uc.Client, job)
			if detail == "" {
				detail = fmt.Sprintf("etcd snapshot job %s failed", job.Name)
			}
			failures = append(failures, fmt.Sprintf("node %s: %s", node, detail))
			continue
		}
		obs.ExecutorJobTotal.WithLabelValues("Kubeadm", "etcd_snapshot", "succeeded").Inc()
		snapshot, why := readEtcdSnapshot(ctx, output, job)
		if why != "" {
			failures = append(failures, fmt.Sprintf("node %s: %s", node, why))
			continue
		}
		snapshot.Node = node
		snapshot.Path = path.Join(EtcdSnapshotDir, file)
		snapshot.ToVersion = uc.TargetVersion
		snapshots = append(snapshots, snapshot)
	}
	if len(failures) > 0 {
		return true, nil, strings.Join(failures, "; "), nil
	}
	return true, snapshots, "", nil
}

// readEtcdSnapshot reads what snapshot status printed about the snapshot
// a finished Job wrote, or says why it cannot. The JSON is its last line:
// the log holds stderr too, where etcdctl of v3.5 first says the command
// is deprecated.
func readEtcdSnapshot(ctx context.Context, output JobOutput, job *batchv1.Job) (upgradev1alpha1.EtcdSnapshot, string) {
	printed, err := output(ctx, job, etcdSnapshotVerifyContainer)
	if err != nil {
		return upgradev1alpha1.EtcdSnapshot{}, "could not read the snapshot's status: " + err.Error()
	}
	var status struct {
		Revision  int64 `json:"revision"`
		TotalSize int64 `json:"totalSize"`
	}
	lines := strings.Split(strings.TrimSpace(printed), "\n")
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &status); err != nil || status.TotalSize <= 0 {
		return upgradev1alpha1.EtcdSnapshot{}, fmt.Sprintf("could not read the snapshot's status from %q",
			truncate(printed))
	}
	takenAt := job.Status.CompletionTime
	if takenAt == nil {
		takenAt = ptr.To(metav1.Now())
	}
	return upgradev1alpha1.EtcdSnapshot{Revision: status.Revision, SizeBytes: status.TotalSize, TakenAt: takenAt}, ""
}
