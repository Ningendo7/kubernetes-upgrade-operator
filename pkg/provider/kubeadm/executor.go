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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
)

var (
	// ExecutorImage is the container image carrying the kubeadm/kubelet
	// upgrade script, set by SetExecutorImage. It has no default: the
	// executor must come from the manager's own release, which only the
	// install knows.
	ExecutorImage = ""

	// ExecutorNamespace is where executor Jobs are created. This is a
	// dedicated namespace, separate from the manager's own - it runs at
	// the "privileged" Pod Security Standard (see config/executor/), while
	// the manager's namespace stays "restricted". Configurable via
	// SetExecutorNamespace.
	ExecutorNamespace = "kubernetes-upgrade-operator-executor"

	// ContainerdSocketGID, when set (non-nil), is added as a supplementary
	// group on the executor Job's pod, for hosts whose containerd CRI
	// socket is owned by a non-root group. kubeadm connects to that socket
	// during "upgrade apply" to prepull images. The executor's
	// CAP_DAC_OVERRIDE already gets it past the socket's permission bits,
	// so the group is not needed for that.
	ContainerdSocketGID *int64

	// AllowUnpinnedChecksums, when true, lets an upgrade proceed for a
	// version that has no entry in pkg/checksums - the executor script
	// then falls back to verifying against a checksum fetched alongside
	// the binary from the same source, which is only an integrity check,
	// not an authenticity one (see SECURITY.md). Off by default: an
	// unpinned version is a hard failure, so adding support for a new
	// version is a deliberate, reviewed change to the pinned table.
	// Intended only for air-gapped setups pointing the *_BASE_URL vars at
	// a mirror they have made their own trust decision about.
	AllowUnpinnedChecksums = false
)

// imageDigest is a digest at the end of an image reference.
var imageDigest = regexp.MustCompile(`@sha256:[0-9a-f]{64}$`)

// SetExecutorImage sets the image of every executor Job. That image runs as
// root on every node, so it must be one build: selected by a digest, or by
// a tag other than latest. A release moves latest to its own images, so a
// manager given latest would run whichever release's executor latest
// points to when a Job starts. allowLatest accepts latest, or no tag, which
// means latest, for development. A refused image leaves the setting as it
// was.
func SetExecutorImage(image string, allowLatest bool) error {
	if image == "" {
		return errors.New("no executor image is set; set EXECUTOR_IMAGE to the executor image of the manager's release")
	}
	if strings.Contains(image, "@") {
		if !imageDigest.MatchString(image) {
			return fmt.Errorf("executor image %q has a digest that is not sha256 followed by 64 lowercase hex digits", image)
		}
	} else if !allowLatest {
		// The tag follows the last ":" of the last path segment; a ":"
		// before a "/" is a registry port.
		_, tag, tagged := strings.Cut(image[strings.LastIndex(image, "/")+1:], ":")
		if !tagged || tag == "latest" {
			selector := "the tag latest"
			if !tagged {
				selector = "no tag, which means latest"
			}
			return fmt.Errorf("executor image %q has %s, which every release moves; set EXECUTOR_IMAGE to the tag "+
				"or digest of the manager's release, or ALLOW_LATEST_EXECUTOR_IMAGE=true for development", image, selector)
		}
	}
	ExecutorImage = image
	return nil
}

// SetExecutorNamespace overrides the namespace executor Jobs run in.
func SetExecutorNamespace(ns string) {
	ExecutorNamespace = ns
}

// SetContainerdSocketGID configures the supplementary group added to the
// executor Job's pod so it can connect to a non-root-owned containerd
// socket. See the ContainerdSocketGID doc comment for why this exists.
func SetContainerdSocketGID(gid int64) {
	ContainerdSocketGID = &gid
}

// SetAllowUnpinnedChecksums toggles the fail-closed behaviour for a
// version missing from the pinned checksum table. See the
// AllowUnpinnedChecksums doc comment.
func SetAllowUnpinnedChecksums(allow bool) {
	AllowUnpinnedChecksums = allow
}

// allowUnpinnedEnv tells the executor scripts whether AllowUnpinnedChecksums
// is set.
const allowUnpinnedEnv = "ALLOW_UNPINNED_CHECKSUMS"

// ArtifactSourceSettings names the executor script settings that point a
// fetch at a mirror instead of its public source, for clusters that cannot
// reach the internet or must fetch through a mirror they control. A mirror
// is trusted no more than the public source: what it serves is still
// checked against the pinned checksums, and the distro archive against its
// signature. Only these names are passed on, so nothing else can be set in
// the environment of a Job that runs as root on a node.
var ArtifactSourceSettings = []string{
	"KUBEADM_RELEASE_BASE_URL",    // kubeadm and kubelet binaries; default https://dl.k8s.io/release
	"KUBE_DEB_REPO_BASE_URL",      // kubelet .deb; {minor} becomes e.g. v1.36
	"OS_PACKAGE_ARCHIVE_BASE_URL", // distro archive for kubelet's dependencies
	"OS_PACKAGE_ARCHIVE_KEYRING",  // host path of the keyring that signs that archive
}

var artifactSources = map[string]string{}

// SetArtifactSource sets one of ArtifactSourceSettings for every executor
// Job; an empty value restores the default.
func SetArtifactSource(name, value string) error {
	if !slices.Contains(ArtifactSourceSettings, name) {
		return fmt.Errorf("%s is not an artifact source setting", name)
	}
	if value == "" {
		delete(artifactSources, name)
		return nil
	}
	artifactSources[name] = value
	return nil
}

// artifactSourceEnv is the environment for the artifact sources that are
// set, in a fixed order so a Job built twice comes out the same.
func artifactSourceEnv() []corev1.EnvVar {
	var env []corev1.EnvVar
	for _, name := range ArtifactSourceSettings {
		if v, ok := artifactSources[name]; ok {
			env = append(env, corev1.EnvVar{Name: name, Value: v})
		}
	}
	return env
}

// ignorePreflightErrors lists kubeadm preflight checks whose failure is
// reported as a warning rather than stopping the upgrade, both in the
// preflight Jobs and in the upgrade itself. Some hosts fail a check that
// says nothing about whether the upgrade is safe there, above all
// SystemVerification on kernels whose config kubeadm cannot read. Such a
// cluster was usually created with the same check ignored, and could not
// be upgraded at all without this. Empty by default.
var ignorePreflightErrors string

// ignorePreflightErrorsEnv passes ignorePreflightErrors to the executor
// scripts, which hand it to kubeadm's --ignore-preflight-errors.
const ignorePreflightErrorsEnv = "KUBEADM_IGNORE_PREFLIGHT_ERRORS"

// preflightCheckName matches kubeadm's check names, such as
// SystemVerification, Port-10250 or FileContent--proc-sys-net-ipv4-ip_forward.
var preflightCheckName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// SetIgnorePreflightErrors sets the comma-separated kubeadm preflight
// checks every node ignores; an empty value ignores none. "all" is refused,
// in any case, as kubeadm reads it: it would also silence the checks that
// guard the cluster rather than the host, such as ControlPlaneNodesReady.
func SetIgnorePreflightErrors(value string) error {
	if value == "" {
		ignorePreflightErrors = ""
		return nil
	}
	names := strings.Split(value, ",")
	for i, name := range names {
		name = strings.TrimSpace(name)
		if strings.EqualFold(name, "all") {
			return fmt.Errorf("ignoring all preflight checks is not allowed; name the checks to ignore")
		}
		if !preflightCheckName.MatchString(name) {
			return fmt.Errorf("%q is not a kubeadm preflight check name", name)
		}
		names[i] = name
	}
	ignorePreflightErrors = strings.Join(names, ",")
	return nil
}

// kubeadmPatchesDir is the directory of kubeadm patches the upgrade
// passes to kubeadm upgrade on every node that has it, as kubeadm's
// --patches. kubeadm applies patches only when it is given them, so a
// cluster set up with patches loses them on every node kubeadm upgrades
// without them: its static Pod manifests and kubelet configuration are
// written again from the cluster configuration alone. Empty by default.
var kubeadmPatchesDir string

// kubeadmPatchesDirEnv passes kubeadmPatchesDir to the executor scripts.
const kubeadmPatchesDirEnv = "KUBEADM_PATCHES_DIR"

// patchesDirPath is an absolute, clean host path the scripts can use
// unquoted by the host's shell.
var patchesDirPath = regexp.MustCompile(`^(/[A-Za-z0-9._-]+)+$`)

// SetKubeadmPatchesDir sets the host directory of kubeadm patches; an
// empty value passes none.
func SetKubeadmPatchesDir(value string) error {
	if value != "" && (!patchesDirPath.MatchString(value) || path.Clean(value) != value) {
		return fmt.Errorf("%q is not an absolute, clean directory path", value)
	}
	kubeadmPatchesDir = value
	return nil
}

// kubeadmSettingsEnv is the environment for the kubeadm settings both the
// preflight and the upgrade Jobs use, without those left unset.
func kubeadmSettingsEnv() []corev1.EnvVar {
	var env []corev1.EnvVar
	if ignorePreflightErrors != "" {
		env = append(env, corev1.EnvVar{Name: ignorePreflightErrorsEnv, Value: ignorePreflightErrors})
	}
	if kubeadmPatchesDir != "" {
		env = append(env, corev1.EnvVar{Name: kubeadmPatchesDirEnv, Value: kubeadmPatchesDir})
	}
	return env
}

func boolEnv(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

const (
	// executorServiceAccount is a dedicated, least-privilege ServiceAccount
	// for executor Jobs. Deliberately NOT the manager's own ServiceAccount:
	// this Job is root-equivalent on the target node and must not inherit
	// the manager's broader Kubernetes API permissions.
	executorServiceAccount = "kubernetes-upgrade-operator-executor"

	nodeNameLabel  = "upgrade.ningendo7.github.io/node"
	targetVerLabel = "upgrade.ningendo7.github.io/target-version"

	// groupUIDLabel records which NodeGroupUpgrade a Job belongs to. Job
	// names are deterministic per node, target and stage, so an upgrade
	// that is deleted and recreated asks for the same names, and a
	// finished Job left from the old one must not be read as the new
	// one's result. It is also what tells the controller which group to
	// reconcile when a Job finishes.
	groupUIDLabel = provider.GroupUIDLabel

	// preflightContainer and etcdctlCheckContainer name the containers of
	// the Jobs that only check a node and change nothing on it.
	preflightContainer    = "kubeadm-preflight"
	etcdctlCheckContainer = "etcdctl-check"
	// etcdctlStatusContainer runs beside etcdctlCheckContainer and prints
	// the member's database size, read from its log.
	etcdctlStatusContainer = "etcdctl-status"
	// etcdctlMembersContainer runs beside etcdctlCheckContainer and prints
	// etcd's member list, read from its log.
	etcdctlMembersContainer = "etcdctl-members"

	upgradeContainer = "kubeadm-upgrade"

	// jobNameLabel is the label the Job controller puts on each pod of a
	// Job, naming the Job.
	jobNameLabel = "job-name"
)

// jobNameFor deterministically names the executor Job for a given node,
// target version and stage, so retrying or re-reconciling resolves to the
// same Job instead of creating a duplicate. The stage is part of the name
// because a control-plane node runs two Jobs per hop, and the finished
// first one must never be mistaken for the second. Kubernetes Job names
// must fit the 63-character label-value limit (the Job controller stamps
// its pods with a job-name label), so this hashes rather than
// concatenating the raw node name, which could be much longer.
func jobNameFor(nodeName, targetVersion string, stage upgradev1alpha1.UpgradeStage) string {
	key := nodeName + "@" + targetVersion
	if stage != "" {
		key += "#" + string(stage)
	}
	return executorJobName("kuo-upgrade-", key)
}

// executorJobName names an executor Job: prefix, then the first 64 bits of
// the SHA-256 of key, which says what the Job does and on which node. The
// name is derived, not generated, so that the next pass finds the Job from
// the node and step alone. A Job found by name is still checked against
// the node it runs on (see checkJobNode).
func executorJobName(prefix, key string) string {
	sum := sha256.Sum256([]byte(key))
	return prefix + hex.EncodeToString(sum[:8])
}

// checkJobNode returns an error unless job, found by the name derived for
// node, runs on node. Two keys giving one name is not expected, but a Job
// of another node must never stand for this one: its result would be
// taken as this node's.
func checkJobNode(job *batchv1.Job, node string) error {
	if got := jobNode(job); got != node {
		return fmt.Errorf("job %s, found for node %q, runs on node %q", job.Name, node, got)
	}
	return nil
}

// upgradeSteps selects what an executor Job does on its node.
type upgradeSteps struct {
	// kubeadmMode is "apply" (once per hop, on the first control-plane
	// node), "node" (every other node), or "" to skip kubeadm entirely.
	kubeadmMode string
	// kubelet installs the target kubelet and restarts it.
	kubelet bool
}

// stepsFor maps a group's stage to the executor steps for one node:
// the components stage runs only kubeadm, the kubelet stage only the
// kubelet, and a single-pass group (workers) runs both.
func stepsFor(stage upgradev1alpha1.UpgradeStage, useApply bool) upgradeSteps {
	mode := "node"
	if useApply {
		mode = "apply"
	}
	switch stage {
	case upgradev1alpha1.StageControlPlaneComponents:
		return upgradeSteps{kubeadmMode: mode}
	case upgradev1alpha1.StageKubelet:
		return upgradeSteps{kubelet: true}
	default:
		return upgradeSteps{kubeadmMode: mode, kubelet: true}
	}
}

// pinnedChecksums carries the SHA-256 values the executor script verifies
// its fetches against. Zero values mean "not pinned" - only valid when
// AllowUnpinnedChecksums is set, in which case the script falls back to a
// fetch-alongside checksum.
type pinnedChecksums struct {
	kubeadm    string
	kubeadmDeb string
	kubelet    string
	kubeletDeb string
	kubectl    string
	kubectlDeb string
}

// upgradeJobDeadline bounds one upgrade pod's run. It is longer than
// kubeadm's own worst case: kubeadm gives each static pod it replaces (etcd,
// API server, controller-manager, scheduler) up to 5 minutes to come up and
// rolls a component back itself if it does not, and it rides out an etcd
// that has lost quorum by waiting. Killing it sooner can cut it off halfway
// through swapping a manifest, which is worse than letting it finish or
// roll back. A node that is really stuck is caught earlier by the group's
// NotReady bound.
const upgradeJobDeadline = 30 * time.Minute

// kubeadmRolledBackExit is the exit code upgrade.sh uses when kubeadm failed
// after it began replacing static Pod manifests and put the earlier ones
// back. Whatever made the new ones fail, usually the cluster configuration,
// is still there, so a retry would only take the node's control plane down
// again for as long as kubeadm waits; the upgrade Job fails at once on it.
// It is outside the range the tools in the script exit with.
const (
	kubeadmRolledBackExit    int32 = 112
	kubeadmRolledBackExitEnv       = "KUBEADM_ROLLED_BACK_EXIT"
)

// buildUpgradeJob constructs the privileged, node-pinned Job that performs
// the given in-place upgrade steps on nodeName for one stage.
func buildUpgradeJob(
	nodeName, targetVersion string,
	stage upgradev1alpha1.UpgradeStage,
	steps upgradeSteps,
	sums pinnedChecksums,
) *batchv1.Job {
	upgradeMode := steps.kubeadmMode
	if upgradeMode == "" {
		upgradeMode = "none"
	}
	return newExecutorJob(executorJobSpec{
		name:          jobNameFor(nodeName, targetVersion, stage),
		nodeName:      nodeName,
		targetVersion: targetVersion,
		container:     upgradeContainer,
		// The retries are for a pod lost with its node, or a failure
		// before kubeadm changed anything; see kubeadmRolledBackExit.
		backoffLimit:       2,
		failJobOnExitCodes: []int32{kubeadmRolledBackExit},
		deadline:           int64(upgradeJobDeadline / time.Second),
		env: append([]corev1.EnvVar{
			{Name: "TARGET_VERSION", Value: targetVersion},
			{Name: "UPGRADE_MODE", Value: upgradeMode},
			{Name: kubeadmRolledBackExitEnv, Value: strconv.Itoa(int(kubeadmRolledBackExit))},
			{Name: "UPGRADE_KUBELET", Value: boolEnv(steps.kubelet)},
			{Name: "KUBEADM_SHA256", Value: sums.kubeadm},
			{Name: "KUBEADM_DEB_SHA256", Value: sums.kubeadmDeb},
			{Name: "KUBELET_SHA256", Value: sums.kubelet},
			{Name: "KUBELET_DEB_SHA256", Value: sums.kubeletDeb},
			{Name: "KUBECTL_SHA256", Value: sums.kubectl},
			{Name: "KUBECTL_DEB_SHA256", Value: sums.kubectlDeb},
			{Name: allowUnpinnedEnv, Value: boolEnv(AllowUnpinnedChecksums)},
		}, kubeadmSettingsEnv()...),
	})
}

// fetchWorstCase is the longest one download in the executor scripts can
// take to give up: fetch() makes 4 attempts, each abandoned after a minute
// below 1 KB/s, with 5 seconds between them.
const fetchWorstCase = 4*time.Minute + 3*5*time.Second

// imagePullBudget bounds how long a control-plane node's preflight spends
// pulling the target control-plane images, all attempts together, so a
// stalled registry fails the pod with a reason before its deadline. A
// control plane's images are a few hundred MB.
const imagePullBudget = 6 * time.Minute

// preflightJobDeadline bounds one preflight pod. It leaves room for a
// stalled kubeadm download to give up by itself and report why, which a
// pod killed at its deadline cannot, then for kubeadm's checks, and then
// for the image pulls.
const preflightJobDeadline = 10*time.Minute + imagePullBudget

// Environment of a control-plane node's preflight Job for the image pulls
// (see images/kubeadm-executor/preflight.sh).
const (
	clusterConfigurationEnv = "CLUSTER_CONFIGURATION"
	imagePullBudgetEnv      = "IMAGE_PULL_BUDGET_SECONDS"
)

// preflightJobName names the preflight Job for a node and target, the same
// way jobNameFor does for upgrade Jobs.
func preflightJobName(nodeName, targetVersion string) string {
	return executorJobName("kuo-preflight-", "preflight@"+nodeName+"@"+targetVersion)
}

// buildPreflightJob constructs the Job that runs the target kubeadm's
// preflight checks on nodeName (see images/kubeadm-executor/preflight.sh).
// It runs in the same pod as an upgrade Job, so its checks see what the
// upgrade will see: a check that passes for a more privileged process could
// still fail the upgrade. mode is the kubeadm command the upgrade will run
// on the node, "apply" or "node". clusterConfig, the cluster's
// ClusterConfiguration, is given for a control-plane node only, and has the
// Job pull the target control-plane images; it changes nothing else. sums
// are the checksums the upgrade will check what it fetches against.
func buildPreflightJob(nodeName, targetVersion, mode string, sums pinnedChecksums, clusterConfig string) *batchv1.Job {
	var pullEnv []corev1.EnvVar
	if clusterConfig != "" {
		pullEnv = []corev1.EnvVar{
			{Name: clusterConfigurationEnv, Value: clusterConfig},
			{Name: imagePullBudgetEnv, Value: strconv.Itoa(int(imagePullBudget / time.Second))},
		}
	}
	return newExecutorJob(executorJobSpec{
		name:          preflightJobName(nodeName, targetVersion),
		nodeName:      nodeName,
		targetVersion: targetVersion,
		container:     preflightContainer,
		command:       []string{"/usr/local/bin/preflight.sh"},
		// One retry absorbs a flaky download; a second failure is the
		// node's answer.
		backoffLimit: 1,
		deadline:     int64(preflightJobDeadline / time.Second),
		// The same checks are ignored here as in the upgrade, so preflight
		// passes exactly when the upgrade's own checks will.
		env: append([]corev1.EnvVar{
			{Name: "TARGET_VERSION", Value: targetVersion},
			{Name: "PREFLIGHT_MODE", Value: mode},
			{Name: "KUBEADM_SHA256", Value: sums.kubeadm},
			{Name: "KUBEADM_DEB_SHA256", Value: sums.kubeadmDeb},
			{Name: "KUBELET_DEB_SHA256", Value: sums.kubeletDeb},
			{Name: "KUBECTL_DEB_SHA256", Value: sums.kubectlDeb},
			{Name: allowUnpinnedEnv, Value: boolEnv(AllowUnpinnedChecksums)},
		}, append(kubeadmSettingsEnv(), pullEnv...)...),
	})
}

// executorJobSpec is what differs between the Jobs that run kubeadm on a
// node; everything else about their pods is shared by newExecutorJob.
type executorJobSpec struct {
	name, nodeName, targetVersion string
	container                     string
	// command overrides the image entrypoint (upgrade.sh) when set.
	command      []string
	env          []corev1.EnvVar
	backoffLimit int32
	// failJobOnExitCodes fails the Job without using up its retries when
	// the container exits with one of these.
	failJobOnExitCodes []int32
	deadline           int64
}

// failJobOn is the pod failure policy that fails a Job as soon as container
// exits with one of codes, or none when there are no codes. A pod that
// fails any other way, including one lost with its node, still counts
// against the backoff limit as usual.
func failJobOn(container string, codes []int32) *batchv1.PodFailurePolicy {
	if len(codes) == 0 {
		return nil
	}
	return &batchv1.PodFailurePolicy{
		Rules: []batchv1.PodFailurePolicyRule{{
			Action: batchv1.PodFailurePolicyActionFailJob,
			OnExitCodes: &batchv1.PodFailurePolicyOnExitCodesRequirement{
				ContainerName: &container,
				Operator:      batchv1.PodFailurePolicyOnExitCodesOpIn,
				Values:        codes,
			},
		}},
	}
}

// executorPriorityClass is the priority of every pod the operator runs on
// a node. The kubelet never evicts a pod at this priority under node
// pressure, admits it under DiskPressure and MemoryPressure, which refuse
// other pods, and gives it the OOM score of a Guaranteed pod. Without it
// these pods are BestEffort, the first the kubelet evicts and the first
// the kernel kills, and an upgrade pod killed partway through kubeadm or
// dpkg leaves its node half upgraded: the host processes it starts stay
// in its cgroup and die with it.
//
// The pods request no resources. The kubelet frees room for a critical
// pod whose requests do not fit by evicting other pods, so a request
// could cost a workload on an undrained node its place. They set no
// limits either: a memory limit would cap kubeadm and dpkg themselves.
const executorPriorityClass = "system-node-critical"

// newExecutorJob builds a privileged, node-pinned Job that re-enters the
// host's namespaces to run kubeadm there.
func newExecutorJob(spec executorJobSpec) *batchv1.Job {
	backoffLimit := spec.backoffLimit
	ttl := int32(600)
	activeDeadline := spec.deadline
	allowPrivilegeEscalation := false
	readOnlyRootFS := true
	automountToken := false

	job := &batchv1.Job{
		Name:      spec.name,
		Namespace: ExecutorNamespace,
		Labels: map[string]string{
			nodeNameLabel:  sanitizeLabelValue(spec.nodeName),
			targetVerLabel: sanitizeLabelValue(spec.targetVersion),
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			PodFailurePolicy:        failJobOn(spec.container, spec.failJobOnExitCodes),
			TTLSecondsAfterFinished: &ttl,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						nodeNameLabel: sanitizeLabelValue(spec.nodeName),
					},
					Annotations: map[string]string{
						// containerd's default AppArmor profile
						// (cri-containerd.apparmor.d) denies ptrace
						// regardless of Linux capabilities - AppArmor
						// mediation is enforced independently of
						// CAP_SYS_PTRACE. Without this, nsenter cannot
						// even open /proc/1/ns/* to re-enter the host's
						// namespaces. Scoped to this one container only,
						// not a cluster-wide default change.
						"container.apparmor.security.beta.kubernetes.io/" + spec.container: "unconfined",
					},
				},
				Spec: corev1.PodSpec{
					ServiceAccountName:           executorServiceAccount,
					AutomountServiceAccountToken: &automountToken,
					RestartPolicy:                corev1.RestartPolicyNever,
					PriorityClassName:            executorPriorityClass,
					// Setting NodeName directly (instead of a nodeSelector)
					// bypasses the scheduler entirely, so this Job can still
					// land on a node that's already been cordoned.
					NodeName:              spec.nodeName,
					HostPID:               true,
					ActiveDeadlineSeconds: &activeDeadline,
					// Guards against a NoExecute taint (e.g. a health
					// condition) evicting this Job mid-run; NodeName
					// bypasses the scheduler but the kubelet's taint
					// eviction manager still acts on already-bound pods.
					Tolerations: []corev1.Toleration{
						{
							Operator: corev1.TolerationOpExists,
						},
					},
					Containers: []corev1.Container{
						{
							Name:    spec.container,
							Image:   ExecutorImage,
							Command: spec.command,
							// The tail of the log becomes the container's
							// termination message, so the operator can report
							// why a node failed (e.g. kubeadm's FATAL line)
							// without needing pods/log access.
							TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
							Env:                      append(spec.env, artifactSourceEnv()...),
							SecurityContext: &corev1.SecurityContext{
								// Deliberately not "privileged: true": the
								// capabilities below are each needed by name.
								Capabilities: &corev1.Capabilities{
									// SYS_PTRACE is required just to *open* another
									// process's /proc/<pid>/ns/* handles (ptrace_may_access);
									// SYS_ADMIN is separately required to actually setns()
									// into them once open, and SYS_CHROOT by nsenter --mount.
									// DAC_OVERRIDE is what lets root write where file modes
									// alone would refuse even root, as kubeadm expects of
									// the root it is normally run as: its preflight checks
									// create a test cgroup under /sys/fs/cgroup, which is
									// mode 0555 on cgroup v2 hosts. The ceiling does not
									// move: SYS_ADMIN in the host mount namespace is full
									// control of the node already (see SECURITY.md).
									Add:  []corev1.Capability{"SYS_ADMIN", "SYS_CHROOT", "SYS_PTRACE", "DAC_OVERRIDE"},
									Drop: []corev1.Capability{"ALL"},
								},
								AllowPrivilegeEscalation: &allowPrivilegeEscalation,
								ReadOnlyRootFilesystem:   &readOnlyRootFS,
							},
						},
					},
				},
			},
		},
	}

	if ContainerdSocketGID != nil {
		job.Spec.Template.Spec.SecurityContext = &corev1.PodSecurityContext{
			SupplementalGroups: []int64{*ContainerdSocketGID},
		}
	}

	return job
}

// jobNode returns the node an executor Job runs on. Its node label holds
// only a shortened form of a long node name (see sanitizeLabelValue), so
// the pod template's nodeName is the one place with the full name.
func jobNode(job *batchv1.Job) string {
	return job.Spec.Template.Spec.NodeName
}

// SlimJob is the cache transform for executor Jobs. Of a Job's pod
// template, a cached copy keeps only the node it runs on and its
// containers' names, which are all that is read from a cached Job (see
// jobNode and readOnlyJob). The rest of the template, the environment with
// the pinned checksums, a control-plane node's ClusterConfiguration and
// the volumes, is most of a Job's size, and a 1,000-node preflight has a
// Job per node. Managed fields go too. Writes are unaffected: a Job is
// created whole, deleted, or patched with a merge patch between two copies
// of it, which sends only what changed.
func SlimJob(obj any) (any, error) {
	job, ok := obj.(*batchv1.Job)
	if !ok {
		return obj, nil
	}
	job.ManagedFields = nil
	pod := job.Spec.Template.Spec
	containers := make([]corev1.Container, len(pod.Containers))
	for i, c := range pod.Containers {
		containers[i] = corev1.Container{Name: c.Name}
	}
	job.Spec.Template = corev1.PodTemplateSpec{Spec: corev1.PodSpec{NodeName: pod.NodeName, Containers: containers}}
	return job, nil
}

// sanitizeLabelValue fits v into a label value, which may be at most 63
// characters and must end in a letter or digit. A longer value keeps its
// start and ends in a hash of the whole, so two values that share a long
// prefix still get different labels.
func sanitizeLabelValue(v string) string {
	if len(v) <= validation.LabelValueMaxLength {
		return v
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(v))
	suffix := fmt.Sprintf("-%08x", h.Sum32())
	return v[:validation.LabelValueMaxLength-len(suffix)] + suffix
}
