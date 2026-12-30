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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1validation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
)

func TestBuildUpgradeJob_NodeNameSetDirectlyBypassesCordon(t *testing.T) {
	job := buildUpgradeJob("worker-1", "v1.30.0", "", stepsFor("", false), pinnedChecksums{})
	if job.Spec.Template.Spec.NodeName != "worker-1" {
		t.Fatalf("expected pod to be pinned via spec.nodeName, got %q", job.Spec.Template.Spec.NodeName)
	}
}

func TestBuildUpgradeJob_Deterministic(t *testing.T) {
	a := buildUpgradeJob("worker-1", "v1.30.0", "", stepsFor("", false), pinnedChecksums{})
	b := buildUpgradeJob("worker-1", "v1.30.0", "", stepsFor("", false), pinnedChecksums{})
	if a.Name != b.Name {
		t.Fatalf("expected the same (node, version) to produce the same Job name, got %q and %q", a.Name, b.Name)
	}

	c := buildUpgradeJob("worker-2", "v1.30.0", "", stepsFor("", false), pinnedChecksums{})
	if a.Name == c.Name {
		t.Fatalf("expected different nodes to produce different Job names")
	}
}

// TestExecutorJobs_HardenedHostAccess pins the pod both kubeadm Jobs share.
// The preflight Job must run in exactly the upgrade Job's pod: a check
// that passes with more privilege than the upgrade has proves nothing
// about the upgrade.
func TestExecutorJobs_HardenedHostAccess(t *testing.T) {
	cases := []struct {
		name      string
		job       *batchv1.Job
		container string
	}{
		{
			name:      "upgrade",
			job:       buildUpgradeJob("worker-1", "v1.30.0", "", stepsFor("", false), pinnedChecksums{}),
			container: "kubeadm-upgrade",
		},
		{
			name:      "preflight",
			job:       buildPreflightJob("worker-1", "v1.30.0", "node", pinnedChecksums{}, ""),
			container: "kubeadm-preflight",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertHardenedExecutorPod(t, tc.job, tc.container)
		})
	}
}

// longNodeName is a valid node name (a DNS subdomain, up to 253
// characters) longer than a label value may be (63). Its 63rd character is
// a dot, so cutting it there leaves a value that ends in one, which a label
// value must not.
var longNodeName = strings.Repeat("n", 62) + ".compute." + strings.Repeat("z", 40) + ".internal"

// TestExecutorJobs_LabelsValidForAnyNodeName: the API server refuses a Job
// whose labels are not valid label values, so a node with a long name could
// never be preflighted, upgraded or health-checked.
func TestExecutorJobs_LabelsValidForAnyNodeName(t *testing.T) {
	if errs := validation.IsDNS1123Subdomain(longNodeName); len(errs) > 0 {
		t.Fatalf("test node name is not a valid node name: %v", errs)
	}
	jobs := map[string]*batchv1.Job{
		"upgrade":   buildUpgradeJob(longNodeName, "v1.30.0", "", stepsFor("", false), pinnedChecksums{}),
		"preflight": buildPreflightJob(longNodeName, "v1.30.0", "node", pinnedChecksums{}, ""),
		"etcd":      buildEtcdctlHealthCheckJob(longNodeName, testEtcdPod(longNodeName, "3.6.5-0")),
	}
	for name, job := range jobs {
		t.Run(name, func(t *testing.T) {
			for _, labels := range []map[string]string{job.Labels, job.Spec.Template.Labels} {
				if errs := metav1validation.ValidateLabels(labels, field.NewPath("labels")); len(errs) > 0 {
					t.Errorf("invalid labels: %v", errs.ToAggregate())
				}
			}
			if errs := validation.IsDNS1123Label(job.Name); len(errs) > 0 {
				t.Errorf("invalid Job name %q: %v", job.Name, errs)
			}
			if got := jobNode(job); got != longNodeName {
				t.Errorf("jobNode = %q, want the full node name", got)
			}
		})
	}
	otherName := strings.Repeat("n", 62) + ".compute.other"
	other := buildUpgradeJob(otherName, "v1.30.0", "", stepsFor("", false), pinnedChecksums{})
	if other.Labels[nodeNameLabel] == jobs["upgrade"].Labels[nodeNameLabel] {
		t.Errorf("two nodes sharing a long prefix got the same node label %q", other.Labels[nodeNameLabel])
	}
}

func assertHardenedExecutorPod(t *testing.T, job *batchv1.Job, containerName string) {
	t.Helper()
	pod := job.Spec.Template.Spec
	container := pod.Containers[0]

	if container.Name != containerName {
		t.Errorf("expected container %q, got %q", containerName, container.Name)
	}
	if pod.NodeName != "worker-1" {
		t.Errorf("expected pod to be pinned via spec.nodeName, got %q", pod.NodeName)
	}
	if !pod.HostPID {
		t.Errorf("expected HostPID true (required for nsenter --target 1)")
	}
	if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
		t.Errorf("expected AutomountServiceAccountToken false")
	}
	if pod.ActiveDeadlineSeconds == nil {
		t.Errorf("expected ActiveDeadlineSeconds to be set")
	} else if strings.Contains(containerName, "upgrade") && *pod.ActiveDeadlineSeconds < 25*60 {
		// kubeadm can take up to 5 minutes for each of four static pods
		// and rolls back by itself; a shorter deadline can kill it
		// halfway through.
		t.Errorf("upgrade pod deadline = %ds, want more than kubeadm's own worst case", *pod.ActiveDeadlineSeconds)
	}
	if job.Spec.TTLSecondsAfterFinished == nil {
		t.Errorf("expected TTLSecondsAfterFinished to be set")
	}
	if pod.ServiceAccountName != executorServiceAccount {
		t.Errorf("expected dedicated executor ServiceAccount, got %q", pod.ServiceAccountName)
	}
	if container.TerminationMessagePolicy != corev1.TerminationMessageFallbackToLogsOnError {
		t.Errorf("expected the log tail as termination message, got %q", container.TerminationMessagePolicy)
	}

	sc := container.SecurityContext
	if sc == nil {
		t.Fatalf("expected a SecurityContext")
	}
	if sc.Privileged != nil && *sc.Privileged {
		t.Errorf("expected privileged to not be set - capabilities should be narrowed instead")
	}
	if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
		t.Errorf("expected AllowPrivilegeEscalation false")
	}
	if sc.ReadOnlyRootFilesystem == nil || !*sc.ReadOnlyRootFilesystem {
		t.Errorf("expected ReadOnlyRootFilesystem true")
	}
	if sc.Capabilities == nil || len(sc.Capabilities.Drop) != 1 || sc.Capabilities.Drop[0] != "ALL" {
		t.Fatalf("expected capabilities to drop ALL, got %+v", sc.Capabilities)
	}
	// Exactly these: SYS_PTRACE to open /proc/1/ns/*, SYS_ADMIN to setns
	// into them, SYS_CHROOT for nsenter --mount, DAC_OVERRIDE for kubeadm's
	// preflight writes under /sys/fs/cgroup. A new one must be a decision.
	want := []corev1.Capability{"DAC_OVERRIDE", "SYS_ADMIN", "SYS_CHROOT", "SYS_PTRACE"}
	got := slices.Clone(sc.Capabilities.Add)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("expected added capabilities %v, got %v", want, got)
	}

	wantAppArmorAnnotation := "container.apparmor.security.beta.kubernetes.io/" + containerName
	if got := job.Spec.Template.Annotations[wantAppArmorAnnotation]; got != "unconfined" {
		t.Errorf(
			"expected pod template annotation %q to be %q (containerd's default AppArmor profile "+
				"denies ptrace regardless of capabilities), got %q",
			wantAppArmorAnnotation,
			"unconfined",
			got,
		)
	}

	if len(container.VolumeMounts) != 0 {
		t.Errorf("expected no volume mounts (nsenter needs no host mount), got %+v", container.VolumeMounts)
	}
	if len(pod.Volumes) != 0 {
		t.Errorf("expected no volumes at all, got %+v", pod.Volumes)
	}
}

// everyPin has a distinct value for each checksum, and pinEnv the variable
// the executor scripts read each from.
var (
	everyPin = pinnedChecksums{kubeadm: "ka", kubeadmDeb: "kad", kubelet: "kb", kubeletDeb: "kd",
		kubectl: "kc", kubectlDeb: "kcd"}
	pinEnv = map[string]string{
		"KUBEADM_SHA256": "ka", "KUBEADM_DEB_SHA256": "kad", "KUBELET_SHA256": "kb",
		"KUBELET_DEB_SHA256": "kd", "KUBECTL_SHA256": "kc", "KUBECTL_DEB_SHA256": "kcd",
	}
)

// checksPinsTheScriptReads fails unless the container passes the pin of
// every checksum variable the script exports, so a script never falls
// back to an unpinned fetch for want of one.
func checksPinsTheScriptReads(t *testing.T, container corev1.Container, script string) {
	t.Helper()
	read := regexp.MustCompile(`(?m)^export ([A-Z_]+_SHA256)=`).FindAllStringSubmatch(script, -1)
	if len(read) == 0 {
		t.Fatal("the script reads no checksums")
	}
	for _, m := range read {
		want, known := pinEnv[m[1]]
		if !known {
			t.Errorf("the script reads %s, which no pin is passed in", m[1])
			continue
		}
		if got := envValue(container, m[1]); got != want {
			t.Errorf("expected %s=%q, got %q", m[1], want, got)
		}
	}
}

// TestBuildUpgradeJob_PassesEveryPinnedChecksum: the script installs
// kubeadm, the kubelet and kubectl each as a release binary or a package,
// depending on how the host installed it, so it needs the pin for both.
func TestBuildUpgradeJob_PassesEveryPinnedChecksum(t *testing.T) {
	job := buildUpgradeJob("worker-1", "v1.30.0", "", stepsFor("", false), everyPin)
	checksPinsTheScriptReads(t, job.Spec.Template.Spec.Containers[0], executorScripts(t)["upgrade.sh"])
}

// TestBuildPreflightJob_PassesThePinsItChecks: preflight compares the
// packages the upgrade will install with their pins.
func TestBuildPreflightJob_PassesThePinsItChecks(t *testing.T) {
	job := buildPreflightJob("cp-1", "v1.30.0", "apply", everyPin, "")
	checksPinsTheScriptReads(t, job.Spec.Template.Spec.Containers[0], executorScripts(t)["preflight.sh"])
}

// TestArtifactSources_ReachEveryExecutorJob: a cluster that fetches
// through mirrors configures them once, on the manager, and every Job that
// fetches anything must then use them. Nothing but the known settings may
// reach these Jobs, which run as root on the node.
func TestArtifactSources_ReachEveryExecutorJob(t *testing.T) {
	t.Cleanup(func() {
		for _, name := range ArtifactSourceSettings {
			_ = SetArtifactSource(name, "")
		}
	})
	jobs := func() map[string]*batchv1.Job {
		return map[string]*batchv1.Job{
			"upgrade":   buildUpgradeJob("worker-1", "v1.30.0", "", stepsFor("", false), pinnedChecksums{}),
			"preflight": buildPreflightJob("worker-1", "v1.30.0", "node", pinnedChecksums{}, ""),
		}
	}

	for kind, job := range jobs() {
		for _, name := range ArtifactSourceSettings {
			if got := envValue(job.Spec.Template.Spec.Containers[0], name); got != "" {
				t.Errorf("%s Job sets %s=%q with no source configured", kind, name, got)
			}
		}
	}

	if err := SetArtifactSource("LD_PRELOAD", "/tmp/evil.so"); err == nil {
		t.Error("expected a setting outside ArtifactSourceSettings to be refused")
	}
	for _, name := range ArtifactSourceSettings {
		if err := SetArtifactSource(name, "https://mirror.example/"+name); err != nil {
			t.Fatal(err)
		}
	}
	for kind, job := range jobs() {
		c := job.Spec.Template.Spec.Containers[0]
		for _, name := range ArtifactSourceSettings {
			if got, want := envValue(c, name), "https://mirror.example/"+name; got != want {
				t.Errorf("%s Job: %s = %q, want %q", kind, name, got, want)
			}
		}
		if got := envValue(c, "LD_PRELOAD"); got != "" {
			t.Errorf("%s Job carries a refused setting: LD_PRELOAD=%q", kind, got)
		}
	}
}

// TestEveryNodeJob_IsNodeCriticalWithoutResources: every pod the operator
// runs on a node must survive the node coming under pressure, which an
// upgrade's downloads, etcd snapshot and kubeadm backup can cause
// themselves. Requests would let the kubelet evict a workload to admit it,
// and a memory limit would cap kubeadm and dpkg, which run in its cgroup.
func TestEveryNodeJob_IsNodeCriticalWithoutResources(t *testing.T) {
	jobs := map[string]*batchv1.Job{
		"upgrade":    buildUpgradeJob("worker-1", "v1.30.0", "", stepsFor("", false), pinnedChecksums{}),
		"preflight":  buildPreflightJob("worker-1", "v1.30.0", "node", pinnedChecksums{}, ""),
		"etcd check": buildEtcdctlHealthCheckJob("cp-1", testEtcdPod("cp-1", "3.6.5-0")),
		"snapshot":   testEtcdSnapshotJob(),
	}
	for kind, job := range jobs {
		spec := job.Spec.Template.Spec
		if spec.PriorityClassName != "system-node-critical" {
			t.Errorf("%s Job: priorityClassName %q, want system-node-critical", kind, spec.PriorityClassName)
		}
		for _, c := range append(slices.Clone(spec.InitContainers), spec.Containers...) {
			if len(c.Resources.Requests) > 0 || len(c.Resources.Limits) > 0 {
				t.Errorf("%s Job: container %s sets resources %+v, want none", kind, c.Name, c.Resources)
			}
		}
	}
}

func TestIgnorePreflightErrors(t *testing.T) {
	t.Cleanup(func() { _ = SetIgnorePreflightErrors("") })
	jobs := func() map[string]*batchv1.Job {
		return map[string]*batchv1.Job{
			"upgrade":   buildUpgradeJob("worker-1", "v1.30.0", "", stepsFor("", false), pinnedChecksums{}),
			"preflight": buildPreflightJob("worker-1", "v1.30.0", "node", pinnedChecksums{}, ""),
		}
	}
	for kind, job := range jobs() {
		if got := envValue(job.Spec.Template.Spec.Containers[0], ignorePreflightErrorsEnv); got != "" {
			t.Errorf("%s Job ignores %q with nothing configured", kind, got)
		}
	}

	for _, bad := range []string{"all", "ALL", "SystemVerification,All", "Swap;reboot", "$(id)", "Swap,,NumCPU", " "} {
		if err := SetIgnorePreflightErrors(bad); err == nil {
			t.Errorf("expected %q to be refused", bad)
		}
	}

	if err := SetIgnorePreflightErrors(" SystemVerification, FileContent--proc-sys-net-ipv4-ip_forward "); err != nil {
		t.Fatal(err)
	}
	want := "SystemVerification,FileContent--proc-sys-net-ipv4-ip_forward"
	for kind, job := range jobs() {
		if got := envValue(job.Spec.Template.Spec.Containers[0], ignorePreflightErrorsEnv); got != want {
			t.Errorf("%s Job: %s = %q, want %q", kind, ignorePreflightErrorsEnv, got, want)
		}
	}

	// A refused value leaves the setting as it was, so a typo cannot
	// widen what is ignored.
	if err := SetIgnorePreflightErrors("all"); err == nil {
		t.Fatal("expected all to be refused")
	}
	if ignorePreflightErrors != want {
		t.Errorf("a refused value changed the setting to %q", ignorePreflightErrors)
	}
}

// TestExecutorJobs_MeetTheAdmissionPolicy: the executor namespace's
// admission policy refuses any Job that does not look like the operator's,
// so every Job the operator builds must meet it, as written in
// config/executor/admission_policy.yaml: its name prefix, ServiceAccount
// and namespace, and an image that is EXECUTOR_IMAGE or an etcd image
// already on the node.
func TestExecutorJobs_MeetTheAdmissionPolicy(t *testing.T) {
	policy, err := os.ReadFile(filepath.Join("..", "..", "..", "config", "executor", "admission_policy.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	quoted := func(pattern string) string {
		t.Helper()
		m := regexp.MustCompile(pattern).FindSubmatch(policy)
		if m == nil {
			t.Fatalf("the policy has no %s", pattern)
		}
		return string(m[1])
	}
	prefix := quoted(`object\.metadata\.name\.startsWith\('([^']+)'\)`)
	serviceAccount := quoted(`variables\.pod\.serviceAccountName == '([^']+)'`)
	etcdImage := regexp.MustCompile(quoted(`c\.image\.matches\('([^']+)'\)`))
	if got := quoted(`kubernetes\.io/metadata\.name: (\S+)`); got != ExecutorNamespace {
		t.Errorf("the policy holds namespace %s, the Jobs run in %s", got, ExecutorNamespace)
	}

	previous := ExecutorImage
	t.Cleanup(func() { ExecutorImage = previous })
	ExecutorImage = "ghcr.io/o/executor:v0.1.0"
	etcdPod := testEtcdPod("cp-1", "3.6.5-0")
	jobs := map[string]*batchv1.Job{
		"upgrade":       buildUpgradeJob("cp-1", "v1.30.0", "", stepsFor("", true), pinnedChecksums{}),
		"preflight":     buildPreflightJob("cp-1", "v1.30.0", "apply", pinnedChecksums{}, ""),
		"etcd health":   buildEtcdctlHealthCheckJob("cp-1", etcdPod),
		"etcd snapshot": buildEtcdSnapshotJob("cp-1", "up-1234abcd-v1.31.0.db", "up-1234abcd-", etcdPod),
	}
	for name, job := range jobs {
		t.Run(name, func(t *testing.T) {
			if !strings.HasPrefix(job.Name, prefix) {
				t.Errorf("name %q does not start with %s", job.Name, prefix)
			}
			if job.Namespace != ExecutorNamespace {
				t.Errorf("namespace %q, want %s", job.Namespace, ExecutorNamespace)
			}
			pod := job.Spec.Template.Spec
			if pod.ServiceAccountName != serviceAccount {
				t.Errorf("ServiceAccount %q, the policy allows %s", pod.ServiceAccountName, serviceAccount)
			}
			if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
				t.Error("the policy requires automountServiceAccountToken: false")
			}
			for _, c := range append(slices.Clone(pod.InitContainers), pod.Containers...) {
				onNode := c.ImagePullPolicy == corev1.PullNever && etcdImage.MatchString(c.Image)
				if c.Image != ExecutorImage && !onNode {
					t.Errorf("container %s runs %q (pull policy %q), which the policy refuses",
						c.Name, c.Image, c.ImagePullPolicy)
				}
			}
		})
	}
}

// TestSetExecutorImage: the executor runs as root on every node, so only an
// image one build answers to is accepted: a tag other than latest, or a
// digest. Latest, or no tag, needs allowLatest.
func TestSetExecutorImage(t *testing.T) {
	previous := ExecutorImage
	t.Cleanup(func() { ExecutorImage = previous })
	digest := "@sha256:" + strings.Repeat("0123456789abcdef", 4)

	for _, image := range []string{
		"ghcr.io/o/executor:v0.1.0",
		"executor:test",
		"localhost:5000/executor:v1",
		"ghcr.io/o/executor" + digest,
		"ghcr.io/o/executor:latest" + digest,
		"localhost:5000/executor" + digest,
	} {
		if err := SetExecutorImage(image, false); err != nil {
			t.Errorf("%q refused: %v", image, err)
		} else if ExecutorImage != image {
			t.Errorf("ExecutorImage = %q after setting %q", ExecutorImage, image)
		}
	}

	latest := []string{
		"ghcr.io/o/executor:latest",
		"ghcr.io/o/executor",
		"executor",
		"localhost:5000/executor",
		"localhost:5000/executor:latest",
	}
	for _, image := range latest {
		if err := SetExecutorImage(image, false); err == nil {
			t.Errorf("%q accepted without allowLatest", image)
		} else if !strings.Contains(err.Error(), "ALLOW_LATEST_EXECUTOR_IMAGE") {
			t.Errorf("refusing %q does not say how to allow it: %v", image, err)
		}
	}
	for _, image := range latest {
		if err := SetExecutorImage(image, true); err != nil {
			t.Errorf("%q refused with allowLatest: %v", image, err)
		}
	}

	// Neither setting accepts no image, or a digest that pins nothing.
	for _, allowLatest := range []bool{false, true} {
		for _, image := range []string{"", "executor@sha256:abc", "executor@md5:" + strings.Repeat("0", 32),
			"executor:v1@sha256:" + strings.Repeat("A", 64)} {
			if err := SetExecutorImage(image, allowLatest); err == nil {
				t.Errorf("%q accepted (allowLatest %v)", image, allowLatest)
			}
		}
	}

	// A refused image leaves the setting as it was.
	if err := SetExecutorImage("executor:v2", false); err != nil {
		t.Fatal(err)
	}
	if err := SetExecutorImage("executor:latest", false); err == nil {
		t.Fatal("expected latest to be refused")
	}
	if ExecutorImage != "executor:v2" {
		t.Errorf("a refused image changed the setting to %q", ExecutorImage)
	}
}

// TestKubeadmPatchesDir: the patches directory reaches both the preflight
// and the upgrade Jobs, and only an absolute, clean path is accepted, since
// the scripts hand it to kubeadm on the host.
func TestKubeadmPatchesDir(t *testing.T) {
	t.Cleanup(func() { _ = SetKubeadmPatchesDir("") })
	jobs := func() map[string]*batchv1.Job {
		return map[string]*batchv1.Job{
			"upgrade":   buildUpgradeJob("worker-1", "v1.30.0", "", stepsFor("", false), pinnedChecksums{}),
			"preflight": buildPreflightJob("worker-1", "v1.30.0", "node", pinnedChecksums{}, ""),
		}
	}
	for kind, job := range jobs() {
		if got := envValue(job.Spec.Template.Spec.Containers[0], kubeadmPatchesDirEnv); got != "" {
			t.Errorf("%s Job passes patches %q with none set", kind, got)
		}
	}

	for _, bad := range []string{
		"patches", "/etc/kubernetes/patches/", "/etc/../root", "/", "/a b", "/a;reboot", "/$(id)",
	} {
		if err := SetKubeadmPatchesDir(bad); err == nil {
			t.Errorf("expected %q to be refused", bad)
		}
	}
	if err := SetKubeadmPatchesDir("/etc/kubernetes/patches"); err != nil {
		t.Fatal(err)
	}
	for kind, job := range jobs() {
		if got := envValue(job.Spec.Template.Spec.Containers[0], kubeadmPatchesDirEnv); got != "/etc/kubernetes/patches" {
			t.Errorf("%s Job: %s = %q, want /etc/kubernetes/patches", kind, kubeadmPatchesDirEnv, got)
		}
	}
	if err := SetKubeadmPatchesDir("relative"); err == nil || kubeadmPatchesDir != "/etc/kubernetes/patches" {
		t.Errorf("a refused value must leave the setting as it was, got %q (%v)", kubeadmPatchesDir, err)
	}
}

func TestBuildPreflightJob(t *testing.T) {
	job := buildPreflightJob("cp-1", "v1.30.0", "apply", pinnedChecksums{kubeadm: "abc123", kubeletDeb: "def456"}, "")
	container := job.Spec.Template.Spec.Containers[0]

	if !slices.Equal(container.Command, []string{"/usr/local/bin/preflight.sh"}) {
		t.Errorf("expected the preflight script as command, got %v", container.Command)
	}
	for name, want := range map[string]string{
		"TARGET_VERSION":           "v1.30.0",
		"PREFLIGHT_MODE":           "apply",
		"KUBEADM_SHA256":           "abc123",
		"KUBELET_DEB_SHA256":       "def456",
		"ALLOW_UNPINNED_CHECKSUMS": "false",
	} {
		if got := envValue(container, name); got != want {
			t.Errorf("expected %s=%q, got %q", name, want, got)
		}
	}
	if job.Labels[nodeNameLabel] != "cp-1" || job.Labels[targetVerLabel] != "v1.30.0" {
		t.Errorf("expected node and target labels, got %v", job.Labels)
	}

	if again := buildPreflightJob("cp-1", "v1.30.0", "node", pinnedChecksums{}, ""); again.Name != job.Name {
		t.Errorf("expected the same (node, version) to produce the same name, got %q and %q", job.Name, again.Name)
	}
	if other := buildPreflightJob("cp-2", "v1.30.0", "apply", pinnedChecksums{}, ""); other.Name == job.Name {
		t.Errorf("expected different nodes to produce different names")
	}
	if next := buildPreflightJob("cp-1", "v1.31.0", "apply", pinnedChecksums{}, ""); next.Name == job.Name {
		t.Errorf("expected different targets to produce different names")
	}
	stages := []upgradev1alpha1.UpgradeStage{
		"", upgradev1alpha1.StageControlPlaneComponents, upgradev1alpha1.StageKubelet,
	}
	for _, stage := range stages {
		if jobNameFor("cp-1", "v1.30.0", stage) == job.Name {
			t.Errorf("expected preflight and upgrade Jobs never to share a name (stage %q)", stage)
		}
	}
}

// TestExecutorJobs_RolledBackKubeadmIsNotRetried: a retry of a kubeadm run
// that rolled back would take the node's control plane down again for as
// long as kubeadm waits, so only the upgrade Job fails at once on the exit
// code that marks it, and keeps its retries for everything else. A
// preflight Job changes nothing, so it has no such rule.
func TestExecutorJobs_RolledBackKubeadmIsNotRetried(t *testing.T) {
	job := buildUpgradeJob("cp-1", "v1.30.0", upgradev1alpha1.StageControlPlaneComponents,
		stepsFor(upgradev1alpha1.StageControlPlaneComponents, true), pinnedChecksums{})
	if *job.Spec.BackoffLimit != 2 {
		t.Errorf("backoffLimit = %d, want 2 for a pod lost with its node", *job.Spec.BackoffLimit)
	}
	policy := job.Spec.PodFailurePolicy
	if policy == nil || len(policy.Rules) != 1 {
		t.Fatalf("expected one pod failure policy rule, got %+v", policy)
	}
	rule := policy.Rules[0]
	if rule.Action != batchv1.PodFailurePolicyActionFailJob || rule.OnExitCodes == nil ||
		rule.OnExitCodes.ContainerName == nil || *rule.OnExitCodes.ContainerName != upgradeContainer ||
		rule.OnExitCodes.Operator != batchv1.PodFailurePolicyOnExitCodesOpIn ||
		!slices.Equal(rule.OnExitCodes.Values, []int32{kubeadmRolledBackExit}) {
		t.Errorf("expected FailJob on exit code %d of %s, got %+v", kubeadmRolledBackExit, upgradeContainer, rule)
	}
	container := job.Spec.Template.Spec.Containers[0]
	if container.Name != upgradeContainer {
		t.Errorf("container is %q, but the rule names %q", container.Name, upgradeContainer)
	}
	if got := envValue(container, kubeadmRolledBackExitEnv); got != strconv.Itoa(int(kubeadmRolledBackExit)) {
		t.Errorf("%s = %q, want %d", kubeadmRolledBackExitEnv, got, kubeadmRolledBackExit)
	}

	if p := buildPreflightJob("cp-1", "v1.30.0", "apply", pinnedChecksums{}, "").Spec.PodFailurePolicy; p != nil {
		t.Errorf("expected no pod failure policy on a preflight Job, got %+v", p)
	}
}

// TestBuildUpgradeJob_ContainerdSocketGID: when configured, the
// pod-level SupplementalGroups must carry the CRI socket's group, so
// configurations that set it keep working.
func TestBuildUpgradeJob_ContainerdSocketGID(t *testing.T) {
	t.Cleanup(func() { ContainerdSocketGID = nil })

	t.Run("unset by default", func(t *testing.T) {
		ContainerdSocketGID = nil
		job := buildUpgradeJob("worker-1", "v1.30.0", "", stepsFor("", false), pinnedChecksums{})
		if job.Spec.Template.Spec.SecurityContext != nil {
			t.Errorf(
				"expected no pod-level SecurityContext when unset, got %+v",
				job.Spec.Template.Spec.SecurityContext,
			)
		}
	})

	t.Run("added as a supplemental group when configured", func(t *testing.T) {
		SetContainerdSocketGID(1000)
		job := buildUpgradeJob("worker-1", "v1.30.0", "", stepsFor("", false), pinnedChecksums{})
		sc := job.Spec.Template.Spec.SecurityContext
		if sc == nil || len(sc.SupplementalGroups) != 1 || sc.SupplementalGroups[0] != 1000 {
			t.Errorf("expected SupplementalGroups [1000], got %+v", sc)
		}
	})
}

func TestBuildUpgradeJob_ApplyVsNodeCommandSelection(t *testing.T) {
	applyJob := buildUpgradeJob("cp-1", "v1.30.0", "", stepsFor("", true), pinnedChecksums{})
	nodeJob := buildUpgradeJob("cp-2", "v1.30.0", "", stepsFor("", false), pinnedChecksums{})

	if mode := envValue(applyJob.Spec.Template.Spec.Containers[0], "UPGRADE_MODE"); mode != "apply" {
		t.Errorf("expected THE first control-plane node's Job  to set UPGRADE_MODE=apply, got: %s", mode)
	}
	if mode := envValue(nodeJob.Spec.Template.Spec.Containers[0], "UPGRADE_MODE"); mode != "node" {
		t.Errorf("expected subsequent nodes' Jobs to set UPGRADE_MODE=node, got: %s", mode)
	}
}

// TestBuildUpgradeJob_StageSelectsSteps pins what each stage runs: the
// components stage must never touch the kubelet (it would run ahead of
// older API servers), the kubelet stage must never re-run kubeadm, and a
// single-pass group does both.
func TestBuildUpgradeJob_StageSelectsSteps(t *testing.T) {
	cases := []struct {
		name        string
		stage       upgradev1alpha1.UpgradeStage
		useApply    bool
		wantMode    string
		wantKubelet string
	}{
		{"components stage, first node", upgradev1alpha1.StageControlPlaneComponents, true, "apply", "false"},
		{"components stage, later node", upgradev1alpha1.StageControlPlaneComponents, false, "node", "false"},
		{"kubelet stage ignores apply", upgradev1alpha1.StageKubelet, true, "none", "true"},
		{"kubelet stage", upgradev1alpha1.StageKubelet, false, "none", "true"},
		{"single pass", "", false, "node", "true"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			job := buildUpgradeJob("cp-1", "v1.31.0", tc.stage, stepsFor(tc.stage, tc.useApply), pinnedChecksums{})
			c := job.Spec.Template.Spec.Containers[0]
			if got := envValue(c, "UPGRADE_MODE"); got != tc.wantMode {
				t.Errorf("UPGRADE_MODE = %q, want %q", got, tc.wantMode)
			}
			if got := envValue(c, "UPGRADE_KUBELET"); got != tc.wantKubelet {
				t.Errorf("UPGRADE_KUBELET = %q, want %q", got, tc.wantKubelet)
			}
		})
	}
}

// TestJobNameFor_DistinctPerStage: a finished components-stage Job can
// still exist (TTL) when the kubelet stage starts on the same node, and
// must not be picked up as the kubelet Job.
func TestJobNameFor_DistinctPerStage(t *testing.T) {
	names := map[string]upgradev1alpha1.UpgradeStage{}
	stages := []upgradev1alpha1.UpgradeStage{"", upgradev1alpha1.StageControlPlaneComponents, upgradev1alpha1.StageKubelet}
	for _, stage := range stages {
		n := jobNameFor("cp-1", "v1.31.0", stage)
		if prev, dup := names[n]; dup {
			t.Fatalf("stages %q and %q share Job name %q", prev, stage, n)
		}
		names[n] = stage
	}
}

func envValue(container corev1.Container, name string) string {
	for _, e := range container.Env {
		if e.Name == name {
			return e.Value
		}
	}
	return ""
}

// hostBodyStart marks where each executor script hands a single-quoted
// body to a shell running in the host's namespaces.
const hostBodyStart = "/bin/sh -c '\n"

// TestExecutorScriptsParse syntax-checks the scripts baked into the
// executor image, which nothing else in `make test` exercises. Each script
// is checked twice: as a whole, and the host-side body passed to
// `nsenter ... /bin/sh -c '...'` on its own, since that body is just a
// string to the outer shell. A single apostrophe in a comment inside the
// body (e.g. "the Job's") ends the quoted string early and breaks every
// upgrade.
func TestExecutorScriptsParse(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("sh not available")
	}
	scripts, err := filepath.Glob(filepath.Join("..", "..", "..", "images", "kubeadm-executor", "*.sh"))
	if err != nil {
		t.Fatal(err)
	}
	if len(scripts) == 0 {
		t.Fatal("found no executor scripts to check")
	}

	for _, path := range scripts {
		t.Run(filepath.Base(path), func(t *testing.T) {
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if out, err := exec.CommandContext(t.Context(), sh, "-n", path).CombinedOutput(); err != nil {
				t.Fatalf("script does not parse: %v\n%s", err, out)
			}

			text := string(src)
			_, body, found := strings.Cut(text, hostBodyStart)
			if !found {
				t.Fatalf("no %q host body found", strings.TrimSpace(hostBodyStart))
			}
			end := strings.LastIndex(body, "\n'")
			if end == -1 {
				t.Fatal("host body has no closing quote")
			}
			body = body[:end]
			if strings.Contains(body, "'") {
				t.Fatal(
					"host body contains a single quote, which ends the quoted string early; use double quotes instead",
				)
			}

			check := exec.CommandContext(t.Context(), sh, "-n")
			check.Stdin = strings.NewReader(body)
			if out, err := check.CombinedOutput(); err != nil {
				t.Fatalf("host body does not parse: %v\n%s", err, out)
			}
		})
	}
}

// executorScripts returns the scripts baked into the executor image, by
// base name.
func executorScripts(t *testing.T) map[string]string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("..", "..", "..", "images", "kubeadm-executor", "*.sh"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("found no executor scripts (err %v)", err)
	}
	scripts := map[string]string{}
	for _, p := range paths {
		src, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		scripts[filepath.Base(p)] = string(src)
	}
	return scripts
}

// fetchDefinition returns the one line of script that defines fetch().
func fetchDefinition(t *testing.T, script string) string {
	t.Helper()
	for line := range strings.Lines(script) {
		if strings.HasPrefix(line, "fetch() ") {
			return strings.TrimSpace(line)
		}
	}
	return ""
}

// TestExecutorFetch_EveryDownloadIsBounded: a download from a server that
// accepts the connection and then stalls would otherwise hold the Job
// until its deadline (30 minutes for an upgrade), with nothing to say why.
// Every download goes through fetch(), which gives up on a stall and
// retries what curl counts as transient.
func TestExecutorFetch_EveryDownloadIsBounded(t *testing.T) {
	var want string
	for name, script := range executorScripts(t) {
		def := fetchDefinition(t, script)
		if def == "" {
			t.Errorf("%s defines no fetch()", name)
			continue
		}
		if want == "" {
			want = def
		} else if def != want {
			t.Errorf("%s defines fetch() differently:\n%s\nwant\n%s", name, def, want)
		}
		for line := range strings.Lines(script) {
			code, _, _ := strings.Cut(line, "#")
			if strings.Contains(code, "curl ") && !strings.HasPrefix(line, "fetch() ") {
				t.Errorf("%s calls curl directly, not through fetch(): %s", name, strings.TrimSpace(line))
			}
		}
	}
	for _, flag := range []string{"--connect-timeout 20", "--speed-limit 1024", "--speed-time 60", "--retry 3", "-f"} {
		if !strings.Contains(want, flag) {
			t.Errorf("fetch() lacks %s: %s", flag, want)
		}
	}
	if strings.Contains(want, "--max-time") || strings.Contains(want, " -m ") {
		t.Errorf("fetch() limits the whole transfer, which a large file on a slow link can exceed: %s", want)
	}
}

// TestExecutorFetch_PreflightOutlastsAStalledDownload: a preflight pod
// killed at its deadline reports nothing about why, so its deadline must
// leave room for a stalled download to give up by itself first.
func TestExecutorFetch_PreflightOutlastsAStalledDownload(t *testing.T) {
	def := fetchDefinition(t, executorScripts(t)["preflight.sh"])
	flag := func(name string) int {
		t.Helper()
		_, rest, ok := strings.Cut(def, name+" ")
		if !ok {
			t.Fatalf("fetch() has no %s: %s", name, def)
		}
		n, err := strconv.Atoi(strings.Fields(rest)[0])
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return n
	}
	attempts := flag("--retry") + 1
	worst := time.Duration(attempts*flag("--speed-time")+(attempts-1)*flag("--retry-delay")) * time.Second
	if worst != fetchWorstCase {
		t.Errorf("fetch() as defined can take %s to give up, but fetchWorstCase is %s", worst, fetchWorstCase)
	}
	job := buildPreflightJob("w1", "v1.31.0", "node", pinnedChecksums{}, "")
	deadline := time.Duration(*job.Spec.Template.Spec.ActiveDeadlineSeconds) * time.Second
	if deadline < worst+2*time.Minute {
		t.Errorf("preflight pod deadline %s leaves under 2 minutes after a download that gives up at %s", deadline, worst)
	}
}

// TestExecutorFetch_Behaviour runs fetch() as the scripts define it, with
// its waits shortened, against servers that misbehave in each way it must
// handle.
func TestExecutorFetch_Behaviour(t *testing.T) {
	if _, err := exec.LookPath("curl"); err != nil {
		t.Skip("curl not available")
	}
	def := fetchDefinition(t, executorScripts(t)["upgrade.sh"])
	quick := strings.NewReplacer("--speed-time 60", "--speed-time 2", "--retry-delay 5", "--retry-delay 1",
		"--connect-timeout 20", "--connect-timeout 2").Replace(def)

	cases := []struct {
		name string
		// handler serves attempt n, counted from 1; block until done to
		// stall.
		handler      func(w http.ResponseWriter, n int32, done <-chan struct{})
		wantOK       bool
		wantAttempts int32
	}{
		{
			name: "stalls partway through the body",
			handler: func(w http.ResponseWriter, _ int32, done <-chan struct{}) {
				w.Header().Set("Content-Length", "1000000")
				_, _ = w.Write([]byte("partial"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				<-done
			},
			wantAttempts: 4,
		},
		{
			name:         "never answers",
			handler:      func(_ http.ResponseWriter, _ int32, done <-chan struct{}) { <-done },
			wantAttempts: 4,
		},
		{
			name: "unavailable twice, then serves",
			handler: func(w http.ResponseWriter, n int32, _ <-chan struct{}) {
				if n <= 2 {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				_, _ = w.Write([]byte("artifact"))
			},
			wantOK:       true,
			wantAttempts: 3,
		},
		{
			name:         "not found is not retried",
			handler:      func(w http.ResponseWriter, _ int32, _ <-chan struct{}) { w.WriteHeader(http.StatusNotFound) },
			wantAttempts: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var attempts atomic.Int32
			done := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				tc.handler(w, attempts.Add(1), mergeDone(done, r.Context().Done()))
			}))
			t.Cleanup(srv.Close)
			t.Cleanup(func() { close(done) })

			out := filepath.Join(t.TempDir(), "artifact")
			// Bounded, so a fetch() that never gives up fails here
			// rather than hanging the suite. curl runs as a child of sh, so
			// the whole process group is killed: killing sh alone leaves
			// curl holding the output pipe open.
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			cmd := exec.CommandContext(ctx, "sh", "-c", quick+"\nfetch -o \"$1\" \"$2\"", "sh", out, srv.URL)
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
			cmd.WaitDelay = 5 * time.Second
			start := time.Now()
			output, err := cmd.CombinedOutput()
			if (err == nil) != tc.wantOK {
				t.Fatalf("fetch err = %v, want success %v\n%s", err, tc.wantOK, output)
			}
			if got := attempts.Load(); got != tc.wantAttempts {
				t.Errorf("attempts = %d, want %d", got, tc.wantAttempts)
			}
			if elapsed := time.Since(start); elapsed > 30*time.Second {
				t.Errorf("fetch took %s, want it to give up on a stall within seconds", elapsed)
			}
			if tc.wantOK {
				if got, _ := os.ReadFile(out); string(got) != "artifact" {
					t.Errorf("downloaded %q, want %q", got, "artifact")
				}
			}
		})
	}
}

// mergeDone returns a channel closed when either a or b is.
func mergeDone(a, b <-chan struct{}) <-chan struct{} {
	merged := make(chan struct{})
	go func() {
		select {
		case <-a:
		case <-b:
		}
		close(merged)
	}()
	return merged
}

// TestExecutorScripts_KeepTemporaryFilesPrivate: the scripts run as root
// on the host. Any user of the node can create a fixed name in /tmp first
// and keep the right to write it, so root would install or read what that
// user put there, such as a kubeadm swapped in after its checksum was
// checked. upgrade.sh keeps everything it writes along the way in a
// directory made for the run that only root can enter, and removes it when
// it ends.
func TestExecutorScripts_KeepTemporaryFilesPrivate(t *testing.T) {
	inTmp := regexp.MustCompile(`(^|[^\w./-])/tmp\b`)
	for name, script := range executorScripts(t) {
		for i, line := range strings.Split(script, "\n") {
			code, _, _ := strings.Cut(line, "#")
			if inTmp.MatchString(code) {
				t.Errorf("%s:%d writes under /tmp: %s", name, i+1, strings.TrimSpace(line))
			}
		}
	}

	script := executorScripts(t)["upgrade.sh"]
	const stateDir = "/var/lib/kubernetes-upgrade-operator"
	// From where the directory is chosen to the trap that removes it.
	_, rest, found := strings.Cut(script, "\nSTATE_DIR="+stateDir+"\n")
	trapAt := strings.Index(rest, "\ntrap ")
	if !found || trapAt < 0 {
		t.Fatal("upgrade.sh makes no work directory under " + stateDir)
	}
	trapLine, _, _ := strings.Cut(rest[trapAt+1:], "\n")
	state := filepath.Join(t.TempDir(), "state")
	setup := "STATE_DIR=" + state + "\n" + rest[:trapAt+1] + trapLine

	out, err := exec.CommandContext(t.Context(), "sh", "-c",
		"set -eu\n"+setup+"\necho \"${WORKDIR}\"\nls -ld \"${WORKDIR}\"").CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) != 2 || filepath.Dir(lines[0]) != state {
		t.Fatalf("work directory %q, want one made in %s; output:\n%s", lines[0], state, out)
	}
	if !strings.HasPrefix(lines[1], "drwx------") {
		t.Errorf("work directory is %s, want it open to its owner alone", strings.Fields(lines[1])[0])
	}
	if _, err := os.Stat(lines[0]); !os.IsNotExist(err) {
		t.Errorf("work directory %s left behind after the script ended (stat err %v)", lines[0], err)
	}
	if _, err := os.Stat(state); !os.IsNotExist(err) {
		t.Errorf("%s left behind empty after the script ended (stat err %v)", state, err)
	}
}

// TestExecutorScripts_FindTheKubeletSystemdRuns: the kubelet replaced, and
// asked for its version before and after, is the file the kubelet unit
// runs. The first kubelet on PATH can be another, such as a copy left in
// /usr/local/bin; replacing that would leave the unit running the old
// kubelet while the script's own version check passed. Both scripts find it
// the same way, so preflight judges the kubelet the upgrade replaces.
func TestExecutorScripts_FindTheKubeletSystemdRuns(t *testing.T) {
	bareKubelet := regexp.MustCompile(`command -v kubelet|(^|[\s(])kubelet --version`)
	var def string
	for name, script := range executorScripts(t) {
		for i, line := range strings.Split(script, "\n") {
			code, _, _ := strings.Cut(line, "#")
			if bareKubelet.MatchString(code) {
				t.Errorf("%s:%d finds the kubelet on PATH: %s", name, i+1, strings.TrimSpace(line))
			}
		}
		if !strings.Contains(script, "KUBELET_BIN=") {
			continue
		}
		start := strings.Index(script, "\nkubelet_unit_binary() {\n")
		end := strings.Index(script[max(start, 0):], "\n}\n")
		if start < 0 || end < 0 {
			t.Fatalf("%s sets KUBELET_BIN but defines no kubelet_unit_binary()", name)
		}
		if got := script[start : start+end+3]; def == "" {
			def = got
		} else if got != def {
			t.Errorf("%s defines kubelet_unit_binary() differently:\n%s\nwant\n%s", name, got, def)
		}
		if !strings.Contains(script, `KUBELET_BIN="$(kubelet_unit_binary)"`) {
			t.Errorf("%s does not take KUBELET_BIN from kubelet_unit_binary()", name)
		}
	}
	if def == "" {
		t.Fatal("no executor script finds the kubelet")
	}

	// What systemctl show -p ExecStart --value kubelet prints, as on a
	// kubeadm node.
	execStart := func(path string) string {
		return "{ path=" + path + " ; argv[]=" + path + " $KUBELET_KUBECONFIG_ARGS $KUBELET_CONFIG_ARGS " +
			"$KUBELET_KUBEADM_ARGS $KUBELET_EXTRA_ARGS ; ignore_errors=no ; start_time=[Wed 2026-12-16 23:51:31 UTC] " +
			"; stop_time=[n/a] ; pid=230 ; code=(null) ; status=0/0 }"
	}
	const kubelet = "#!/bin/sh\necho Kubernetes v1.35.2\n"
	cases := []struct {
		name string
		// unit is the file the unit runs, relative to the test's
		// directory; empty when systemd says nothing.
		unit     string
		files    map[string]string
		links    map[string]string
		want     string // the file printed, relative to the test's directory
		wantFail string
	}{
		{
			name: "another kubelet earlier on PATH",
			unit: "usr/bin/kubelet",
			files: map[string]string{
				"usr/bin/kubelet": kubelet, "usr/local/bin/kubelet": "#!/bin/sh\necho Kubernetes v1.34.0\n",
			},
			want: "usr/bin/kubelet",
		},
		{
			name:  "the unit runs a link",
			unit:  "usr/bin/kubelet",
			files: map[string]string{"opt/kubernetes/kubelet": kubelet},
			links: map[string]string{"usr/bin/kubelet": "opt/kubernetes/kubelet"},
			want:  "opt/kubernetes/kubelet",
		},
		{
			name:     "systemd knows no kubelet unit",
			files:    map[string]string{"usr/local/bin/kubelet": kubelet},
			wantFail: "could not read from systemd which file the kubelet unit",
		},
		{
			name:     "the unit runs something else",
			unit:     "usr/bin/wrapper",
			files:    map[string]string{"usr/bin/wrapper": "#!/bin/sh\necho starting\n"},
			wantFail: "runs " + "%s/usr/bin/wrapper, which is not a kubelet",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			write := func(rel, content string) {
				t.Helper()
				p := filepath.Join(dir, rel)
				if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(content), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			for rel, content := range tc.files {
				write(rel, content)
			}
			for rel, target := range tc.links {
				if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, rel)), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(filepath.Join(dir, target), filepath.Join(dir, rel)); err != nil {
					t.Fatal(err)
				}
			}
			systemctl := "#!/bin/sh\nexit 0\n"
			if tc.unit != "" {
				systemctl = fmt.Sprintf("#!/bin/sh\necho %q\n", execStart(filepath.Join(dir, tc.unit)))
			}
			write("stub/systemctl", systemctl)

			cmd := exec.CommandContext(t.Context(), "sh", "-c", "set -eu\n"+def+"\nkubelet_unit_binary")
			cmd.Env = append(os.Environ(), "PATH="+strings.Join([]string{
				filepath.Join(dir, "stub"), filepath.Join(dir, "usr/local/bin"), filepath.Join(dir, "usr/bin"),
				"/usr/bin", "/bin",
			}, ":"))
			var stdout, stderr strings.Builder
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			err = cmd.Run()
			if tc.wantFail != "" {
				want := tc.wantFail
				if strings.Contains(want, "%s") {
					want = fmt.Sprintf(want, dir)
				}
				if err == nil || !strings.Contains(stderr.String(), want) || stdout.Len() > 0 {
					t.Errorf("err=%v stdout=%q stderr=%q, want a failure saying %q and no file", err, stdout.String(),
						stderr.String(), want)
				}
				return
			}
			if got := strings.TrimSpace(stdout.String()); err != nil || got != filepath.Join(dir, tc.want) {
				t.Errorf("printed %q (err %v, stderr %q), want %s", got, err, stderr.String(), filepath.Join(dir, tc.want))
			}
		})
	}
}

// TestExecutorScripts_ShareTheirHelpers: preflight.sh judges a node by
// what upgrade.sh will do on it, so a helper both define is defined the
// same in both.
func TestExecutorScripts_ShareTheirHelpers(t *testing.T) {
	definition := regexp.MustCompile(`(?ms)^([a-z_]+)\(\) \{\n.*?^\}\n`)
	defined := map[string]map[string]string{}
	for name, script := range executorScripts(t) {
		for _, m := range definition.FindAllStringSubmatch(script, -1) {
			if defined[m[1]] == nil {
				defined[m[1]] = map[string]string{}
			}
			defined[m[1]][name] = m[0]
		}
	}
	for _, helper := range []string{
		"kubelet_unit_binary", "kube_deb_repo", "kube_deb_field", "kube_deb_index", "owned_by_dpkg",
		"deb_at_target", "kubectl_binary", "dep_names", "satisfied", "use_os_archive", "verified_os_release",
	} {
		defs := defined[helper]
		if defs["upgrade.sh"] == "" || defs["preflight.sh"] == "" {
			t.Errorf("%s() is not defined in both upgrade.sh and preflight.sh", helper)
			continue
		}
		if defs["upgrade.sh"] != defs["preflight.sh"] {
			t.Errorf("preflight.sh defines %s() differently:\n%s\nwant, as upgrade.sh does\n%s",
				helper, defs["preflight.sh"], defs["upgrade.sh"])
		}
	}
}

// TestExecutorPreflight_ProvesTheToolsCanBeInstalled runs the section of
// preflight.sh that looks up what the upgrade will fetch for the kubelet,
// kubeadm and kubectl, against a local server and stand-ins for dpkg,
// dpkg-query, rpm, gpgv and the tools. Found missing only by the upgrade,
// the node would already be cordoned and drained, and on a control-plane
// node kubeadm would already have upgraded its components.
func TestExecutorPreflight_ProvesTheToolsCanBeInstalled(t *testing.T) {
	script := executorScripts(t)["preflight.sh"]
	start := strings.Index(script, "\nKUBE_VERSION=\"${TARGET_VERSION#v}\"\n")
	end := strings.Index(script, "\necho \"fetching kubeadm ")
	if start < 0 || end < start {
		t.Fatal("preflight.sh has no install section before it fetches kubeadm")
	}
	functions := fetchDefinition(t, script) + "\n" + strings.Join(
		regexp.MustCompile(`(?ms)^[a-z_]+\(\) \{\n.*?^\}\n`).FindAllString(script, -1), "\n")

	const target = "v1.35.2"
	debSHA := strings.Repeat("ab", 32)
	entry := func(pkg, version, arch, sha, depends string) string {
		return fmt.Sprintf("Package: %s\nVersion: %s\nArchitecture: %s\nDepends: %s\n"+
			"Filename: pool/%s_%s_%s.deb\nSHA256: %s\n", pkg, version, arch, depends, pkg, version, arch, sha)
	}
	// Entries the lookup must pass over: another build, another
	// architecture, a version that only starts the same, and another
	// package of the same version.
	index := strings.Join([]string{
		entry("kubelet", "1.35.20-1.1", "amd64", strings.Repeat("00", 32), "conntrack"),
		entry("kubelet", "1.35.2-1.1", "arm64", strings.Repeat("11", 32), "conntrack"),
		entry("kubelet", "1.35.2-1.1", "amd64", debSHA, "iptables (>= 1.4.21), kmod, conntrack | conntrack-tools, ethtool"),
		entry("kubeadm", "1.35.2-1.1", "arm64", strings.Repeat("22", 32), "cri-tools (>= 1.30.0)"),
		entry("kubeadm", "1.35.2-1.1", "amd64", strings.Repeat("33", 32), "cri-tools (>= 1.30.0)"),
	}, "\n")
	indexWithout := entry("kubelet", "1.35.1-1.1", "amd64", debSHA, "conntrack")
	kubeadmDebSHA := strings.Repeat("33", 32)

	type tc struct {
		name           string
		current        string            // the kubelet's version now
		ownedByDpkg    bool              // dpkg owns the kubelet
		kubeadmDeb     bool              // dpkg owns kubeadm
		kubectl        string            // "bin", "deb", "rpm", or "" for something that is no kubectl
		kubectlVersion string            // what kubectl version --client says
		installed      string            // packages installed, name or name=version, for dpkg-query
		serve          map[string]string // path -> body; others are 404
		pinnedDeb      string
		pinnedKubeadm  string // the kubeadm package's pin
		gpgvFails      bool
		kubeletDirRO   bool
		kubeadmDirRO   bool
		kubectlDirRO   bool
		kubeadmCurrent bool   // kubeadm is already the pinned target
		wantFail       string // empty: passes
		wantFetched    []string
		wantNotFetched []string
	}
	const (
		kubeletRelease = "/release/v1.35.2/bin/linux/amd64/kubelet"
		kubectlRelease = "/release/v1.35.2/bin/linux/amd64/kubectl"
		kubeadmDeb     = "/deb/v1.35/pool/kubeadm_1.35.2-1.1_amd64.deb"
	)
	debServe := func(idx string) map[string]string {
		return map[string]string{"/deb/v1.35/Packages": idx, "/deb/v1.35/pool/kubelet_1.35.2-1.1_amd64.deb": "deb",
			kubeadmDeb: "deb"}
	}
	withRelease := func(m map[string]string, paths ...string) map[string]string {
		for _, p := range paths {
			m[p] = "bin"
		}
		return m
	}
	allDeps := "iptables kmod conntrack ethtool"
	cases := []tc{
		{name: "a binary kubelet whose release is there", current: "v1.34.5",
			serve:       map[string]string{kubeletRelease: "bin"},
			wantFetched: []string{kubeletRelease}},
		{name: "a binary kubelet whose release is missing", current: "v1.34.5",
			wantFail: "404"},
		{name: "a kubelet already at the target", current: target,
			wantNotFetched: []string{kubeletRelease, "/deb/v1.35/Packages"}},
		{name: "a kubelet that cannot be replaced", current: "v1.34.5", kubeletDirRO: true,
			serve:    map[string]string{kubeletRelease: "bin"},
			wantFail: "which cannot be written, so the upgrade cannot replace it"},
		{name: "a kubeadm that cannot be replaced", current: "v1.34.5", kubeadmDirRO: true,
			serve:    map[string]string{kubeletRelease: "bin"},
			wantFail: "kubeadm on"},
		{name: "a kubeadm already at the target where it cannot be written", current: "v1.34.5", kubeadmDirRO: true,
			kubeadmCurrent: true, serve: map[string]string{kubeletRelease: "bin"}},
		{name: "a deb kubelet with everything it needs", current: "v1.34.5", ownedByDpkg: true, installed: allDeps,
			pinnedDeb: debSHA, serve: debServe(index),
			wantFetched:    []string{"/deb/v1.35/pool/kubelet_1.35.2-1.1_amd64.deb"},
			wantNotFetched: []string{"/archive/dists/noble/InRelease"}},
		{name: "a repository without the target", current: "v1.34.5", ownedByDpkg: true, installed: allDeps,
			serve: debServe(indexWithout), wantFail: "could not find a kubelet 1.35.2 package for amd64"},
		{name: "a repository with another build than the pinned one", current: "v1.34.5", ownedByDpkg: true,
			installed: allDeps, pinnedDeb: strings.Repeat("cd", 32), serve: debServe(index),
			wantFail: "not the pinned " + strings.Repeat("cd", 32)},
		{name: "a repository index whose package is missing", current: "v1.34.5", ownedByDpkg: true,
			installed: allDeps, serve: map[string]string{"/deb/v1.35/Packages": index}, wantFail: "404"},
		{name: "a missing dependency the signed archive serves", current: "v1.34.5", ownedByDpkg: true,
			installed: "iptables kmod conntrack", serve: func() map[string]string {
				m := debServe(index)
				m["/archive/dists/noble/InRelease"] = "signed"
				return m
			}(),
			wantFetched: []string{"/archive/dists/noble/InRelease"}},
		{name: "a missing dependency and an archive the keyring does not vouch for", current: "v1.34.5",
			ownedByDpkg: true, installed: "iptables kmod conntrack", gpgvFails: true, serve: func() map[string]string {
				m := debServe(index)
				m["/archive/dists/noble/InRelease"] = "forged"
				return m
			}(),
			wantFail: "BAD signature"},
		{name: "a missing dependency and an archive out of reach", current: "v1.34.5", ownedByDpkg: true,
			installed: "iptables kmod conntrack", serve: debServe(index), wantFail: "404"},
		{name: "a deb kubeadm whose package is there", current: target, kubeadmDeb: true,
			installed: "kubeadm=1.34.5-1.1 cri-tools", pinnedKubeadm: kubeadmDebSHA, serve: debServe(index),
			wantFetched: []string{kubeadmDeb}},
		{name: "a deb kubeadm whose package is already the target", current: target, kubeadmDeb: true,
			installed: "kubeadm=1.35.2-1.1 cri-tools", serve: debServe(index),
			wantNotFetched: []string{"/deb/v1.35/Packages", kubeadmDeb}},
		{name: "a deb kubeadm of another build than the pinned one", current: target, kubeadmDeb: true,
			installed: "kubeadm=1.34.5-1.1 cri-tools", pinnedKubeadm: strings.Repeat("cd", 32), serve: debServe(index),
			wantFail: "the kubeadm 1.35.2 package in"},
		{name: "a deb kubeadm that cannot be replaced", current: target, kubeadmDeb: true, kubeadmDirRO: true,
			installed: "kubeadm=1.34.5-1.1 cri-tools", serve: debServe(index), wantFail: "kubeadm on"},
		{name: "a binary kubectl whose release is there", current: target, kubectl: "bin", kubectlVersion: "v1.34.5",
			serve: withRelease(map[string]string{}, kubectlRelease), wantFetched: []string{kubectlRelease}},
		{name: "a binary kubectl whose release is missing", current: target, kubectl: "bin", kubectlVersion: "v1.34.5",
			wantFail: "404"},
		{name: "a binary kubectl already at the target", current: target, kubectl: "bin", kubectlVersion: target,
			wantNotFetched: []string{kubectlRelease}},
		{name: "a kubectl that cannot be replaced", current: target, kubectl: "bin", kubectlVersion: "v1.34.5",
			kubectlDirRO: true, serve: withRelease(map[string]string{}, kubectlRelease), wantFail: "kubectl on"},
		{name: "a deb kubectl the repository lacks", current: target, kubectl: "deb", kubectlVersion: "v1.34.5",
			installed: "kubectl=1.34.5-1.1", serve: debServe(index),
			wantFail: "could not find a kubectl 1.35.2 package for amd64"},
		{name: "an rpm kubectl, which the upgrade leaves", current: target, kubectl: "rpm", kubectlVersion: "v1.34.5",
			wantNotFetched: []string{kubectlRelease, "/deb/v1.35/Packages"}},
		{name: "something else named kubectl, which the upgrade leaves", current: target,
			wantNotFetched: []string{kubectlRelease, "/deb/v1.35/Packages"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var mu sync.Mutex
			var fetched []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				fetched = append(fetched, r.URL.Path)
				mu.Unlock()
				body, ok := c.serve[r.URL.Path]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				_, _ = w.Write([]byte(body))
			}))
			t.Cleanup(srv.Close)

			// Resolved, as the script resolves the kubectl it finds.
			dir := resolvedTempDir(t)
			write := func(rel, content string, mode os.FileMode) string {
				t.Helper()
				p := filepath.Join(dir, rel)
				if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(content), mode); err != nil {
					t.Fatal(err)
				}
				return p
			}
			kubelet := write("kubelet/kubelet", "#!/bin/sh\necho Kubernetes "+c.current+"\n", 0o755)
			kubeadm := write("kubeadm/kubeadm", "#!/bin/sh\nexit 0\n", 0o755)
			kubectlSays := "#!/bin/sh\necho \"snap 2.67\"\n"
			if c.kubectl != "" {
				kubectlSays = "#!/bin/sh\necho \"Client Version: " + c.kubectlVersion + "\"\necho \"Kustomize Version: v5.7.1\"\n"
			}
			kubectl := write("kubectl/kubectl", kubectlSays, 0o755)
			var owned, rpmOwned []string
			if c.ownedByDpkg {
				owned = append(owned, kubelet)
			}
			if c.kubeadmDeb {
				owned = append(owned, kubeadm)
			}
			switch c.kubectl {
			case "deb":
				owned = append(owned, kubectl)
			case "rpm":
				rpmOwned = append(rpmOwned, kubectl)
			}
			write("stub/dpkg", fmt.Sprintf("#!/bin/sh\n[ \"$1\" = -S ] || exit 1\n"+
				"for p in %s; do [ \"$p\" = \"$2\" ] && exit 0; done\nexit 1\n", strings.Join(owned, " ")), 0o755)
			write("stub/rpm", fmt.Sprintf("#!/bin/sh\n[ \"$1\" = -qf ] || exit 1\n"+
				"for p in %s; do [ \"$p\" = \"$2\" ] && { echo kubectl-1.34.5-150500.1.1.x86_64; exit 0; }; done\nexit 1\n",
				strings.Join(rpmOwned, " ")), 0o755)
			write("stub/dpkg-query", fmt.Sprintf(`#!/bin/sh
if [ $# -ge 3 ]; then
  for e in %[1]s; do
    [ "${e%%%%=*}" = "$3" ] || continue
    case "$2" in
      *Version*) echo "install ok installed ${e#*=}" ;;
      *) echo "install ok installed" ;;
    esac
    exit 0
  done
  exit 1
fi
for e in %[1]s; do echo "install ok installed|"; done
`, c.installed), 0o755)
			gpgv := "#!/bin/sh\ncp \"$5\" \"$4\"\n"
			if c.gpgvFails {
				gpgv = "#!/bin/sh\necho \"gpgv: BAD signature from the archive\" >&2\nexit 1\n"
			}
			write("stub/gpgv", gpgv, 0o755)
			keyring := write("keyring.gpg", "key", 0o644)
			osRelease := write("os-release", "ID=ubuntu\nVERSION_CODENAME=noble\n", 0o644)
			readOnly := map[string]bool{"kubelet": c.kubeletDirRO, "kubeadm": c.kubeadmDirRO, "kubectl": c.kubectlDirRO}
			for sub, ro := range readOnly {
				if ro {
					if err := os.Chmod(filepath.Join(dir, sub), 0o555); err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = os.Chmod(filepath.Join(dir, sub), 0o755) })
				}
			}
			kubeadmSHA := strings.Repeat("ef", 32)
			if c.kubeadmCurrent {
				out, err := exec.CommandContext(t.Context(), "sha256sum", kubeadm).Output()
				if err != nil {
					t.Skipf("sha256sum not available: %v", err)
				}
				kubeadmSHA = strings.Fields(string(out))[0]
			}

			section := strings.ReplaceAll(script[start:end], "/etc/os-release", osRelease)
			body := strings.ReplaceAll(functions, "/etc/os-release", osRelease)
			cmd := exec.CommandContext(t.Context(), "sh", "-c", "set -eu\n"+body+section)
			cmd.Env = append(os.Environ(),
				"PATH="+strings.Join([]string{filepath.Join(dir, "stub"), filepath.Join(dir, "kubeadm"),
					filepath.Join(dir, "kubectl"), "/usr/bin", "/bin", filepath.Dir(mustLookPath(t, "sha256sum"))}, ":"),
				"ARCH=amd64", "TARGET_VERSION="+target, "WORKDIR="+dir,
				"BASE_URL="+srv.URL+"/release", "KUBE_DEB_REPO_BASE_URL="+srv.URL+"/deb/{minor}",
				"OS_PACKAGE_ARCHIVE_BASE_URL="+srv.URL+"/archive", "OS_PACKAGE_ARCHIVE_KEYRING="+keyring,
				"KUBELET_BIN="+kubelet, "KUBEADM_SHA256="+kubeadmSHA, "KUBELET_DEB_SHA256="+c.pinnedDeb,
				"KUBEADM_DEB_SHA256="+c.pinnedKubeadm, "KUBECTL_DEB_SHA256=",
			)
			out, err := cmd.CombinedOutput()
			if c.wantFail == "" && err != nil {
				t.Fatalf("refused (%v), want it to pass; output:\n%s", err, out)
			}
			if c.wantFail != "" && (err == nil || !strings.Contains(string(out), c.wantFail)) {
				t.Fatalf("err=%v, want a refusal saying %q; output:\n%s", err, c.wantFail, out)
			}
			mu.Lock()
			defer mu.Unlock()
			for _, p := range c.wantFetched {
				if !slices.Contains(fetched, p) {
					t.Errorf("%s was not fetched; fetched %v", p, fetched)
				}
			}
			for _, p := range c.wantNotFetched {
				if slices.Contains(fetched, p) {
					t.Errorf("%s was fetched, want it left alone; fetched %v", p, fetched)
				}
			}
		})
	}
}

// resolvedTempDir returns a temporary directory by its path with links
// resolved, as readlink -f prints it.
func resolvedTempDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

// mustLookPath returns the path of the command name, or skips the test.
func mustLookPath(t *testing.T, name string) string {
	t.Helper()
	p, err := exec.LookPath(name)
	if err != nil {
		t.Skipf("%s not available", name)
	}
	return p
}

// TestExecutorDpkgInstall_WaitsForTheLock runs dpkg_install as upgrade.sh
// defines it, with its waits shortened, against a stand-in dpkg. Ubuntu's
// unattended-upgrades holds the dpkg lock for minutes, daily and after a
// boot, and dpkg fails at once when it finds the lock held, so an upgrade
// that meets it waits; any other dpkg failure fails the step at once.
// Every dpkg run that takes the lock goes through dpkg_run, which waits.
func TestExecutorDpkgInstall_WaitsForTheLock(t *testing.T) {
	script := executorScripts(t)["upgrade.sh"]
	run := regexp.MustCompile(`(?ms)^dpkg_run\(\) \{\n.*?^\}\n`).FindString(script)
	install := regexp.MustCompile(`(?ms)^dpkg_install\(\) \{\n.*?^\}\n`).FindString(script)
	if run == "" || install == "" {
		t.Fatal("upgrade.sh defines no dpkg_run() or dpkg_install()")
	}
	for _, want := range []string{`"locked by another process"`, "-ge 600", "sleep 10"} {
		if !strings.Contains(run, want) {
			t.Fatalf("dpkg_run() lacks %s:\n%s", want, run)
		}
	}
	def := install + run
	locking := regexp.MustCompile(`(^|[^_a-z-])dpkg (-i|--install|--set-selections|--force|--configure|--purge|-r)`)
	for line := range strings.Lines(script) {
		code, _, _ := strings.Cut(line, "#")
		if locking.MatchString(code) {
			t.Errorf("upgrade.sh runs dpkg directly, not through dpkg_run(): %s", strings.TrimSpace(line))
		}
	}

	cases := []struct {
		name      string
		failures  int    // how many runs fail before one succeeds
		message   string // what each failing run prints
		wantOK    bool
		wantCalls int
	}{
		{"lock held twice, then free", 2,
			"dpkg: error: dpkg frontend lock was locked by another process with pid 10577", true, 3},
		{"lock held throughout", 99, "dpkg: error: dpkg status database is locked by another process", false, 3},
		{"another failure", 99, "dpkg: dependency problems prevent configuration of kubelet", false, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			calls := filepath.Join(dir, "calls")
			fake := fmt.Sprintf("#!/bin/sh\necho x >> %q\n[ \"$(wc -l < %q)\" -gt %d ] && exit 0\necho %q >&2\nexit 2\n",
				calls, calls, tc.failures, tc.message)
			if err := os.WriteFile(filepath.Join(dir, "dpkg"), []byte(fake), 0o755); err != nil {
				t.Fatal(err)
			}
			quick := strings.NewReplacer("-ge 600", "-ge 2", "sleep 10", "sleep 0", "waited + 10", "waited + 1").Replace(def)
			cmd := exec.CommandContext(t.Context(), "sh", "-c", "set -eu\n"+quick+"\ndpkg_install kubelet.deb")
			cmd.Env = append(os.Environ(), "PATH="+dir+":"+os.Getenv("PATH"), "WORKDIR="+dir)
			out, err := cmd.CombinedOutput()
			if (err == nil) != tc.wantOK {
				t.Errorf("succeeded=%v, want %v; output:\n%s", err == nil, tc.wantOK, out)
			}
			got, _ := os.ReadFile(calls)
			if n := strings.Count(string(got), "x"); n != tc.wantCalls {
				t.Errorf("dpkg ran %d times, want %d; output:\n%s", n, tc.wantCalls, out)
			}
			if !tc.wantOK && !strings.Contains(string(out), tc.message) {
				t.Errorf("the failure does not carry the message from dpkg; output:\n%s", out)
			}
		})
	}
}

// TestExecutorRunKubeadm runs run_kubeadm as upgrade.sh defines it, against
// a stand-in kubeadm and crictl. A kubeadm run that failed after replacing a
// static Pod manifest has rolled back, and must end with the exit code the
// upgrade Job fails at once on, and with a last line naming why the new
// component did not start. Any other result is kubeadm's own.
func TestExecutorRunKubeadm(t *testing.T) {
	script := executorScripts(t)["upgrade.sh"]
	start := strings.Index(script, "\nrun_kubeadm() {\n")
	end := strings.Index(script[max(start, 0):], "\n}\n")
	if start < 0 || end < 0 {
		t.Fatal("upgrade.sh defines no run_kubeadm()")
	}
	def := script[start : start+end+3]
	for _, call := range []string{
		`run_kubeadm "${KUBEADM_BIN}" upgrade apply`, `run_kubeadm "${KUBEADM_BIN}" upgrade node`,
	} {
		if !strings.Contains(script, call) {
			t.Errorf("upgrade.sh does not run kubeadm through run_kubeadm(): no %s", call)
		}
	}

	const rolledBackError = "error: error execution phase control-plane: couldn't complete the static pod upgrade: " +
		"couldn't upgrade control plane. kubeadm has tried to recover everything into the earlier state. " +
		"Errors faced: static Pod hash for component kube-apiserver on Node cp1 did not change after 5m0s: " +
		"context deadline exceeded"
	rolledBack := strings.Join([]string{
		`[upgrade/staticpods] Preparing for "etcd" upgrade`,
		`[upgrade/staticpods] Moving new manifest to "/etc/kubernetes/manifests/etcd.yaml" and backing up old ` +
			`manifest to "/etc/kubernetes/tmp/kubeadm-backup-manifests-2026-12-11-05-42-51/etcd.yaml"`,
		`[upgrade/staticpods] Component "etcd" upgraded successfully!`,
		`[upgrade/staticpods] Preparing for "kube-apiserver" upgrade`,
		`[upgrade/staticpods] Moving new manifest to "/etc/kubernetes/manifests/kube-apiserver.yaml" and backing ` +
			`up old manifest to "/etc/kubernetes/tmp/kubeadm-backup-manifests-2026-12-11-05-42-51/kube-apiserver.yaml"`,
		`[upgrade/staticpods] This can take up to 5m0s`,
		rolledBackError,
		`To see the stack trace of this error execute with --v=5 or higher`,
	}, "\n")
	const apiserverLog = "Error: unknown flag: --kuo-unknown-flag\nUsage:\n  kube-apiserver [flags]\n"

	cases := []struct {
		name       string
		output     string
		code       int
		crictlLogs string // empty: crictl finds no exited container
		wantCode   int
		wantLine   string // what explainingLine picks from the whole output
	}{
		{"succeeds", "[upgrade] SUCCESS! A control plane node of your cluster was upgraded", 0, "", 0, ""},
		{"fails before replacing anything",
			"[preflight] Running pre-flight checks.\nerror: error execution phase preflight: preflight checks failed",
			1, "", 1, "error: error execution phase preflight: preflight checks failed"},
		{"rolled back, the component's error found", rolledBack, 1, apiserverLog,
			int(kubeadmRolledBackExit), "kube-apiserver did not start: Error: unknown flag: --kuo-unknown-flag"},
		{"rolled back, no component error found", rolledBack, 1, "",
			int(kubeadmRolledBackExit), rolledBackError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			write := func(name, content string) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			write("kubeadm.out", tc.output+"\n")
			write("kubeadm", fmt.Sprintf("#!/bin/sh\ncat %q\nexit %d\n", filepath.Join(dir, "kubeadm.out"), tc.code))
			crictl := "#!/bin/sh\nexit 1\n"
			if tc.crictlLogs != "" {
				write("container.log", tc.crictlLogs)
				crictl = fmt.Sprintf("#!/bin/sh\ncase \"$1\" in\n  ps) echo 0123abcd ;;\n  logs) cat %q ;;\nesac\n",
					filepath.Join(dir, "container.log"))
			}
			write("crictl", crictl)

			cmd := exec.CommandContext(t.Context(), "sh", "-c",
				"set -eu\n"+def+"\nrun_kubeadm kubeadm upgrade apply v1.35.0 -y\necho run_kubeadm returned")
			cmd.Env = append(os.Environ(), "PATH="+dir+":/usr/bin:/bin", kubeadmRolledBackExitEnv+"=112", "WORKDIR="+dir)
			out, err := cmd.CombinedOutput()
			code := 0
			if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
				code = exitErr.ExitCode()
			} else if err != nil {
				t.Fatal(err)
			}
			if code != tc.wantCode {
				t.Errorf("exit code %d, want %d; output:\n%s", code, tc.wantCode, out)
			}
			if !strings.Contains(string(out), tc.output) {
				t.Errorf("the output does not show kubeadm's own; output:\n%s", out)
			}
			if returned := strings.Contains(string(out), "run_kubeadm returned"); returned != (tc.wantCode == 0) {
				t.Errorf("the script went on after run_kubeadm: %v, want %v", returned, tc.wantCode == 0)
			}
			// explainingLine cuts a long line short.
			if got := explainingLine(string(out)); tc.wantLine != "" &&
				(got == "" || !strings.HasPrefix(tc.wantLine, strings.TrimSuffix(got, "..."))) {
				t.Errorf("explaining line is\n%s\nwant\n%s", got, tc.wantLine)
			}
		})
	}
}

// TestExecutorPreflight_PullsControlPlaneImages runs the image pull at the
// end of preflight.sh, its waits shortened, against a stand-in kubeadm and
// crictl. A control-plane node pulls the images the target kubeadm lists
// from the cluster's ClusterConfiguration at the target version, through
// the kubelet's container runtime, and skips the ones it already has. One
// it cannot pull fails the check as kubeadm's own ImagePull check would,
// unless that check is ignored.
func TestExecutorPreflight_PullsControlPlaneImages(t *testing.T) {
	script := executorScripts(t)["preflight.sh"]
	start := strings.Index(script, "\n[ -n \"${CLUSTER_CONFIGURATION}\" ] || exit 0\n")
	end := strings.LastIndex(script, "\n'")
	if start < 0 || end < start {
		t.Fatal("preflight.sh has no image pull section")
	}
	section := script[start:end]

	const target = "v1.31.14"
	images := []string{
		"mirror.example.com/k8s/kube-apiserver:" + target, "mirror.example.com/k8s/kube-controller-manager:" + target,
		"mirror.example.com/k8s/kube-scheduler:" + target, "mirror.example.com/k8s/etcd:3.5.24-0",
	}
	etcd := images[3]
	cases := []struct {
		name        string
		config      string // CLUSTER_CONFIGURATION
		ignore      string // KUBEADM_IGNORE_PREFLIGHT_ERRORS
		budget      string // IMAGE_PULL_BUDGET_SECONDS
		present     []string
		unreachable []string
		wantOK      bool
		wantPulls   map[string]int
		wantLine    string // what explainingLine picks from a failure
	}{
		{name: "a worker pulls nothing", wantOK: true},
		{name: "every image pulled", config: testClusterConfiguration, budget: "60", wantOK: true,
			wantPulls: map[string]int{images[0]: 1, images[1]: 1, images[2]: 1, etcd: 1}},
		{name: "images already present are not pulled", config: testClusterConfiguration, budget: "60",
			present: images[:3], wantOK: true, wantPulls: map[string]int{etcd: 1}},
		{name: "an image that cannot be pulled fails the check", config: testClusterConfiguration, budget: "60",
			unreachable: []string{etcd}, wantPulls: map[string]int{images[0]: 1, images[1]: 1, images[2]: 1, etcd: 3},
			wantLine: "[ERROR ImagePull]: 1 of 4 control-plane images of " + target + " could not be pulled; " + etcd +
				`: failed to resolve image: failed to do request: Head "https://mirror.example.com/v2/": ` +
				"dial tcp 127.0.0.1:443: connect: connection refused"},
		{name: "unless ImagePull is ignored", config: testClusterConfiguration, budget: "60",
			ignore: "SystemVerification,imagepull", unreachable: []string{etcd}, wantOK: true,
			wantPulls: map[string]int{images[0]: 1, images[1]: 1, images[2]: 1, etcd: 3}},
		{name: "no time left to pull", config: testClusterConfiguration, budget: "0",
			wantLine: "[ERROR ImagePull]: 4 of 4 control-plane images of " + target + " could not be pulled; " +
				images[0] + ": no time left of the 0s for pulling images"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			write := func(name, content string) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			calls := filepath.Join(dir, "calls")
			// Lists the images of whatever version the config it is given has.
			write("kubeadm", fmt.Sprintf(`#!/bin/sh
echo "kubeadm $*" >> %[1]q
[ "$1 $2" != "certs check-expiration" ] || exit 0
[ "$1 $2 $3 $4" = "config images list --config" ] || exit 2
v="$(sed -n "s/^kubernetesVersion: //p" "$5")"
for c in kube-apiserver kube-controller-manager kube-scheduler; do echo "mirror.example.com/k8s/$c:$v"; done
echo %[2]q
`, calls, etcd))
			write("present", strings.Join(tc.present, "\n")+"\n")
			write("unreachable", strings.Join(tc.unreachable, "\n")+"\n")
			write("crictl", fmt.Sprintf(`#!/bin/sh
echo "crictl $*" >> %[1]q
case "$2" in
  inspecti) grep -qxF "$3" %[2]q ;;
  pull) if grep -qxF "$3" %[3]q; then
          printf "%%s\n" "time=\"2026-12-11T06:56:43-05:00\" level=fatal msg=\"pulling image: failed to pull and \
unpack image \\\"$3\\\": failed to resolve image: failed to do request: Head \\\"https://mirror.example.com/v2/\\\": \
dial tcp 127.0.0.1:443: connect: connection refused\"" >&2
          exit 1
        fi ;;
  *) exit 2 ;;
esac
`, calls, filepath.Join(dir, "present"), filepath.Join(dir, "unreachable")))
			// The host's timeout(1), minus the limit, which the budget
			// cases test through the script's own arithmetic.
			write("timeout", "#!/bin/sh\nshift\nexec \"$@\"\n")
			write("config.yaml",
				"kind: KubeletConfiguration\ncontainerRuntimeEndpoint: unix:///run/containerd/containerd.sock\n")

			body := strings.NewReplacer("sleep 5", "sleep 0",
				"/var/lib/kubelet/config.yaml", filepath.Join(dir, "config.yaml"),
				"/var/lib/kubelet/kubeadm-flags.env", filepath.Join(dir, "kubeadm-flags.env")).Replace(section)
			cmd := exec.CommandContext(t.Context(), "sh", "-c",
				"set -eu\nWORKDIR=\"$1\"\nKUBEADM=\"$1/kubeadm\"\n"+body, "sh", dir)
			cmd.Env = append(os.Environ(), "PATH="+dir+":/usr/bin:/bin", "TARGET_VERSION="+target,
				clusterConfigurationEnv+"="+tc.config, imagePullBudgetEnv+"="+tc.budget,
				"KUBEADM_IGNORE_PREFLIGHT_ERRORS="+tc.ignore)
			out, err := cmd.CombinedOutput()
			if (err == nil) != tc.wantOK {
				t.Fatalf("succeeded=%v, want %v; output:\n%s", err == nil, tc.wantOK, out)
			}

			got, _ := os.ReadFile(calls)
			pulls := map[string]int{}
			for line := range strings.Lines(string(got)) {
				fields := strings.Fields(line)
				if len(fields) == 4 && fields[0] == "crictl" && fields[2] == "pull" {
					pulls[fields[3]]++
				}
				if fields[0] == "crictl" && fields[1] != "--runtime-endpoint=unix:///run/containerd/containerd.sock" {
					t.Errorf("crictl not pointed at the kubelet's runtime: %s", strings.TrimSpace(line))
				}
			}
			if len(pulls) != len(tc.wantPulls) {
				t.Errorf("pulled %v, want %v", pulls, tc.wantPulls)
			}
			for image, n := range tc.wantPulls {
				if pulls[image] != n {
					t.Errorf("pulled %s %d times, want %d; all pulls %v", image, pulls[image], n, pulls)
				}
			}
			if tc.config == "" && len(got) > 0 {
				t.Errorf("a node without a ClusterConfiguration ran:\n%s", got)
			}
			// explainingLine cuts a long line short.
			if line := explainingLine(string(out)); tc.wantLine != "" &&
				(line == "" || !strings.HasPrefix(tc.wantLine, strings.TrimSuffix(line, "..."))) {
				t.Errorf("explaining line is\n%s\nwant\n%s", line, tc.wantLine)
			}
			if tc.ignore != "" && !strings.Contains(string(out), "[WARNING ImagePull]: failed to pull image "+etcd) {
				t.Errorf("an ignored pull failure is not reported as a warning; output:\n%s", out)
			}
		})
	}
}

// TestExecutorPreflight_ChecksCertificateExpiry runs the certificate check
// of preflight.sh against a stand-in kubeadm that lists what the test
// gives it, in the form the check asks for. A certificate that has expired
// fails, as does one the upgrade renews that would run out within a day,
// or a CA or an externally issued certificate within 30 days, since the
// upgrade does not renew those. Each failure says how to fix it.
func TestExecutorPreflight_ChecksCertificateExpiry(t *testing.T) {
	script := executorScripts(t)["preflight.sh"]
	start := strings.Index(script, "\n# Certificates. kubeadm renews")
	end := strings.Index(script, "\n# The upgrade pulls the target control-plane images")
	if start < 0 || end < start {
		t.Fatal("preflight.sh has no certificate section")
	}
	section := script[start:end]

	const (
		day      = 86400
		fine     = "admin.conf false false 31535998 2027-12-11T22:54:04Z renewed\n"
		fineCAs  = "ca false false 315359998 2036-12-08T22:54:04Z ca\netcd-ca false false 315359998 2036-12-08T22:54:04Z ca\n"
		external = "etcd-peer true false 0 0001-01-01T00:00:00Z renewed\netcd-ca true false 0 0001-01-01T00:00:00Z ca\n"
	)
	cases := []struct {
		name, listed, stderr, ignore string
		wantOK                       bool
		wantLine                     string // the [ERROR] line, or a line the output must have
	}{
		{name: "every certificate lasts", listed: fine + fineCAs, wantOK: true,
			wantLine: "certificates on test-node last long enough for the upgrade"},
		{name: "an external etcd has none of its own", listed: fine + external, wantOK: true},
		{name: "an expired certificate fails",
			listed: "apiserver false false -219192893 2020-01-01T00:00:00Z renewed\n" + fineCAs,
			wantLine: "[ERROR CertificateExpiration]: Before upgrading, renew certificates with kubeadm certs renew all " +
				"and restart the control-plane static pods: apiserver expired 2020-01-01T00:00:00Z"},
		{name: "one the upgrade renews may run out after a day",
			listed: fmt.Sprintf("apiserver false false %d 2026-12-21T00:00:00Z renewed\n", 10*day) + fineCAs, wantOK: true},
		{name: "but not within a day",
			listed: "super-admin.conf false false 3600 2026-12-12T01:00:00Z renewed\n" + fineCAs,
			wantLine: "[ERROR CertificateExpiration]: Before upgrading, renew certificates with kubeadm certs renew all " +
				"and restart the control-plane static pods: super-admin.conf expires 2026-12-12T01:00:00Z"},
		{name: "a CA or an externally issued certificate within 30 days fails",
			listed: fine + fmt.Sprintf("front-proxy-client false true %d 2026-12-31T00:00:00Z renewed\n", 20*day) +
				fmt.Sprintf("ca false false %d 2026-12-31T22:55:25Z ca\n", 20*day) +
				fmt.Sprintf("etcd-ca false false %d 2026-12-31T22:55:25Z ca\n", 20*day),
			wantLine: "[ERROR CertificateExpiration]: Before upgrading, have the external CA issue new certificates; " +
				"rotate the CA by hand (see Manual Rotation of CA Certificates): front-proxy-client expires " +
				"2026-12-31T00:00:00Z, ca expires 2026-12-31T22:55:25Z, etcd-ca expires 2026-12-31T22:55:25Z"},
		{name: "ignored, it is a warning", ignore: "ImagePull,CertificateExpiration", wantOK: true,
			listed: "apiserver false false -5 2026-12-11T00:00:00Z renewed\n",
			wantLine: "[WARNING CertificateExpiration]: Before upgrading, renew certificates with kubeadm certs " +
				"renew all and restart the control-plane static pods: apiserver expired 2026-12-11T00:00:00Z"},
		{name: "a kubeadm that fails to list them fails", stderr: "error: failure loading certificate for CA: " +
			"couldn't load the certificate file /etc/kubernetes/pki/ca.crt\n" +
			"To see the stack trace of this error execute with --v=5 or higher",
			wantLine: "[ERROR CertificateExpiration]: could not list the certificates and when they expire: " +
				"failure loading certificate for CA: couldn't load the certificate file /etc/kubernetes/pki/ca.crt"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			write := func(name, content string) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			write("listed", tc.listed)
			write("stderr", tc.stderr)
			write("kubeadm", fmt.Sprintf(`#!/bin/sh
echo "$*" > %[1]q
[ "$1 $2 $3 $4" = "certs check-expiration --config %[2]s/cluster.yaml" ] || exit 2
[ "$5" = "-o" ] || exit 2
case "$6" in go-template=*) ;; *) exit 2 ;; esac
if [ -s %[3]q ]; then cat %[3]q >&2; exit 1; fi
cat %[4]q
`, filepath.Join(dir, "args"), dir, filepath.Join(dir, "stderr"), filepath.Join(dir, "listed")))
			write("hostname", "#!/bin/sh\necho test-node\n")
			cmd := exec.CommandContext(t.Context(), "sh", "-c",
				"set -eu\nWORKDIR=\"$1\"\nKUBEADM=\"$1/kubeadm\"\n"+section, "sh", dir)
			cmd.Env = append(os.Environ(), "PATH="+dir+":/usr/bin:/bin", "TARGET_VERSION=v1.31.14",
				"KUBEADM_IGNORE_PREFLIGHT_ERRORS="+tc.ignore,
				"CERT_RENEWED_MARGIN_SECONDS=86400", "CERT_KEPT_MARGIN_SECONDS=2592000")
			out, err := cmd.CombinedOutput()
			if (err == nil) != tc.wantOK {
				t.Fatalf("succeeded=%v, want %v; output:\n%s", err == nil, tc.wantOK, out)
			}
			if args, _ := os.ReadFile(filepath.Join(dir, "args")); !strings.Contains(string(args), "{{.residualTime}}") {
				t.Errorf("kubeadm was not asked for each certificate's time left: %s", args)
			}
			if tc.wantLine == "" {
				return
			}
			if !tc.wantOK {
				if line := explainingLine(string(out)); line != tc.wantLine {
					t.Errorf("explaining line is\n%s\nwant\n%s", line, tc.wantLine)
				}
				return
			}
			if !strings.Contains(string(out), tc.wantLine) {
				t.Errorf("output does not say %q:\n%s", tc.wantLine, out)
			}
		})
	}
}

// writeStandIns writes executable stand-ins for host commands into dir.
func writeStandIns(t *testing.T, dir string, scripts map[string]string) {
	t.Helper()
	for name, body := range scripts {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
}

// kubeletUnitStandIns returns the kubelet_unit_binary() a script defines,
// and a stand-in systemctl whose kubelet unit runs the kubelet in bin.
func kubeletUnitStandIns(t *testing.T, script, bin string) (def, systemctl string) {
	t.Helper()
	def = regexp.MustCompile(`(?ms)^kubelet_unit_binary\(\) \{\n.*?^\}\n`).FindString(script)
	if def == "" {
		t.Fatal("the script defines no kubelet_unit_binary()")
	}
	kubelet := filepath.Join(bin, "kubelet")
	return def, fmt.Sprintf("echo %q\n", "{ path="+kubelet+" ; argv[]="+kubelet+" ; ignore_errors=no ; pid=230 }")
}

// TestExecutorPreflight_NodeChecks runs the node checks at the start of
// preflight.sh. A node whose kubelet an rpm owns is refused whatever is
// ignored, since the upgrade cannot replace that kubelet. A node with
// kubeadm patches in /etc/kubernetes/patches is refused while no patches
// directory is set, since kubeadm upgrade would drop them, unless the
// KubeadmPatches check is ignored. Files kubeadm would not apply do not
// count.
func TestExecutorPreflight_NodeChecks(t *testing.T) {
	script := executorScripts(t)["preflight.sh"]
	start := strings.Index(script, "\n# The node checks below need no kubeadm")
	end := strings.Index(script, "\n# The target kubeadm goes in a private")
	if start < 0 || end < start {
		t.Fatal("preflight.sh has no node checks before fetching kubeadm")
	}
	section := script[start:end]

	const rpmPkg = "kubelet-1.35.2-150500.1.1.x86_64"
	cases := []struct {
		name     string
		owner    string // deb, rpm or none
		patches  []string
		dir      string // KUBEADM_PATCHES_DIR
		ignore   string
		wantOK   bool
		wantLine string
	}{
		{name: "deb kubelet", owner: "deb", wantOK: true},
		{name: "kubelet of no package", owner: "none", wantOK: true},
		{name: "rpm kubelet", owner: "rpm",
			wantLine: "the kubelet on test-node is installed from the rpm package " + rpmPkg},
		{name: "rpm kubelet whatever is ignored", owner: "rpm", ignore: "KubeletPackage,KubeadmPatches,all",
			wantLine: "the kubelet on test-node is installed from the rpm package " + rpmPkg},
		{name: "patches with no directory set", owner: "deb",
			patches: []string{"kube-apiserver+json.json", "etcd0.yaml", "README.md"},
			wantLine: "[ERROR KubeadmPatches]: set KUBEADM_PATCHES_DIR=/etc/kubernetes/patches on the manager, " +
				"or kubeadm upgrade drops the kubeadm patches on test-node: etcd0.yaml kube-apiserver+json.json"},
		{name: "patches ignored", owner: "deb", patches: []string{"kubeletconfiguration.yaml"},
			ignore: "SystemVerification,kubeadmpatches", wantOK: true},
		{name: "patches with a directory set", owner: "deb", patches: []string{"kubeletconfiguration.yaml"},
			dir: "/etc/kubernetes/patches", wantOK: true},
		{name: "files kubeadm would not apply", owner: "deb",
			patches: []string{"README.md", "notes.txt", "sub/etcd.yaml", "etcd.yml"}, wantOK: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			bin := filepath.Join(dir, "bin")
			patchesDir := filepath.Join(dir, "patches")
			for _, d := range []string{bin, patchesDir} {
				if err := os.MkdirAll(d, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			for _, f := range tc.patches {
				p := filepath.Join(patchesDir, f)
				if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte("{}"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			dpkg, rpm := "exit 1\n", "exit 1\n"
			switch tc.owner {
			case "deb":
				dpkg = "echo \"kubelet: $2\"\n"
			case "rpm":
				rpm = "echo " + rpmPkg + "\n"
			}
			unitBinary, systemctl := kubeletUnitStandIns(t, script, bin)
			writeStandIns(t, bin, map[string]string{
				"kubelet": "echo Kubernetes v1.35.2\n", "systemctl": systemctl, "dpkg": dpkg, "rpm": rpm,
				"hostname": "echo test-node\n",
			})

			body := strings.ReplaceAll(section, "/etc/kubernetes/patches -mindepth", patchesDir+" -mindepth")
			cmd := exec.CommandContext(t.Context(), "sh", "-c", "set -eu\n"+unitBinary+body+"\necho checks-passed\n")
			cmd.Env = append(os.Environ(), "PATH="+bin+":/usr/bin:/bin",
				"KUBEADM_IGNORE_PREFLIGHT_ERRORS="+tc.ignore, "KUBEADM_PATCHES_DIR="+tc.dir)
			out, err := cmd.CombinedOutput()
			passed := err == nil && strings.Contains(string(out), "checks-passed")
			if passed != tc.wantOK {
				t.Fatalf("passed=%v, want %v; output:\n%s", passed, tc.wantOK, out)
			}
			if line := explainingLine(string(out)); tc.wantLine != "" && !strings.HasPrefix(line, tc.wantLine) {
				t.Errorf("explaining line is\n%s\nwant it to start\n%s", line, tc.wantLine)
			}
			if tc.ignore != "" && tc.owner == "deb" && !strings.Contains(string(out), "[WARNING KubeadmPatches]:") {
				t.Errorf("ignored patches are not reported as a warning; output:\n%s", out)
			}
		})
	}
}

// TestExecutorUpgrade_RefusesAnRpmKubeletBeforeKubeadm: upgrade.sh
// decides how to replace the kubelet before kubeadm runs, so a node whose
// kubelet an rpm owns, which preflight would refuse, is left unchanged
// rather than given a new control plane it cannot match. One already at
// the target needs nothing from rpm and goes on.
func TestExecutorUpgrade_RefusesAnRpmKubeletBeforeKubeadm(t *testing.T) {
	script := executorScripts(t)["upgrade.sh"]
	start := strings.Index(script, "\nKUBELET_BIN=")
	end := strings.Index(script, "\nif [ \"${UPGRADE_MODE}\" != \"none\" ]; then\n")
	if start < 0 || end < start {
		t.Fatal("upgrade.sh does not look at the kubelet before its kubeadm step")
	}
	section := script[start:end]
	for _, tc := range []struct {
		name, owner, version string
		wantOK               bool
	}{
		{"deb kubelet", "deb", "v1.35.2", true},
		{"rpm kubelet", "rpm", "v1.35.2", false},
		{"rpm kubelet already at the target", "rpm", "v1.36.1", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bin := t.TempDir()
			dpkg, rpm := "exit 1\n", "exit 1\n"
			if tc.owner == "deb" {
				dpkg = "exit 0\n"
			} else {
				rpm = "echo kubelet-1.35.2-150500.1.1.x86_64\n"
			}
			_, systemctl := kubeletUnitStandIns(t, script, bin)
			writeStandIns(t, bin, map[string]string{
				"kubelet": "echo \"Kubernetes " + tc.version + "\"\n", "systemctl": systemctl, "dpkg": dpkg, "rpm": rpm,
				"hostname": "echo test-node\n",
			})
			cmd := exec.CommandContext(t.Context(), "sh", "-c",
				"set -eu\nKUBE_VERSION=1.36.1\n"+scriptFunctions(script)+section+"\necho kubeadm-would-run\n")
			cmd.Env = append(os.Environ(), "PATH="+bin+":/usr/bin:/bin")
			out, err := cmd.CombinedOutput()
			ran := err == nil && strings.Contains(string(out), "kubeadm-would-run")
			if ran != tc.wantOK {
				t.Fatalf("went on to kubeadm=%v, want %v; output:\n%s", ran, tc.wantOK, out)
			}
			if !tc.wantOK && !strings.Contains(string(out), "cannot upgrade yet; nothing on the node was changed") {
				t.Errorf("the refusal does not say why; output:\n%s", out)
			}
		})
	}
}

// scriptFunctions returns every function a script defines, with fetch().
func scriptFunctions(script string) string {
	var b strings.Builder
	for line := range strings.Lines(script) {
		if strings.HasPrefix(line, "fetch() ") {
			b.WriteString(line)
		}
	}
	for _, def := range regexp.MustCompile(`(?ms)^[a-z_]+\(\) \{\n.*?^\}\n`).FindAllString(script, -1) {
		b.WriteString(def)
	}
	return b.String()
}

// toolsDir returns a directory holding links to the named commands only,
// so a script run with it on PATH finds no other tool of the machine the
// test runs on, such as a kubectl or dpkg of its own.
func toolsDir(t *testing.T, names ...string) string {
	t.Helper()
	dir := t.TempDir()
	for _, name := range names {
		if err := os.Symlink(mustLookPath(t, name), filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// TestExecutorUpgrade_ReplacesEachToolTheWayItWasInstalled runs
// upgrade_kubeadm and upgrade_kubectl as upgrade.sh defines them, with the
// installs they choose recorded instead of done. A tool dpkg owns is
// replaced through its package, so the package database says what the
// node runs, even when the binary is already the target; one no package
// owns is replaced in place; one at the target is left alone. A node
// without a kubectl, with something else named kubectl, or with one an
// rpm owns keeps what it has.
func TestExecutorUpgrade_ReplacesEachToolTheWayItWasInstalled(t *testing.T) {
	script := executorScripts(t)["upgrade.sh"]
	record := "install_kube_deb() { echo \"package $1 $2\"; }\n" +
		"install_release_binary() { echo \"binary $1 $2 $3\"; }\n"
	type tc struct {
		name     string
		step     string // the function run
		tool     string // what the stand-in says, run with version: kubeadm or kubectl output
		owner    string // "deb", "rpm" or ""
		pkg      string // the version dpkg-query gives the tool's package
		linked   bool   // the tool on PATH is a link to it
		absent   bool   // no tool of that name on PATH
		matchPin bool   // the kubeadm binary has the pinned checksum
		want     string // the install recorded, or "" for none
		wantLine string
	}
	cases := []tc{
		{name: "kubeadm a package owns, below the target", step: "upgrade_kubeadm", owner: "deb", pkg: "1.35.4-1.1",
			want: "package kubeadm kad"},
		{name: "kubeadm a package owns, whose binary is the target but package is not", step: "upgrade_kubeadm",
			owner: "deb", pkg: "1.35.4-1.1", matchPin: true, want: "package kubeadm kad"},
		{name: "kubeadm whose package is the target", step: "upgrade_kubeadm", owner: "deb", pkg: "1.36.1-1.1",
			wantLine: "kubeadm 1.36.1 package already installed"},
		{name: "kubeadm no package owns, with the pinned checksum", step: "upgrade_kubeadm", matchPin: true,
			wantLine: "already installed (matches pinned checksum)"},
		{name: "kubeadm no package owns, below the target", step: "upgrade_kubeadm",
			want: "binary kubeadm {bin}/kubeadm {pin}"},
		{name: "kubectl a package owns, below the target", step: "upgrade_kubectl", tool: "v1.35.4", owner: "deb",
			pkg: "1.35.4-1.1", want: "package kubectl kcd"},
		{name: "kubectl whose package is the target", step: "upgrade_kubectl", tool: "v1.36.1", owner: "deb",
			pkg: "1.36.1-1.1", wantLine: "kubectl 1.36.1 package already installed"},
		{name: "kubectl no package owns, below the target", step: "upgrade_kubectl", tool: "v1.35.4",
			want: "binary kubectl {bin}/kubectl kc"},
		{name: "kubectl reached through a link", step: "upgrade_kubectl", tool: "v1.35.4", linked: true,
			want: "binary kubectl {real}/kubectl kc"},
		{name: "kubectl no package owns, at the target", step: "upgrade_kubectl", tool: "v1.36.1",
			wantLine: "kubectl v1.36.1 already installed"},
		{name: "kubectl an rpm owns", step: "upgrade_kubectl", tool: "v1.35.4", owner: "rpm",
			wantLine: "comes from an rpm, which this operator cannot upgrade yet; left as it is"},
		{name: "no kubectl", step: "upgrade_kubectl", absent: true, wantLine: "no kubectl on test-node to upgrade"},
		{name: "something else named kubectl", step: "upgrade_kubectl", tool: "snap",
			wantLine: "no kubectl on test-node to upgrade"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			bin, real := resolvedTempDir(t), resolvedTempDir(t)
			name := strings.TrimPrefix(c.step, "upgrade_")
			says := "echo v1.35.4\n"
			if name == "kubectl" {
				says = "echo \"Client Version: " + c.tool + "\"\n"
				if c.tool == "snap" {
					says = "echo \"snap 2.67\"\n"
				}
			}
			toolDir := bin
			if c.linked {
				toolDir = real
			}
			path := filepath.Join(toolDir, name)
			if !c.absent {
				writeStandIns(t, toolDir, map[string]string{name: says})
				if c.linked {
					if err := os.Symlink(path, filepath.Join(bin, name)); err != nil {
						t.Fatal(err)
					}
				}
			}
			dpkg, rpm := "exit 1\n", "exit 1\n"
			switch c.owner {
			case "deb":
				dpkg = fmt.Sprintf("[ \"$1 $2\" = \"-S %s\" ]\n", path)
			case "rpm":
				rpm = fmt.Sprintf("[ \"$1 $2\" = \"-qf %s\" ] && echo %s-1.35.4-150500.1.1.x86_64\n", path, name)
			}
			query := "exit 1\n"
			if c.pkg != "" {
				query = fmt.Sprintf("[ \"$3\" = %s ] && echo \"install ok installed %s\"\n", name, c.pkg)
			}
			writeStandIns(t, bin, map[string]string{"dpkg": dpkg, "rpm": rpm, "dpkg-query": query,
				"hostname": "echo test-node\n"})
			pin := strings.Repeat("ef", 32)
			if c.matchPin {
				sum := sha256.Sum256([]byte("#!/bin/sh\n" + says))
				pin = hex.EncodeToString(sum[:])
			}
			cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c",
				"set -eu\n"+scriptFunctions(script)+record+c.step+"\n")
			cmd.Env = []string{
				"PATH=" + bin + ":" + toolsDir(t, "readlink", "sed", "grep", "sha256sum"),
				"KUBE_VERSION=1.36.1", "TARGET_VERSION=v1.36.1", "ARCH=amd64",
				"KUBEADM_SHA256=" + pin, "KUBEADM_DEB_SHA256=kad", "KUBECTL_SHA256=kc", "KUBECTL_DEB_SHA256=kcd",
			}
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("%s failed (%v); output:\n%s", c.step, err, out)
			}
			var installs []string
			for line := range strings.Lines(string(out)) {
				if strings.HasPrefix(line, "package ") || strings.HasPrefix(line, "binary ") {
					installs = append(installs, strings.TrimSpace(line))
				}
			}
			want := strings.NewReplacer("{bin}", bin, "{real}", real, "{pin}", pin).Replace(c.want)
			if c.want == "" && len(installs) > 0 || c.want != "" && !slices.Equal(installs, []string{want}) {
				t.Errorf("installed %q, want %q; output:\n%s", installs, want, out)
			}
			if c.wantLine != "" && !strings.Contains(string(out), c.wantLine) {
				t.Errorf("output does not say %q:\n%s", c.wantLine, out)
			}
		})
	}
}

// TestExecutorUpgrade_InstallsAKubePackage runs install_kube_deb as
// upgrade.sh defines it, against a local package repository and a stand-in
// dpkg. It installs the target build of the package named, for the node's
// architecture, only with the pinned checksum, fetching the repository
// index once per run. dpkg -i drops a hold on the package, as the kubeadm
// docs have admins set, so a held package is held again after.
func TestExecutorUpgrade_InstallsAKubePackage(t *testing.T) {
	script := executorScripts(t)["upgrade.sh"]
	debBody := map[string]string{"kubeadm": "kubeadm 1.36.1 amd64", "kubectl": "kubectl 1.36.1 amd64"}
	sha := func(body string) string {
		sum := sha256.Sum256([]byte(body))
		return hex.EncodeToString(sum[:])
	}
	entry := func(pkg, version, arch, body string) string {
		return fmt.Sprintf("Package: %s\nVersion: %s\nArchitecture: %s\nFilename: pool/%s_%s_%s.deb\nSHA256: %s\n",
			pkg, version, arch, pkg, version, arch, sha(body))
	}
	index := strings.Join([]string{
		entry("kubeadm", "1.36.10-1.1", "amd64", "newer"),
		entry("kubeadm", "1.36.1-1.1", "arm64", "arm"),
		entry("kubelet", "1.36.1-1.1", "amd64", "kubelet"),
		entry("kubeadm", "1.36.1-1.1", "amd64", debBody["kubeadm"]),
		entry("kubectl", "1.36.1-1.1", "amd64", debBody["kubectl"]),
	}, "\n")
	cases := []struct {
		name       string
		installs   []string // the packages installed, in turn
		pins       map[string]string
		held       bool
		unpinnedOK bool
		wantFail   string
		wantHold   bool
	}{
		{name: "pinned", installs: []string{"kubeadm"}, pins: map[string]string{"kubeadm": sha(debBody["kubeadm"])}},
		{name: "held", installs: []string{"kubeadm"}, pins: map[string]string{"kubeadm": sha(debBody["kubeadm"])},
			held: true, wantHold: true},
		{name: "another build than the pinned one", installs: []string{"kubeadm"},
			pins: map[string]string{"kubeadm": sha("other")}, wantFail: "FAILED"},
		{name: "unpinned", installs: []string{"kubeadm"}, wantFail: "no pinned checksum for the kubeadm 1.36.1 package"},
		{name: "unpinned where allowed", installs: []string{"kubeadm"}, unpinnedOK: true},
		{name: "two packages, one index", installs: []string{"kubeadm", "kubectl"},
			pins: map[string]string{"kubeadm": sha(debBody["kubeadm"]), "kubectl": sha(debBody["kubectl"])}},
		{name: "a package the repository lacks", installs: []string{"kubelet-extra"},
			wantFail: "could not find a kubelet-extra 1.36.1 package for amd64"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var mu sync.Mutex
			var fetched []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				fetched = append(fetched, r.URL.Path)
				mu.Unlock()
				switch r.URL.Path {
				case "/deb/v1.36/Packages":
					_, _ = w.Write([]byte(index))
				case "/deb/v1.36/pool/kubeadm_1.36.1-1.1_amd64.deb":
					_, _ = w.Write([]byte(debBody["kubeadm"]))
				case "/deb/v1.36/pool/kubectl_1.36.1-1.1_amd64.deb":
					_, _ = w.Write([]byte(debBody["kubectl"]))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(srv.Close)
			dir, bin := t.TempDir(), t.TempDir()
			calls := filepath.Join(dir, "dpkg-calls")
			status := "install ok installed"
			if c.held {
				status = "hold ok installed"
			}
			writeStandIns(t, bin, map[string]string{
				"dpkg":       fmt.Sprintf("echo \"$*|$(cat)\" >> %q\n", calls),
				"dpkg-query": fmt.Sprintf("echo %q\n", status),
				"dpkg-deb":   "exit 0\n",
			})
			var run strings.Builder
			for _, pkg := range c.installs {
				fmt.Fprintf(&run, "install_kube_deb %s %q\n", pkg, c.pins[pkg])
			}
			cmd := exec.CommandContext(t.Context(), "sh", "-c", "set -eu\n"+scriptFunctions(script)+run.String())
			cmd.Env = append(os.Environ(), "PATH="+bin+":/usr/bin:/bin:"+filepath.Dir(mustLookPath(t, "sha256sum")),
				"KUBE_VERSION=1.36.1", "ARCH=amd64", "WORKDIR="+dir, "KUBE_DEB_REPO_BASE_URL="+srv.URL+"/deb/{minor}",
				"ALLOW_UNPINNED_CHECKSUMS="+strconv.FormatBool(c.unpinnedOK))
			out, err := cmd.CombinedOutput()
			got, _ := os.ReadFile(calls)
			if c.wantFail != "" {
				if err == nil || !strings.Contains(string(out), c.wantFail) {
					t.Fatalf("err=%v, want a failure saying %q; output:\n%s", err, c.wantFail, out)
				}
				if strings.Contains(string(got), " -i ") {
					t.Errorf("dpkg installed something after all: %s", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("failed (%v); output:\n%s", err, out)
			}
			var want []string
			for _, pkg := range c.installs {
				want = append(want, "--force-confdef --force-confold -i "+filepath.Join(dir, pkg+".deb")+"|")
				if c.wantHold {
					want = append(want, "--set-selections|"+pkg+" hold")
				}
			}
			if lines := strings.Split(strings.TrimSpace(string(got)), "\n"); !slices.Equal(lines, want) {
				t.Errorf("dpkg ran\n%s\nwant\n%s", strings.Join(lines, "\n"), strings.Join(want, "\n"))
			}
			mu.Lock()
			defer mu.Unlock()
			const indexPath = "/deb/v1.36/Packages"
			if n := slices.Index(fetched, indexPath); n < 0 || slices.Contains(fetched[n+1:], indexPath) {
				t.Errorf("the index was not fetched exactly once: %v", fetched)
			}
		})
	}
}

// TestExecutorUpgrade_InstallsAReleaseBinary runs install_release_binary
// as upgrade.sh defines it. The file is swapped for the release binary only
// once it has the pinned checksum, in one rename, so the path never holds
// a partial or unverified file.
func TestExecutorUpgrade_InstallsAReleaseBinary(t *testing.T) {
	script := executorScripts(t)["upgrade.sh"]
	const release = "kubectl v1.36.1"
	sum := sha256.Sum256([]byte(release))
	pin := hex.EncodeToString(sum[:])
	cases := []struct {
		name, pin  string
		unpinnedOK bool
		wantOK     bool
	}{
		{name: "pinned", pin: pin, wantOK: true},
		{name: "another binary than the pinned one", pin: strings.Repeat("ef", 32)},
		{name: "unpinned", pin: ""},
		{name: "unpinned where allowed", pin: "", unpinnedOK: true, wantOK: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/release/v1.36.1/bin/linux/amd64/kubectl":
					_, _ = w.Write([]byte(release))
				case "/release/v1.36.1/bin/linux/amd64/kubectl.sha256":
					_, _ = w.Write([]byte(pin))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(srv.Close)
			dir, node := t.TempDir(), t.TempDir()
			old := filepath.Join(node, "kubectl")
			if err := os.WriteFile(old, []byte("kubectl v1.35.4"), 0o755); err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), "sh", "-c",
				"set -eu\n"+scriptFunctions(script)+fmt.Sprintf("install_release_binary kubectl %q %q\n", old, c.pin))
			cmd.Env = append(os.Environ(), "PATH=/usr/bin:/bin:"+filepath.Dir(mustLookPath(t, "sha256sum")),
				"TARGET_VERSION=v1.36.1", "ARCH=amd64", "WORKDIR="+dir, "BASE_URL="+srv.URL+"/release",
				"ALLOW_UNPINNED_CHECKSUMS="+strconv.FormatBool(c.unpinnedOK))
			out, err := cmd.CombinedOutput()
			if (err == nil) != c.wantOK {
				t.Fatalf("succeeded=%v, want %v; output:\n%s", err == nil, c.wantOK, out)
			}
			got, _ := os.ReadFile(old)
			want := "kubectl v1.35.4"
			if c.wantOK {
				want = release
			}
			if string(got) != want {
				t.Errorf("the node's kubectl holds %q, want %q", got, want)
			}
			if info, err := os.Stat(old); err != nil || info.Mode().Perm() != 0o755 {
				t.Errorf("the node's kubectl is not mode 0755: %v %v", info, err)
			}
			if left, _ := filepath.Glob(filepath.Join(node, "*.kuo-new")); len(left) > 0 {
				t.Errorf("left %v beside it", left)
			}
		})
	}
}

// TestExecutorUpgrade_PassesPatchesWhereTheNodeHasThem: kubeadm upgrade
// gets --patches when the setting names a directory this node has, and
// nothing otherwise, since kubeadm fails on a directory that is missing.
func TestExecutorUpgrade_PassesPatchesWhereTheNodeHasThem(t *testing.T) {
	script := executorScripts(t)["upgrade.sh"]
	start := strings.Index(script, "\n  if [ -n \"${KUBEADM_IGNORE_PREFLIGHT_ERRORS}\" ]; then")
	end := strings.Index(script, "\n  if [ \"${UPGRADE_MODE}\" = \"apply\" ]; then")
	if start < 0 || end < start {
		t.Fatal("upgrade.sh builds no kubeadm flags before running kubeadm upgrade")
	}
	section := script[start:end]
	present := t.TempDir()
	for _, tc := range []struct {
		name, dir, ignore, want string
	}{
		{"none set", "", "", ""},
		{"set and present", present, "", "--patches=" + present},
		{"set but missing here", filepath.Join(present, "missing"), "", ""},
		{"with ignored checks", present, "SystemVerification",
			"--ignore-preflight-errors=SystemVerification --patches=" + present},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), "sh", "-c", "set -eu\n"+section+"\necho \"flags:$*\"\n")
			cmd.Env = append(os.Environ(), "KUBEADM_PATCHES_DIR="+tc.dir, "KUBEADM_IGNORE_PREFLIGHT_ERRORS="+tc.ignore)
			out, err := cmd.CombinedOutput()
			if err != nil || strings.TrimSpace(string(out)) != strings.TrimSpace("flags:"+tc.want) {
				t.Errorf("got %q (%v), want flags:%s", out, err, tc.want)
			}
		})
	}
}
