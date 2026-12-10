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
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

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
			job:       buildPreflightJob("worker-1", "v1.30.0", "node", ""),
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
		"preflight": buildPreflightJob(longNodeName, "v1.30.0", "node", ""),
		"etcd":      buildEtcdctlHealthCheckJob(longNodeName, "v3.5.24", ""),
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

// TestBuildUpgradeJob_PassesEveryPinnedChecksum: the script picks the
// kubelet binary or package depending on how the host installed it, so it
// needs the pin for both.
func TestBuildUpgradeJob_PassesEveryPinnedChecksum(t *testing.T) {
	job := buildUpgradeJob("worker-1", "v1.30.0", "", stepsFor("", false),
		pinnedChecksums{kubeadm: "ka", kubelet: "kb", kubeletDeb: "kd"})
	container := job.Spec.Template.Spec.Containers[0]
	for name, want := range map[string]string{
		"KUBEADM_SHA256":     "ka",
		"KUBELET_SHA256":     "kb",
		"KUBELET_DEB_SHA256": "kd",
	} {
		if got := envValue(container, name); got != want {
			t.Errorf("expected %s=%q, got %q", name, want, got)
		}
	}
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
			"preflight": buildPreflightJob("worker-1", "v1.30.0", "node", ""),
			"etcdctl":   buildEtcdctlHealthCheckJob("cp-1", "3.5.15", ""),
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

func TestIgnorePreflightErrors(t *testing.T) {
	t.Cleanup(func() { _ = SetIgnorePreflightErrors("") })
	jobs := func() map[string]*batchv1.Job {
		return map[string]*batchv1.Job{
			"upgrade":   buildUpgradeJob("worker-1", "v1.30.0", "", stepsFor("", false), pinnedChecksums{}),
			"preflight": buildPreflightJob("worker-1", "v1.30.0", "node", ""),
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

func TestBuildPreflightJob(t *testing.T) {
	job := buildPreflightJob("cp-1", "v1.30.0", "apply", "abc123")
	container := job.Spec.Template.Spec.Containers[0]

	if !slices.Equal(container.Command, []string{"/usr/local/bin/preflight.sh"}) {
		t.Errorf("expected the preflight script as command, got %v", container.Command)
	}
	for name, want := range map[string]string{
		"TARGET_VERSION":           "v1.30.0",
		"PREFLIGHT_MODE":           "apply",
		"KUBEADM_SHA256":           "abc123",
		"ALLOW_UNPINNED_CHECKSUMS": "false",
	} {
		if got := envValue(container, name); got != want {
			t.Errorf("expected %s=%q, got %q", name, want, got)
		}
	}
	if job.Labels[nodeNameLabel] != "cp-1" || job.Labels[targetVerLabel] != "v1.30.0" {
		t.Errorf("expected node and target labels, got %v", job.Labels)
	}

	if again := buildPreflightJob("cp-1", "v1.30.0", "node", ""); again.Name != job.Name {
		t.Errorf("expected the same (node, version) to produce the same name, got %q and %q", job.Name, again.Name)
	}
	if other := buildPreflightJob("cp-2", "v1.30.0", "apply", ""); other.Name == job.Name {
		t.Errorf("expected different nodes to produce different names")
	}
	if next := buildPreflightJob("cp-1", "v1.31.0", "apply", ""); next.Name == job.Name {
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

func containsCapability(caps []corev1.Capability, want corev1.Capability) bool {
	return slices.Contains(caps, want)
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
