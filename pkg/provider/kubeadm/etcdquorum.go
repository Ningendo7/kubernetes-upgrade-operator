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
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	obs "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/observability"
)

// etcdctlCheckJobName deterministically names the per-node etcdctl health
// check Job, the same way jobNameFor does for upgrade Jobs.
func etcdctlCheckJobName(nodeName string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte("etcdctl-health@" + nodeName))
	return fmt.Sprintf("kuo-etcdctl-%x", h.Sum32())
}

// The etcd client files the check reads, mounted one by one so the
// container never sees the rest of the directory, which holds etcd's CA
// key and its server and peer keys.
const (
	etcdCertsMount        = "/etc/kubernetes/pki/etcd"
	defaultEtcdCertsDir   = "/etc/kubernetes/pki/etcd"
	kubeadmEtcdCertVolume = "etcd-certs"
	etcdctlPath           = "/usr/local/bin/etcdctl"
)

var etcdctlCheckFiles = []string{"ca.crt", "healthcheck-client.crt", "healthcheck-client.key"}

// buildEtcdctlHealthCheckJob constructs the node-pinned Job that runs
// etcdctl against nodeName's own local etcd member, from the image of the
// etcd static pod running there. That image is on the node already and
// ships etcdctl at the version of the member it checks, so the check
// downloads nothing and works without a registry or the internet: the
// image is never pulled, and a node without it fails the check rather
// than fetching it. The pod uses the host's network to reach etcd's
// client port on 127.0.0.1, and reads only the healthcheck client's cert
// and key and the etcd CA cert. It runs as root, the owner of the key,
// with every capability dropped.
func buildEtcdctlHealthCheckJob(nodeName string, etcdPod *corev1.Pod) *batchv1.Job {
	backoffLimit := int32(1)
	// CheckEtcdQuorumViaEtcdctl deletes these itself once every node's
	// result is in. The TTL only cleans up after an abandoned check, and
	// must be longer than etcdctlResultMaxAge: a finished Job removed by
	// its TTL while another node's is still running is a lost result.
	ttl := int32(300)
	activeDeadline := int64(60)
	automountToken := false
	volumes, mounts := etcdClientVolumes(etcdPod)

	// check is a container that runs etcdctl against this node's own
	// member only, never --cluster: one node's view of the others would
	// make the whole verdict only as reliable as that node. The caller
	// checks each control-plane node's member this way and counts the
	// majority itself.
	check := func(command ...string) corev1.Container {
		return corev1.Container{
			Name:                     etcdctlCheckContainer,
			Image:                    etcdImage(etcdPod),
			ImagePullPolicy:          corev1.PullNever,
			Command:                  []string{etcdctlPath},
			Args:                     append(etcdctlConnection(), command...),
			VolumeMounts:             mounts,
			TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			SecurityContext:          rootWithoutCapabilities(),
		}
	}
	// The etcd image has no shell, so the member's database size is read
	// from this container's log; see etcdDatabaseFull.
	status := check("endpoint", "status", "--write-out=json")
	status.Name = etcdctlStatusContainer

	return &batchv1.Job{
		Name:      etcdctlCheckJobName(nodeName),
		Namespace: ExecutorNamespace,
		Labels: map[string]string{
			nodeNameLabel: sanitizeLabelValue(nodeName),
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: &ttl,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						nodeNameLabel: sanitizeLabelValue(nodeName),
					},
				},
				Spec: corev1.PodSpec{
					ServiceAccountName:           executorServiceAccount,
					AutomountServiceAccountToken: &automountToken,
					RestartPolicy:                corev1.RestartPolicyNever,
					NodeName:                     nodeName,
					HostNetwork:                  true,
					ActiveDeadlineSeconds:        &activeDeadline,
					Tolerations: []corev1.Toleration{
						{
							Operator: corev1.TolerationOpExists,
						},
					},
					Volumes:    volumes,
					Containers: []corev1.Container{check("endpoint", "health"), status},
				},
			},
		},
	}
}

// etcdClientVolumes mounts the etcd client files etcdctl reads, from the
// host directory etcdPod takes its certs from.
func etcdClientVolumes(etcdPod *corev1.Pod) ([]corev1.Volume, []corev1.VolumeMount) {
	certsDir := etcdCertsDir(etcdPod)
	fileType := corev1.HostPathFile
	volumes := make([]corev1.Volume, 0, len(etcdctlCheckFiles))
	mounts := make([]corev1.VolumeMount, 0, len(etcdctlCheckFiles))
	for i, name := range etcdctlCheckFiles {
		volume := fmt.Sprintf("etcd-client-%d", i)
		volumes = append(volumes, corev1.Volume{
			Name: volume,
			HostPath: &corev1.HostPathVolumeSource{
				Path: path.Join(certsDir, name), Type: &fileType,
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name: volume, MountPath: path.Join(etcdCertsMount, name), ReadOnly: true,
		})
	}
	return volumes, mounts
}

// etcdctlConnection is the etcdctl flags that reach this node's own etcd
// member, with the files etcdClientVolumes mounts.
func etcdctlConnection() []string {
	return []string{
		"--endpoints=https://127.0.0.1:2379",
		"--cacert=" + path.Join(etcdCertsMount, "ca.crt"),
		"--cert=" + path.Join(etcdCertsMount, "healthcheck-client.crt"),
		"--key=" + path.Join(etcdCertsMount, "healthcheck-client.key"),
	}
}

// rootWithoutCapabilities runs a container as root, which owns the etcd
// client key and the files on the host these containers read and write,
// with every capability dropped and a read-only root filesystem.
func rootWithoutCapabilities() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		RunAsUser:    ptr.To(int64(0)),
		RunAsNonRoot: ptr.To(false),
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
		AllowPrivilegeEscalation: ptr.To(false),
		ReadOnlyRootFilesystem:   ptr.To(true),
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
}

// etcdImage is the image of the etcd container of a kubeadm etcd pod.
func etcdImage(pod *corev1.Pod) string {
	for _, c := range pod.Spec.Containers {
		if c.Name == "etcd" {
			return c.Image
		}
	}
	return pod.Spec.Containers[0].Image
}

// etcdCertsDir is the host directory holding a kubeadm etcd pod's certs,
// read from the pod so a cluster with its own certificatesDir works too.
func etcdCertsDir(pod *corev1.Pod) string {
	for _, v := range pod.Spec.Volumes {
		if v.Name == kubeadmEtcdCertVolume && v.HostPath != nil {
			return v.HostPath.Path
		}
	}
	return defaultEtcdCertsDir
}

// etcdPodsByNode maps each node to the kubeadm etcd static pod running on
// it.
func etcdPodsByNode(ctx context.Context, c client.Client) (map[string]*corev1.Pod, error) {
	var pods corev1.PodList
	if err := c.List(ctx, &pods,
		client.InNamespace("kube-system"),
		client.MatchingLabels{"component": "etcd"},
	); err != nil {
		return nil, fmt.Errorf("listing etcd pods: %w", err)
	}
	byNode := make(map[string]*corev1.Pod, len(pods.Items))
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Spec.NodeName != "" && len(pod.Spec.Containers) > 0 && pod.DeletionTimestamp == nil {
			byNode[pod.Spec.NodeName] = pod
		}
	}
	return byNode, nil
}

// CheckEtcdQuorumViaEtcdctl runs a real etcdctl health check against
// EACH control-plane nodes own local etcd member independently (never a
// single nodes --cluster cross-discovery, which would make the whole
// determination only as reliable as whichever one node answered it) and
// computes majority here, mirroring k8sutil.CheckEtcdQuorumViaAPIServers's
// arithmetic exactly. Each nodes check runs as its own short-lived Job;
// done is false while any of them is still pending or running, in which
// case the caller should retry later rather than treat this as a result.
// owner is the UID of the group asking, set on the Jobs it creates so that
// group is reconciled as soon as they finish; empty sets none. A majority
// of healthy members does not pass if any healthy member's database is
// too close to its space quota (see etcdDatabaseFull); output reads what
// each finished Job printed, to learn that.
func CheckEtcdQuorumViaEtcdctl(
	ctx context.Context,
	c client.Client,
	output JobOutput,
	cpNodes []corev1.Node,
	owner string,
) (done bool, status k8sutil.EtcdQuorumStatus, err error) {
	if len(cpNodes) == 0 {
		return true, k8sutil.EtcdQuorumStatus{Healthy: true, Reason: "no control-plane nodes to check"}, nil
	}

	// Every node's result must be in before any Job is deleted. Deleting a
	// finished Job as soon as it is seen, while another node's is still
	// running, discards that result: the next pass recreates it and the
	// straggler finishes alone, so once the nodes drift out of phase they
	// never all finish in the same pass and the check never completes.
	total := len(cpNodes)
	now := time.Now()
	pending := 0
	type result struct {
		node string
		job  batchv1.Job
	}
	var finished []result
	var etcdPods map[string]*corev1.Pod
	var noEtcdPod []string
	for _, node := range cpNodes {
		var job batchv1.Job
		key := client.ObjectKey{Namespace: ExecutorNamespace, Name: etcdctlCheckJobName(node.Name)}
		getErr := c.Get(ctx, key, &job)
		switch {
		case apierrors.IsNotFound(getErr):
			if etcdPods == nil {
				if etcdPods, err = etcdPodsByNode(ctx, c); err != nil {
					return false, k8sutil.EtcdQuorumStatus{}, err
				}
			}
			etcdPod, ok := etcdPods[node.Name]
			if !ok {
				// The kubelet replaces a static pod's mirror pod when its
				// manifest changes, as it does while that node's etcd is
				// upgraded, so this is waited out like a running check.
				noEtcdPod = append(noEtcdPod, node.Name)
				pending++
				continue
			}
			newJob := buildEtcdctlHealthCheckJob(node.Name, etcdPod)
			newJob.Annotations = map[string]string{createdAtAnnotation: now.UTC().Format(time.RFC3339)}
			if owner != "" {
				newJob.Labels[groupUIDLabel] = owner
			}
			if createErr := c.Create(ctx, newJob); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
				return false, k8sutil.EtcdQuorumStatus{}, fmt.Errorf(
					"creating etcdctl health check job for node %q: %w",
					node.Name,
					createErr,
				)
			}
			pending++
			continue
		case getErr != nil:
			return false, k8sutil.EtcdQuorumStatus{}, fmt.Errorf(
				"getting etcdctl health check job for node %q: %w",
				node.Name,
				getErr,
			)
		}

		if jobConditionState(&job) == jobRunning {
			pending++
			continue
		}
		// A result left over from an earlier, abandoned check says
		// nothing about etcd now; run that node again.
		if createdBefore(&job, now.Add(-etcdctlResultMaxAge)) {
			_ = c.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground))
			pending++
			continue
		}
		finished = append(finished, result{node: node.Name, job: job})
	}

	if pending > 0 {
		if len(noEtcdPod) > 0 {
			status.Reason = fmt.Sprintf("waiting for an etcd pod in kube-system on control-plane nodes %v", noEtcdPod)
		}
		return false, status, nil
	}

	// Verdict reached: record each result once and clear the Jobs so the
	// next check starts from fresh ones.
	var healthyNodes, failures, full []string
	for i := range finished {
		if jobConditionState(&finished[i].job) == jobComplete {
			healthyNodes = append(healthyNodes, finished[i].node)
			obs.ExecutorJobTotal.WithLabelValues("Kubeadm", "etcd_healthcheck", "succeeded").Inc()
			if etcdPods == nil {
				if etcdPods, err = etcdPodsByNode(ctx, c); err != nil {
					return false, k8sutil.EtcdQuorumStatus{}, err
				}
			}
			if why := etcdDatabaseFull(ctx, output, &finished[i].job, etcdPods[finished[i].node]); why != "" {
				full = append(full, finished[i].node+": "+why)
			}
		} else {
			obs.ExecutorJobTotal.WithLabelValues("Kubeadm", "etcd_healthcheck", "failed").Inc()
			if detail := jobFailureDetail(ctx, c, &finished[i].job); detail != "" {
				failures = append(failures, finished[i].node+": "+detail)
			} else {
				failures = append(failures, finished[i].node)
			}
		}
		_ = c.Delete(ctx, &finished[i].job, client.PropagationPolicy(metav1.DeletePropagationBackground))
	}

	healthy := len(healthyNodes)
	quorum := total/2 + 1
	status = k8sutil.EtcdQuorumStatus{TotalMembers: total, HealthyMembers: healthy, HealthyNodes: healthyNodes}
	if healthy < quorum {
		status.Reason = fmt.Sprintf(
			"only %d/%d control-plane etcd members report healthy via etcdctl, need at least %d; failed: %s",
			healthy,
			total,
			quorum,
			strings.Join(failures, "; "),
		)
		if strings.Contains(status.Reason, "Active Alarm(s)") {
			status.Reason += ". An etcd alarm must be resolved and cleared (etcdctl alarm disarm) before " +
				"upgrading: NOSPACE means etcd refuses every write until space is freed, CORRUPT that a " +
				"member's data no longer matches the others"
		}
		return true, status, nil
	}
	if len(full) > 0 {
		status.Reason = fmt.Sprintf("etcd is too close to its space quota to upgrade (%s). A member that "+
			"reaches it raises a NOSPACE alarm and etcd refuses every write, which would stop the upgrade "+
			"partway, for instance after kubeadm replaced a node's static pods but before it saved the "+
			"cluster configuration. Compact and defragment etcd, or raise --quota-backend-bytes",
			strings.Join(full, "; "))
		return true, status, nil
	}
	status.Healthy = true
	return true, status, nil
}

// etcdDatabaseMaxPercent is how full, as a percentage of its space quota,
// a member's database may be for an upgrade to start a batch. An upgrade
// writes as it goes (node and pod updates as nodes drain, kubeadm's
// configuration), and the database file only shrinks when defragmented,
// so it needs headroom.
const etcdDatabaseMaxPercent = 90

// etcdDefaultQuotaBytes is etcd's space quota when --quota-backend-bytes
// is not set.
const etcdDefaultQuotaBytes int64 = 2 << 30

// JobOutput returns what a container of a finished Job printed.
type JobOutput func(ctx context.Context, job *batchv1.Job, container string) (string, error)

// etcdDatabaseFull returns why the member job checked has too little room
// left under its space quota, or "". The quota applies to the size of the
// database file, not to the part in use: a fragmented database reaches it
// with much of the file free, which defragmenting reclaims.
func etcdDatabaseFull(ctx context.Context, output JobOutput, job *batchv1.Job, etcdPod *corev1.Pod) string {
	printed, err := output(ctx, job, etcdctlStatusContainer)
	if err != nil {
		return "could not read its database size: " + err.Error()
	}
	var statuses []struct {
		Status struct {
			DBSize      int64 `json:"dbSize"`
			DBSizeInUse int64 `json:"dbSizeInUse"`
			// Reported from etcd v3.6 on.
			DBSizeQuota int64 `json:"dbSizeQuota"`
		} `json:"Status"`
	}
	if err := json.Unmarshal([]byte(printed), &statuses); err != nil || len(statuses) != 1 {
		return fmt.Sprintf("could not read its database size from %q", truncate(printed, 200))
	}
	st := statuses[0].Status
	quota := st.DBSizeQuota
	if quota <= 0 {
		quota = etcdQuotaFromPod(etcdPod)
	}
	if st.DBSize*100 < quota*etcdDatabaseMaxPercent {
		return ""
	}
	return fmt.Sprintf("its database is %s of a %s quota, %d%%, with %s of it in use",
		mebibytes(st.DBSize), mebibytes(quota), st.DBSize*100/quota, mebibytes(st.DBSizeInUse))
}

// etcdQuotaFromPod reads --quota-backend-bytes from a kubeadm etcd pod.
func etcdQuotaFromPod(pod *corev1.Pod) int64 {
	if pod == nil {
		return etcdDefaultQuotaBytes
	}
	for _, ctr := range pod.Spec.Containers {
		args := append(slices.Clone(ctr.Command), ctr.Args...)
		for i, arg := range args {
			value, ok := strings.CutPrefix(arg, "--quota-backend-bytes=")
			if !ok && arg == "--quota-backend-bytes" && i+1 < len(args) {
				value, ok = args[i+1], true
			}
			if !ok {
				continue
			}
			// etcd treats 0 as unset.
			if quota, err := strconv.ParseInt(value, 10, 64); err == nil && quota > 0 {
				return quota
			}
		}
	}
	return etcdDefaultQuotaBytes
}

func mebibytes(b int64) string {
	return fmt.Sprintf("%d MiB", b>>20)
}

func truncate(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

// JobOutputVia reads a finished Job's container log through the API
// server cfg points at, from the Job's pod that succeeded.
func JobOutputVia(c client.Reader, cfg *rest.Config) JobOutput {
	return func(ctx context.Context, job *batchv1.Job, container string) (string, error) {
		var pods corev1.PodList
		if err := c.List(ctx, &pods,
			client.InNamespace(job.Namespace), client.MatchingLabels{jobNameLabel: job.Name}); err != nil {
			return "", fmt.Errorf("listing pods of job %s: %w", job.Name, err)
		}
		i := slices.IndexFunc(pods.Items, func(p corev1.Pod) bool { return p.Status.Phase == corev1.PodSucceeded })
		if i == -1 {
			return "", fmt.Errorf("job %s has no succeeded pod", job.Name)
		}
		transport, err := rest.TransportFor(cfg)
		if err != nil {
			return "", err
		}
		logURL := strings.TrimSuffix(cfg.Host, "/") + "/api/v1/namespaces/" + url.PathEscape(job.Namespace) +
			"/pods/" + url.PathEscape(pods.Items[i].Name) + "/log?" +
			url.Values{"container": {container}, "limitBytes": {"65536"}}.Encode()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, logURL, nil)
		if err != nil {
			return "", err
		}
		resp, err := (&http.Client{Transport: transport, Timeout: 10 * time.Second}).Do(req)
		if err != nil {
			return "", fmt.Errorf("reading log of pod %s: %w", pods.Items[i].Name, err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
		if err != nil {
			return "", fmt.Errorf("reading log of pod %s: %w", pods.Items[i].Name, err)
		}
		if resp.StatusCode != http.StatusOK {
			return "", fmt.Errorf("reading log of pod %s: %s: %s", pods.Items[i].Name, resp.Status, truncate(string(body), 200))
		}
		return string(body), nil
	}
}

// etcdctlResultMaxAge bounds how long ago a check may have been started
// and still count. Comfortably longer than one Job can run
// (activeDeadlineSeconds 60 plus scheduling), so the nodes of one check
// always fit inside it.
const etcdctlResultMaxAge = 3 * time.Minute

// createdAtAnnotation records when the operator created an etcd health
// check Job, by its own clock.
const createdAtAnnotation = "upgrade.k8s-upgrade-operator/created-at"

// createdBefore reports whether the operator created job before cutoff,
// both by the operator's own clock. The Job's conditions are stamped by the
// Job controller's clock, which can be minutes away from it: judged by
// those, a fresh result can look stale on every pass, so the check never
// finishes, or a stale one fresh. A Job without the stamp counts as stale,
// so it is run again.
func createdBefore(job *batchv1.Job, cutoff time.Time) bool {
	created, err := time.Parse(time.RFC3339, job.Annotations[createdAtAnnotation])
	return err != nil || created.Before(cutoff)
}

type jobState int

const (
	jobRunning jobState = iota
	jobComplete
	jobFailed
)

func jobConditionState(job *batchv1.Job) jobState {
	for _, cond := range job.Status.Conditions {
		if cond.Status != corev1.ConditionTrue {
			continue
		}
		switch cond.Type {
		case batchv1.JobComplete:
			return jobComplete
		case batchv1.JobFailed:
			return jobFailed
		default:
			// Suspended, FailureTarget and SuccessCriteriaMet come before the
			// terminal Complete or Failed condition; keep waiting for it.
		}
	}
	return jobRunning
}
