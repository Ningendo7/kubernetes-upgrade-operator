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
	"hash/fnv"
	"path"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	allowPrivilegeEscalation := false
	readOnlyRootFS := true
	automountToken := false
	root := int64(0)
	runAsNonRoot := false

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
					Volumes: volumes,
					Containers: []corev1.Container{
						{
							Name:            etcdctlCheckContainer,
							Image:           etcdImage(etcdPod),
							ImagePullPolicy: corev1.PullNever,
							Command:         []string{etcdctlPath},
							// Only this node's own member, never --cluster:
							// one node's view of the others would make the
							// whole verdict only as reliable as that node.
							// The caller checks each control-plane node's
							// member this way and counts the majority itself.
							Args: []string{
								"--endpoints=https://127.0.0.1:2379",
								"--cacert=" + path.Join(etcdCertsMount, "ca.crt"),
								"--cert=" + path.Join(etcdCertsMount, "healthcheck-client.crt"),
								"--key=" + path.Join(etcdCertsMount, "healthcheck-client.key"),
								"endpoint", "health",
							},
							VolumeMounts:             mounts,
							TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
							SecurityContext: &corev1.SecurityContext{
								RunAsUser:    &root,
								RunAsNonRoot: &runAsNonRoot,
								Capabilities: &corev1.Capabilities{
									Drop: []corev1.Capability{"ALL"},
								},
								AllowPrivilegeEscalation: &allowPrivilegeEscalation,
								ReadOnlyRootFilesystem:   &readOnlyRootFS,
								SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
							},
						},
					},
				},
			},
		},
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
// group is reconciled as soon as they finish; empty sets none.
func CheckEtcdQuorumViaEtcdctl(
	ctx context.Context,
	c client.Client,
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
	var healthyNodes, failures []string
	for i := range finished {
		if jobConditionState(&finished[i].job) == jobComplete {
			healthyNodes = append(healthyNodes, finished[i].node)
			obs.ExecutorJobTotal.WithLabelValues("Kubeadm", "etcd_healthcheck", "succeeded").Inc()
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
	if healthy >= quorum {
		status.Healthy = true
		return true, status, nil
	}
	status.Reason = fmt.Sprintf(
		"only %d/%d control-plane etcd members report healthy via etcdctl, need at least %d; failed: %s",
		healthy,
		total,
		quorum,
		strings.Join(failures, "; "),
	)
	return true, status, nil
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
