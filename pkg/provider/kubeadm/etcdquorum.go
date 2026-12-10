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
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/checksums"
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

// buildEtcdctlHealthCheckJob constructs the privileged, node-pinned Job
// that runs a real etcdctl health check against nodeName's own local etcd
// member. Reuses the same executor image, namespace, and ServiceAccount
// as the upgrade Job (see executor.go). This check needs no CRI/apt
// access at all, only the hosts etcd client certs and network, but
// nsenter --mount itself needs SYS_CHROOT in addition to SYS_ADMIN - its
// mount-namespace reassociation invokes a chroot-adjacent syscall to keep
// the calling process's working directory sane (without it nsenter fails
// with "reassociate to namespace ns/mnt failed: Operation not permitted",
// even with SYS_ADMIN present) - so this only
// narrows the namespace set (mount/net/pid, no uts/ipc), not capabilities.
func buildEtcdctlHealthCheckJob(nodeName, etcdVersion, etcdctlSHA string) *batchv1.Job {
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
					Annotations: map[string]string{
						// Same reasoning as the upgrade Job: containerd's
						// default AppArmor profile denies ptrace
						// regardless of Linux capabilities, and nsenter
						// needs to open /proc/1/ns/* before it can
						// re-enter the hosts namespaces at all.
						"container.apparmor.security.beta.kubernetes.io/" + etcdctlCheckContainer: "unconfined",
					},
				},
				Spec: corev1.PodSpec{
					ServiceAccountName:           executorServiceAccount,
					AutomountServiceAccountToken: &automountToken,
					RestartPolicy:                corev1.RestartPolicyNever,
					NodeName:                     nodeName,
					HostPID:                      true,
					ActiveDeadlineSeconds:        &activeDeadline,
					Tolerations: []corev1.Toleration{
						{
							Operator: corev1.TolerationOpExists,
						},
					},
					Containers: []corev1.Container{
						{
							Name:    etcdctlCheckContainer,
							Image:   ExecutorImage,
							Command: []string{"/usr/local/bin/etcd-healthcheck.sh"},
							Env: append([]corev1.EnvVar{
								{
									Name:  "ETCD_VERSION",
									Value: etcdVersion,
								},
								{
									Name:  "ETCDCTL_SHA256",
									Value: etcdctlSHA,
								},
								{
									Name:  allowUnpinnedEnv,
									Value: boolEnv(AllowUnpinnedChecksums),
								},
							}, artifactSourceEnv()...),
							SecurityContext: &corev1.SecurityContext{
								Capabilities: &corev1.Capabilities{
									Add:  []corev1.Capability{"SYS_ADMIN", "SYS_CHROOT", "SYS_PTRACE"},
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
}

// pinnedEtcdctlSHA resolves the pinned etcdctl tarball checksum for the
// running etcd version on the given node's architecture. Same fail-closed
// contract as pinnedSumsFor.
func pinnedEtcdctlSHA(etcdVersion string, node corev1.Node) (string, error) {
	set, err := checksums.LookupEtcd(etcdVersion, node.Status.NodeInfo.Architecture)
	if err != nil {
		if AllowUnpinnedChecksums {
			return "", nil
		}
		return "", fmt.Errorf("refusing to run the etcd health check on node %q: %w", node.Name, err)
	}
	return set.EtcdctlTarball, nil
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
	etcdVersion, owner string,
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
	for _, node := range cpNodes {
		var job batchv1.Job
		key := client.ObjectKey{Namespace: ExecutorNamespace, Name: etcdctlCheckJobName(node.Name)}
		getErr := c.Get(ctx, key, &job)
		switch {
		case apierrors.IsNotFound(getErr):
			etcdctlSHA, shaErr := pinnedEtcdctlSHA(etcdVersion, node)
			if shaErr != nil {
				return false, k8sutil.EtcdQuorumStatus{}, shaErr
			}
			newJob := buildEtcdctlHealthCheckJob(node.Name, etcdVersion, etcdctlSHA)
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
		return false, k8sutil.EtcdQuorumStatus{}, nil
	}

	// Verdict reached: record each result once and clear the Jobs so the
	// next check starts from fresh ones.
	var healthyNodes []string
	for i := range finished {
		if jobConditionState(&finished[i].job) == jobComplete {
			healthyNodes = append(healthyNodes, finished[i].node)
			obs.ExecutorJobTotal.WithLabelValues("Kubeadm", "etcd_healthcheck", "succeeded").Inc()
		} else {
			obs.ExecutorJobTotal.WithLabelValues("Kubeadm", "etcd_healthcheck", "failed").Inc()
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
		"only %d/%d control-plane etcd members report healthy via etcdctl, need at least %d",
		healthy,
		total,
		quorum,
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
