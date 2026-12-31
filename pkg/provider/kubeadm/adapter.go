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
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/checksums"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	obs "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/observability"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
)

func boolToFloat(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// Adapter implements provider.Adapter for on-prem/bare-metal kubeadm
// clusters, upgrading nodes in place via a privileged per-node Job.
type Adapter struct {
	// seen times waits by the operator's own clock, as the start the API
	// records for them was stamped by another machine's clock: a pod's
	// start time and a node's Ready transition by the node's kubelet, a
	// node's upgrade start by whichever operator replica began it. See
	// k8sutil.Sightings.
	seen k8sutil.Sightings
	// clock is time.Now unless a test sets it.
	clock func() time.Time
	// output reads what a finished Job printed. JobOutputVia unless a
	// test sets it.
	output JobOutput
}

func (a *Adapter) now() time.Time {
	if a.clock != nil {
		return a.clock()
	}
	return time.Now()
}

func (a *Adapter) Type() upgradev1alpha1.ProviderType { return upgradev1alpha1.ProviderKubeadm }

func init() {
	provider.DefaultRegistry.Register(&Adapter{})
}

func (a *Adapter) SupportsStrategy(s upgradev1alpha1.NodeGroupStrategy) bool {
	return s == upgradev1alpha1.StrategyInPlace
}

// StagesControlPlane: a kubeadm control-plane kubelet reaches the API
// servers through the control-plane endpoint (usually a load balancer), so
// it can talk to any of them. Upgrading one node completely (components
// and kubelet) before the next would leave a new kubelet talking to old
// API servers, which the version skew policy forbids and which breaks in
// practice: a newer kubelet can send requests an older API server rejects,
// and then cannot start any pod on its node. So every node's components
// are upgraded first, then the kubelets.
func (a *Adapter) StagesControlPlane() bool { return true }

// Precheck gates on control-plane health before touching any node in the
// group - both when this group *is* the control plane (the per-CP-node
// quorum/health gate) and defensively for worker groups too. For a
// control-plane group it runs before each batch is dispatched, and the
// etcd checks require that quorum survives taking that batch's members
// down, not merely that a majority is healthy right now.
func (a *Adapter) Precheck(ctx context.Context, uc provider.UpgradeContext) (bool, string, error) {
	if job, node, err := foreignUpgradeRunning(ctx, uc); err != nil || job != "" {
		if err != nil {
			return false, "", err
		}
		return false, fmt.Sprintf(
			"waiting for upgrade Job %s on node %s, started for a NodeGroupUpgrade that was deleted, to finish",
			job, node), nil
	}

	health, err := k8sutil.CheckControlPlaneHealth(ctx, uc.Client)
	if err != nil {
		return false, "", err
	}
	if !health.Healthy {
		return false, health.Reason, nil
	}

	if uc.Group != nil && uc.Group.Spec.Role == upgradev1alpha1.RoleControlPlane {
		if uc.RestConfig == nil {
			// A missing RestConfig here means a real wiring gap, not an
			// expected runtime state - fail loudly rather than silently
			// skipping a safety check for the riskiest phase we have.
			return false, "", fmt.Errorf("cannot verify etcd quorum: no RestConfig configured for the kubeadm adapter")
		}
		cpNodes, err := k8sutil.ListControlPlaneNodes(ctx, uc.Client)
		if err != nil {
			return false, "", err
		}

		// Two independent etcd-health signals, both required: the
		// apiserver-proxy check (each apiserver's own etcd client, using
		// its apiserver-etcd-client cert) and a real etcdctl check (each
		// nodes own local member, using a completely different
		// healthcheck-client cert and code path). Neither is a superset
		// of the other - something wrong with one specific cert/client
		// path would not necessarily show up in the other - so both
		// majorities must pass, on top of the cheap Ready-proxy above.
		apiserverQuorum, err := k8sutil.CheckEtcdQuorumViaAPIServers(ctx, uc.RestConfig, uc.Reader(), cpNodes)
		if err != nil {
			return false, "", err
		}
		obs.EtcdQuorumHealthy.WithLabelValues("apiserver_proxy").Set(boolToFloat(apiserverQuorum.Healthy))
		if !apiserverQuorum.Healthy {
			return false, apiserverQuorum.Reason, nil
		}

		// An external etcd has no member on any node, so there is no
		// etcdctl check to run, and the batch restarts none of its
		// members, so there is no quorum for it to lose. A majority of
		// API servers reaching it is what the batch needs.
		config, refusal, err := clusterConfiguration(ctx, uc)
		if err != nil {
			return false, "", err
		}
		if refusal != "" {
			return false, refusal, nil
		}
		external, refusal := usesExternalEtcd(config)
		if refusal != "" {
			return false, refusal, nil
		}
		if external {
			return true, "", nil
		}
		batch := activeBatchNames(uc.Group)
		if ok, reason := apiserverQuorum.ToleratesLosing(batch); !ok {
			return false, "apiserver etcd checks: " + reason, nil
		}

		done, etcdctlQuorum, err := CheckEtcdQuorumViaEtcdctl(ctx, uc.Client, JobOutputVia(uc.Reader(), uc.RestConfig),
			cpNodes, groupUID(uc.Group))
		if err != nil {
			return false, "", err
		}
		if !done {
			if etcdctlQuorum.Reason != "" {
				return false, etcdctlQuorum.Reason, nil
			}
			return false, "waiting for etcdctl health check to complete", nil
		}
		obs.EtcdQuorumHealthy.WithLabelValues("etcdctl").Set(boolToFloat(etcdctlQuorum.Healthy))
		if !etcdctlQuorum.Healthy {
			return false, etcdctlQuorum.Reason, nil
		}
		if ok, reason := etcdctlQuorum.ToleratesLosing(batch); !ok {
			return false, "etcdctl checks: " + reason, nil
		}
		if etcdctlQuorum.CannotKeepQuorum() {
			uc.Log.Info("Upgrading with an etcd too small to keep quorum; writes pause while its member restarts",
				"members", etcdctlQuorum.TotalMembers, "nodes", batch)
		}
	}

	return true, "", nil
}

// Preflight runs the target kubeadm's own preflight checks on every node
// of the group still below the target, one Job per node, all at once (see
// buildPreflightJob). A check kubeadm makes fatal for "upgrade node" but
// only a warning for "upgrade apply" would otherwise pass on the first
// control-plane node and stop the second, leaving the control plane split
// across versions. The node that will run "upgrade apply" is checked with
// apply's checks, the rest with "upgrade node"'s.
//
// Finished Jobs are left in place: they are the record of each node's
// verdict, so asking again gives the same answer without rerunning
// anything. That matters because the caller waits for every group, and a
// group that cleared its Jobs on reaching its own verdict would start over
// on the next pass while another group was still running. A passed one's
// TTL removes it, as does Abandon; a failed one is kept until Abandon (see
// keepFailedJob). A later upgrade replaces them, since a Job made for
// another group says nothing about this one.
func (a *Adapter) Preflight(ctx context.Context, uc provider.UpgradeContext) (bool, string, error) {
	if uc.Group == nil {
		return true, "", nil
	}
	names := uc.Group.Spec.Nodes
	if len(uc.PreflightNodes) > 0 {
		names = uc.PreflightNodes
	}
	nodes, err := nodesBelowTarget(ctx, uc, names)
	if err != nil {
		return false, "", err
	}
	// BeginBatch gives "apply" to the first node it dispatches, which is the
	// first node in spec order still below the target. A node that joined
	// later is never that node.
	applyNode := ""
	if uc.Group.Spec.Role == upgradev1alpha1.RoleControlPlane && len(nodes) > 0 && len(uc.PreflightNodes) == 0 &&
		isFirstControlPlaneUpgrade(uc.Group, uc.TargetVersion) {
		applyNode = nodes[0].Name
	}
	owner := groupUID(uc.Group)
	isControlPlane := uc.Group.Spec.Role == upgradev1alpha1.RoleControlPlane
	clusterConfig, configRead := "", false

	// One read of the cache per pass, not a request per node: at the
	// client's default 20 requests a second, a 1,000-node group would
	// spend 50 seconds of each pass on them and hold up every other
	// request the manager makes. A cached copy may lag a moment behind,
	// which each case below allows for: a Job created last pass and not
	// seen yet is created again and refused as already there, one deleted
	// last pass and still seen is deleted again and found gone, and one
	// that has finished counts as running for one more pass.
	jobs, err := jobsByName(ctx, uc.Client)
	if err != nil {
		return false, "", fmt.Errorf("listing preflight jobs: %w", err)
	}
	pending := 0
	var finished []*batchv1.Job
	for i := range nodes {
		node := &nodes[i]
		job, found := jobs[preflightJobName(node.Name, uc.TargetVersion)]
		if !found {
			sums, sumErr := pinnedSumsFor(uc.TargetVersion, *node)
			if sumErr != nil {
				// The upgrade itself would refuse this node for the same
				// reason, so it is a preflight failure, not an error to retry.
				return true, sumErr.Error(), nil //nolint:nilerr // a refusal is the verdict, not a retryable error
			}
			mode := "node"
			if node.Name == applyNode {
				mode = "apply"
			}
			// Read for every group, not only the control plane's: a cluster
			// without it was not set up with kubeadm, and kubeadm cannot
			// upgrade its nodes. Nodes whose providerID the operator does
			// not recognise land here as Generic, so this is what stops an
			// upgrade of such a cluster before any node is touched.
			if !configRead {
				cfg, refusal, cfgErr := clusterConfiguration(ctx, uc)
				if cfgErr != nil || refusal != "" {
					return refusal != "", refusal, cfgErr
				}
				clusterConfig, configRead = cfg, true
			}
			// Only a control-plane node pulls the target control-plane images.
			nodeConfig := ""
			if isControlPlane {
				nodeConfig = clusterConfig
			}
			newJob := buildPreflightJob(node.Name, uc.TargetVersion, mode, sums, nodeConfig)
			if owner != "" {
				newJob.Labels[groupUIDLabel] = owner
			}
			if createErr := uc.Client.Create(ctx, newJob); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
				return false, "", fmt.Errorf("creating preflight job for node %q: %w", node.Name, createErr)
			}
			pending++
			continue
		}
		if err := checkJobNode(job, node.Name); err != nil {
			return true, err.Error(), nil //nolint:nilerr // a refusal is the verdict, not a retryable error
		}

		// A preflight Job changes nothing but the images on its node, so one
		// made for another group can be deleted even while it runs, and this
		// group's created next pass.
		if owner != "" && job.Labels[groupUIDLabel] != owner {
			if err := deleteForeignPreflightJob(ctx, uc, job); err != nil {
				return false, "", err
			}
			pending++
			continue
		}
		if jobConditionState(job) == jobRunning {
			pending++
			continue
		}
		finished = append(finished, job)
	}
	if pending > 0 {
		return false, "", nil
	}

	var failures []string
	for _, job := range finished {
		if jobConditionState(job) == jobComplete {
			continue
		}
		keepFailedJob(ctx, uc, job.DeepCopy())
		detail := jobFailureDetail(ctx, uc.Client, job)
		if detail == "" {
			detail = fmt.Sprintf("preflight job %s failed", job.Name)
		}
		failures = append(failures, fmt.Sprintf("node %s: %s", jobNode(job), detail))
	}
	return true, strings.Join(failures, "; "), nil
}

// deleteForeignPreflightJob deletes job, a preflight Job another group
// made, if the Job of its name is still that one. One created since, as
// the cache's copy may be a moment old, is left for the next pass to look
// at.
func deleteForeignPreflightJob(ctx context.Context, uc provider.UpgradeContext, job *batchv1.Job) error {
	uid := job.UID
	err := uc.Client.Delete(ctx, job.DeepCopy(), client.Preconditions{UID: &uid},
		client.PropagationPolicy(metav1.DeletePropagationBackground))
	if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("deleting preflight job %s left by another upgrade: %w", job.Name, err)
	}
	return nil
}

// jobsByName returns the executor Jobs, by name, as the cache holds them
// (see SlimJob). They are the cache's own objects rather than copies, so
// that a pass over a 1,000-node group copies none of them: they are only
// read, and copied before anything that writes to one.
func jobsByName(ctx context.Context, c client.Reader) (map[string]*batchv1.Job, error) {
	var jobs batchv1.JobList
	if err := c.List(ctx, &jobs, client.InNamespace(ExecutorNamespace), client.UnsafeDisableDeepCopy); err != nil {
		return nil, err
	}
	byName := make(map[string]*batchv1.Job, len(jobs.Items))
	for i := range jobs.Items {
		byName[jobs.Items[i].Name] = &jobs.Items[i]
	}
	return byName, nil
}

// kubeadm keeps the cluster's ClusterConfiguration in this ConfigMap, and
// kubeadm upgrade reads it from there. The operator may read only this one
// ConfigMap (see config/executor/kubeadm_config_reader.yaml).
const (
	kubeadmConfigNamespace = "kube-system"
	kubeadmConfigName      = "kubeadm-config"
)

// clusterConfiguration returns the cluster's ClusterConfiguration, from
// which a control-plane node's preflight lists the target images to pull,
// and which kubeadm upgrade reads on every node.
// A refusal is a reason the upgrade cannot go ahead, which retrying will
// not change; an error is one that might.
func clusterConfiguration(ctx context.Context, uc provider.UpgradeContext) (config, refusal string, err error) {
	var cm corev1.ConfigMap
	err = uc.Reader().Get(ctx, client.ObjectKey{Namespace: kubeadmConfigNamespace, Name: kubeadmConfigName}, &cm)
	switch {
	case apierrors.IsNotFound(err):
		return "", fmt.Sprintf("%s/%s does not exist, so this cluster was not set up with kubeadm, and its "+
			"%s nodes cannot be upgraded in place: kubeadm upgrade reads the cluster configuration from it. "+
			"If these nodes are not what the provider says, set their provider-override annotation",
			kubeadmConfigNamespace, kubeadmConfigName, groupProvider(uc)), nil
	case apierrors.IsForbidden(err):
		return "", fmt.Sprintf("cannot read %s/%s, which kubeadm upgrade reads the cluster configuration from; "+
			"its Role and RoleBinding are installed by the Helm chart, or with config/executor: %v",
			kubeadmConfigNamespace, kubeadmConfigName, err), nil
	case err != nil:
		return "", "", fmt.Errorf("getting %s/%s: %w", kubeadmConfigNamespace, kubeadmConfigName, err)
	}
	config = cm.Data["ClusterConfiguration"]
	if strings.TrimSpace(config) == "" {
		return "", fmt.Sprintf("%s/%s has no ClusterConfiguration", kubeadmConfigNamespace, kubeadmConfigName), nil
	}
	return config, "", nil
}

// groupProvider names the provider the group's nodes were classified as.
func groupProvider(uc provider.UpgradeContext) string {
	if uc.Group == nil || uc.Group.Spec.Provider == "" {
		return string(upgradev1alpha1.ProviderKubeadm)
	}
	return string(uc.Group.Spec.Provider)
}

// nodesBelowTarget returns the named nodes, in order, whose kubelet is
// still below the target. Nodes already there are skipped by the upgrade
// too (see skipNodesAtTarget in the controller), and a node that no longer
// exists has nothing to check.
func nodesBelowTarget(ctx context.Context, uc provider.UpgradeContext, names []string) ([]corev1.Node, error) {
	nodes := make([]corev1.Node, 0, len(names))
	for _, name := range names {
		var node corev1.Node
		if err := uc.Client.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return nil, fmt.Errorf("getting node %q: %w", name, err)
		}
		// An unparsable version is checked anyway, as the upgrade would
		// try it.
		cmp, err := k8sutil.CompareVersions(node.Status.NodeInfo.KubeletVersion, uc.TargetVersion)
		if err == nil && cmp >= 0 {
			continue
		}
		nodes = append(nodes, node)
	}
	return nodes, nil
}

// BeginBatch creates one executor Job per node in the batch, doing the
// steps for the group's stage (see stepsFor). At most one node across the
// whole group's upgrade of this hop ever runs "kubeadm upgrade apply" -
// the first control-plane node, determined by checking whether any node
// has already completed this exact target version. The kubelet stage runs
// no kubeadm at all, so it never claims "apply".
func (a *Adapter) BeginBatch(ctx context.Context, uc provider.UpgradeContext, batch []corev1.Node) error {
	stage := stageOf(uc.Group)
	isControlPlane := uc.Group != nil && uc.Group.Spec.Role == upgradev1alpha1.RoleControlPlane
	applyAvailable := isControlPlane && stage != upgradev1alpha1.StageKubelet &&
		isFirstControlPlaneUpgrade(uc.Group, uc.TargetVersion)

	var errs []error
	for _, node := range batch {
		useApply := applyAvailable
		applyAvailable = false // at most one node claims "apply", even across a multi-node batch

		sums, err := pinnedSumsFor(uc.TargetVersion, node)
		if err != nil {
			errs = append(errs, err)
			continue
		}

		job := buildUpgradeJob(node.Name, uc.TargetVersion, stage, stepsFor(stage, useApply), sums)
		if owner := groupUID(uc.Group); owner != "" {
			job.Labels[groupUIDLabel] = owner
		}
		busy, err := executorBusy(ctx, uc, node.Name, job.Name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if busy != "" {
			// PollBatch finds no Job for the node and comes back here once
			// the other one has stopped (see replaceMissingJob).
			uc.Log.Info("Waiting for another executor Job on the node to stop before creating its upgrade Job",
				"job", job.Name, "running", busy, "node", node.Name)
			continue
		}
		if err := createOrClaimJob(ctx, uc, job); err != nil {
			errs = append(errs, fmt.Errorf("creating upgrade job for node %q: %w", node.Name, err))
		}
	}
	return errors.Join(errs...)
}

// createOrClaimJob creates job, or settles what to do with an existing Job
// of the same name:
//   - created by this group (an earlier pass): nothing to do.
//   - still running for another group, e.g. one deleted mid-upgrade: adopt
//     it. It is doing this same step on this node, and starting a second
//     kubeadm or package install on the host alongside it would be unsafe.
//   - finished for another group: its result says nothing about this
//     upgrade, so delete it and start a fresh one.
func createOrClaimJob(ctx context.Context, uc provider.UpgradeContext, job *batchv1.Job) error {
	err := uc.Client.Create(ctx, job)
	if err == nil || !apierrors.IsAlreadyExists(err) {
		return err
	}
	var existing batchv1.Job
	if err := uc.Reader().Get(ctx, client.ObjectKeyFromObject(job), &existing); err != nil {
		return fmt.Errorf("reading existing job %s: %w", job.Name, err)
	}
	if err := checkJobNode(&existing, jobNode(job)); err != nil {
		return err
	}
	owner := job.Labels[groupUIDLabel]
	if owner == "" || existing.Labels[groupUIDLabel] == owner {
		return nil
	}
	if jobConditionState(&existing) == jobRunning {
		uc.Log.Info(
			"Adopting running upgrade Job left by another upgrade",
			"job",
			existing.Name,
			"previousGroupUID",
			existing.Labels[groupUIDLabel],
		)
		patch := client.MergeFrom(existing.DeepCopy())
		if existing.Labels == nil {
			existing.Labels = map[string]string{}
		}
		existing.Labels[groupUIDLabel] = owner
		return uc.Client.Patch(ctx, &existing, patch)
	}
	uc.Log.Info(
		"Replacing finished upgrade Job left by another upgrade",
		"job",
		existing.Name,
		"previousGroupUID",
		existing.Labels[groupUIDLabel],
	)
	uid := existing.UID
	if err := uc.Client.Delete(ctx, &existing,
		client.Preconditions{UID: &uid},
		client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting finished job %s left by another upgrade: %w", existing.Name, err)
	}
	return uc.Client.Create(ctx, job)
}

// Abandon deletes the group's executor Jobs that can no longer do useful
// work for it: finished ones, and ones whose node is NotReady or gone. A
// Job on a dead node would otherwise rerun the upgrade when the node
// returns, on a node the deleted group has already uncordoned and no one
// is watching. A Job still running on a Ready node is left to finish,
// since killing kubeadm or a package install halfway can leave the host
// broken; an upgrade created again for the node adopts it. Its node is
// returned in running.
func (a *Adapter) Abandon(ctx context.Context, uc provider.UpgradeContext) (running []string, err error) {
	owner := groupUID(uc.Group)
	if owner == "" {
		return nil, nil
	}
	var jobs batchv1.JobList
	if err := uc.Client.List(ctx, &jobs,
		client.InNamespace(ExecutorNamespace), client.MatchingLabels{groupUIDLabel: owner}); err != nil {
		return nil, fmt.Errorf("listing executor jobs of the deleted group: %w", err)
	}
	for i := range jobs.Items {
		job := &jobs.Items[i]
		// Preflight, etcd health check and etcd snapshot Jobs change
		// nothing that stopping one halfway would break (see
		// readOnlyJob). Left running, one keeps working for an upgrade
		// that no longer exists.
		if !readOnlyJob(job) && jobConditionState(job) == jobRunning {
			var node corev1.Node
			err := uc.Client.Get(ctx, client.ObjectKey{Name: jobNode(job)}, &node)
			if err != nil && !apierrors.IsNotFound(err) {
				return nil, fmt.Errorf("getting node of job %s: %w", job.Name, err)
			}
			if err == nil && k8sutil.IsNodeReady(&node) {
				uc.Log.Info("Leaving upgrade Job running on a Ready node to finish", "job", job.Name, "node", node.Name)
				running = append(running, node.Name)
				continue
			}
		}
		if err := uc.Client.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil &&
			!apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("deleting executor job %s: %w", job.Name, err)
		}
		uc.Log.Info("Deleted executor Job of the deleted group", "job", job.Name)
	}
	return running, nil
}

// foreignUpgradeRunning returns a running upgrade Job on one of the group's
// nodes that another NodeGroupUpgrade started, and its node. Deleting a
// group leaves its upgrade Job running on a live node (see Abandon), and
// the group recreated in its place starts again from its first node. A
// batch dispatched meanwhile would upgrade a second control-plane node
// while that one's etcd member may be restarting, or more workers than
// maxUnavailable allows.
func foreignUpgradeRunning(ctx context.Context, uc provider.UpgradeContext) (job, node string, err error) {
	if uc.Group == nil {
		return "", "", nil
	}
	var jobs batchv1.JobList
	if err := uc.Client.List(ctx, &jobs, client.InNamespace(ExecutorNamespace)); err != nil {
		return "", "", fmt.Errorf("listing executor jobs: %w", err)
	}
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if readOnlyJob(j) || jobConditionState(j) != jobRunning || j.Labels[groupUIDLabel] == groupUID(uc.Group) {
			continue
		}
		if n := jobNode(j); slices.Contains(uc.Group.Spec.Nodes, n) {
			return j.Name, n, nil
		}
	}
	return "", "", nil
}

// readOnlyJob reports whether job is a preflight, etcd health check or
// etcd snapshot Job, told apart by its container: their names are hashes,
// and their labels hold only a shortened form of a long node name. None
// changes the node's Kubernetes: a snapshot cut off halfway leaves only an
// unfinished file, which the next snapshot on the node removes.
func readOnlyJob(job *batchv1.Job) bool {
	return slices.ContainsFunc(job.Spec.Template.Spec.Containers, func(c corev1.Container) bool {
		return c.Name == preflightContainer || c.Name == etcdctlCheckContainer || c.Name == etcdSnapshotVerifyContainer
	})
}

func groupUID(group *upgradev1alpha1.NodeGroupUpgrade) string {
	if group == nil {
		return ""
	}
	return string(group.UID)
}

// pinnedSumsFor resolves the pinned kubeadm/kubelet checksums for the
// target version on the given node's architecture. A version missing from
// the table is a hard error - the caller must not create a Job that would
// then fetch something it cannot authenticate - unless AllowUnpinnedChecksums
// is set, in which case empty values flow through and the script falls
// back to a fetch-alongside checksum.
func pinnedSumsFor(targetVersion string, node corev1.Node) (pinnedChecksums, error) {
	set, err := checksums.LookupKube(targetVersion, node.Status.NodeInfo.Architecture)
	if err != nil {
		if AllowUnpinnedChecksums {
			return pinnedChecksums{}, nil
		}
		return pinnedChecksums{}, fmt.Errorf("refusing to upgrade node %q: %w", node.Name, err)
	}
	return pinnedChecksums{
		kubeadm: set.Kubeadm, kubeadmDeb: set.KubeadmDeb,
		kubelet: set.Kubelet, kubeletDeb: set.KubeletDeb,
		kubectl: set.Kubectl, kubectlDeb: set.KubectlDeb,
	}, nil
}

func stageOf(group *upgradev1alpha1.NodeGroupUpgrade) upgradev1alpha1.UpgradeStage {
	if group == nil {
		return ""
	}
	return group.Status.Stage
}

// isFirstControlPlaneUpgrade reports whether no node of the group has had
// its components upgraded to targetVersion yet, so the next one runs
// "kubeadm upgrade apply". Only a node the group upgraded counts, Upgraded
// or Ready: one passed over as already at the target, or deferred to a
// later pass, says nothing about whether apply has run. Running apply
// again at the version the cluster already runs is safe; skipping it
// leaves every node's "upgrade node" with nothing to upgrade to.
func isFirstControlPlaneUpgrade(group *upgradev1alpha1.NodeGroupUpgrade, targetVersion string) bool {
	for _, np := range group.Status.NodeProgress {
		upgraded := np.Phase == "Upgraded" || np.Phase == "Ready"
		if upgraded && np.ToVersion == targetVersion && np.CompletedAt != nil {
			return false
		}
	}
	return true
}

// PollBatch looks up each node's executor Job, read from the API server
// rather than the cache so a Job BeginBatch just created or replaced is
// seen as it is now, and maps its condition to a NodeResult. A Job that
// has disappeared is created again (see replaceMissingJob).
func (a *Adapter) PollBatch(
	ctx context.Context,
	uc provider.UpgradeContext,
	batch []corev1.Node,
) ([]provider.NodeResult, error) {
	results := make([]provider.NodeResult, 0, len(batch))
	for _, node := range batch {
		var job batchv1.Job
		key := client.ObjectKey{
			Namespace: ExecutorNamespace,
			Name:      jobNameFor(node.Name, uc.TargetVersion, stageOf(uc.Group)),
		}
		if err := uc.Reader().Get(ctx, key, &job); err != nil {
			if apierrors.IsNotFound(err) {
				result, err := a.replaceMissingJob(ctx, uc, batch, node, key.Name)
				if err != nil {
					return nil, err
				}
				results = append(results, result)
				continue
			}
			return nil, fmt.Errorf("getting upgrade job for node %q: %w", node.Name, err)
		}
		if err := checkJobNode(&job, node.Name); err != nil {
			results = append(results, provider.NodeResult{NodeName: node.Name, Phase: provider.NodePhaseFailed, Error: err})
			continue
		}
		// BeginBatch always leaves this group owning the Job, so a Job
		// owned by another group means something replaced it since.
		// Unlabelled Jobs predate ownership labels and are accepted.
		if owner, ok := job.Labels[groupUIDLabel]; ok && groupUID(uc.Group) != "" && owner != groupUID(uc.Group) {
			results = append(results, provider.NodeResult{
				NodeName: node.Name,
				Phase:    provider.NodePhaseFailed,
				Error: fmt.Errorf(
					"upgrade job %s for node %q belongs to another upgrade (group UID %s)",
					job.Name,
					node.Name,
					owner,
				),
			})
			continue
		}
		result := jobResult(node.Name, &job)
		if result.Phase == provider.NodePhaseInProgress {
			now := a.now()
			pods := a.releaseStrandedPods(ctx, uc, &job, &node, now)
			if msg := a.imagePullFailure(pods, now); msg != "" {
				result = provider.NodeResult{
					NodeName: node.Name,
					Phase:    provider.NodePhaseFailed,
					Error:    fmt.Errorf("upgrade job for node %q cannot start: %s", node.Name, msg),
				}
			}
		}
		if result.Phase == provider.NodePhaseFailed {
			if jobConditionState(&job) == jobFailed {
				keepFailedJob(ctx, uc, &job)
			}
			if detail := jobFailureDetail(ctx, uc.Client, &job); detail != "" {
				result.Error = fmt.Errorf("%w: %s", result.Error, detail)
			}
		}
		results = append(results, result)
	}
	return results, nil
}

// missingJobWindow bounds how long after a node's upgrade started its Job
// is still created again when it disappears. Past it the node fails, so
// something that keeps deleting the Job cannot keep the upgrade looping. It
// is twice one pod's deadline, so a Job lost near the end of a long but
// healthy run is still replaced.
const missingJobWindow = 2 * upgradeJobDeadline

// replaceMissingJob handles a node whose executor Job has disappeared
// mid-upgrade: deleted by hand or by a cleanup tool, or removed by its TTL
// after the operator missed its completion. Every step of the upgrade
// script skips work already done, so running it again is safe, and the
// Job is created again by repeating BeginBatch for the batch, which gives
// it the same steps (including which node runs "kubeadm upgrade apply")
// and leaves the batch's other Jobs alone. That waits until no pod of the
// old Job is still running, since a Job deleted without its pods leaves
// them running, and two kubeadm or dpkg runs on one host at once can break
// it.
func (a *Adapter) replaceMissingJob(
	ctx context.Context,
	uc provider.UpgradeContext,
	batch []corev1.Node,
	node corev1.Node,
	jobName string,
) (provider.NodeResult, error) {
	inProgress := provider.NodeResult{NodeName: node.Name, Phase: provider.NodePhaseInProgress}
	if started := nodeStartedAt(uc.Group, node.Name); started != nil &&
		a.seen.Since("missing-job/"+string(uc.Group.UID)+"/"+node.Name, started.Time, a.now()) > missingJobWindow {
		return provider.NodeResult{
			NodeName: node.Name,
			Phase:    provider.NodePhaseFailed,
			Error: fmt.Errorf("upgrade job for node %q not found, and the node started upgrading over %s ago",
				node.Name, missingJobWindow),
		}, nil
	}

	busy, err := executorBusy(ctx, uc, node.Name, "")
	if err != nil {
		return provider.NodeResult{}, err
	}
	if busy != "" {
		uc.Log.Info("Waiting for an executor Job on the node to stop before creating its upgrade Job again",
			"job", jobName, "running", busy, "node", node.Name)
		return inProgress, nil
	}

	uc.Log.Info("Creating missing upgrade Job again", "job", jobName, "node", node.Name)
	if err := a.BeginBatch(ctx, uc, batch); err != nil {
		return provider.NodeResult{}, fmt.Errorf("creating missing upgrade job %s again: %w", jobName, err)
	}
	return inProgress, nil
}

// executorBusy names an executor Job other than except that has not
// finished on nodeName, or a pod of one still running there, or returns
// "". Both are found by node rather than by Job name: a Job deleted
// without its pods leaves them running, a Job just created may have no
// pod yet, and a manager of another version, as when the operator is
// upgraded mid-upgrade, may name the same step's Job differently. In each
// case a second kubeadm or package install must not start beside it. Both
// are read from the API server, not the cache, so a Job the manager
// before this one created moments ago is seen.
func executorBusy(ctx context.Context, uc provider.UpgradeContext, nodeName, except string) (string, error) {
	onNode := client.MatchingLabels{nodeNameLabel: sanitizeLabelValue(nodeName)}
	var jobs batchv1.JobList
	if err := uc.Reader().List(ctx, &jobs, client.InNamespace(ExecutorNamespace), onNode); err != nil {
		return "", fmt.Errorf("listing executor jobs on node %q: %w", nodeName, err)
	}
	for i := range jobs.Items {
		job := &jobs.Items[i]
		if job.Name != except && jobConditionState(job) == jobRunning {
			return "job " + job.Name, nil
		}
	}
	var pods corev1.PodList
	if err := uc.Reader().List(ctx, &pods, client.InNamespace(ExecutorNamespace), onNode); err != nil {
		return "", fmt.Errorf("listing executor pods on node %q: %w", nodeName, err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if except != "" && pod.Labels[batchv1.JobNameLabel] == except {
			continue
		}
		if pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed && !containerLost(pod) {
			return "pod " + pod.Name, nil
		}
	}
	return "", nil
}

func nodeStartedAt(group *upgradev1alpha1.NodeGroupUpgrade, nodeName string) *metav1.Time {
	if group == nil {
		return nil
	}
	for _, np := range group.Status.NodeProgress {
		if np.Name == nodeName {
			return np.StartedAt
		}
	}
	return nil
}

// strandedPodGrace is how long a Job pod may be seen unstarted after its
// node became Ready again before it counts as stranded. A healthy pod on a
// Ready node with its image already present starts within seconds.
const strandedPodGrace = 2 * time.Minute

// releaseStrandedPods deletes Job pods stranded by a node restart, so the
// Job controller replaces them (within the Job's backoffLimit) and the
// upgrade runs again. When a node reboots while an upgrade pod is running,
// the pod's container dies with it, and on return the kubelet can leave a
// restartPolicy Never pod Pending indefinitely, never restarting or
// failing it. The Job then stays active until activeDeadlineSeconds and
// the node fails, although rerunning the idempotent upgrade would have
// succeeded. Best-effort: errors leave the Job to its deadline. Returns
// the Job's pods as listed, for further checks.
func (a *Adapter) releaseStrandedPods(
	ctx context.Context,
	uc provider.UpgradeContext,
	job *batchv1.Job,
	node *corev1.Node,
	now time.Time,
) []corev1.Pod {
	var pods corev1.PodList
	if err := uc.Client.List(ctx, &pods,
		client.InNamespace(job.Namespace), client.MatchingLabels{jobNameLabel: job.Name}); err != nil {
		return nil
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !a.strandedByNodeRestart(pod, node, now) {
			continue
		}
		uc.Log.Info("Deleting upgrade pod stranded by a node restart so the Job retries it",
			"pod", pod.Name, "node", node.Name, "containerLost", containerLost(pod))
		_ = uc.Client.Delete(ctx, pod)
	}
	return pods.Items
}

// imagePullGrace is how long an executor pod may be seen failing to pull
// its image before its node fails. The kubelet keeps retrying a failed pull, so a
// registry blip clears up within it; past it the image is most likely
// missing, misnamed or unreachable, which would otherwise fail the node
// only once every pod of the Job has run out its activeDeadlineSeconds
// (see upgradeJobDeadline), over an hour later and without saying why.
const imagePullGrace = 5 * time.Minute

// imagePullFailure describes the first of pods that has been seen unable
// to pull its image for longer than imagePullGrace, or returns "".
func (a *Adapter) imagePullFailure(pods []corev1.Pod, now time.Time) string {
	for i := range pods {
		pod := &pods[i]
		key := "image-pull/" + string(pod.UID)
		cs := pullFailing(pod)
		if pod.DeletionTimestamp != nil || cs == nil {
			a.seen.Clear(key)
			continue
		}
		if a.seen.SeenFor(key, now) < imagePullGrace {
			continue
		}
		return fmt.Sprintf("executor image %s could not be pulled for over %s (%s: %s)",
			cs.Image, imagePullGrace, cs.State.Waiting.Reason, cs.State.Waiting.Message)
	}
	return ""
}

// pullFailing returns the status of a container of pod that is waiting on
// a failed image pull, or nil.
func pullFailing(pod *corev1.Pod) *corev1.ContainerStatus {
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if w := cs.State.Waiting; w != nil {
			switch w.Reason {
			case "ErrImagePull", "ImagePullBackOff", "InvalidImageName":
				return cs
			}
		}
	}
	return nil
}

// strandedByNodeRestart reports whether pod can no longer run because its
// node restarted under it: either the kubelet has recorded its container as
// lost (see containerLost), or the pod started before node last became
// Ready, still has no running or finished container, and has been seen
// that way for strandedPodGrace. A reboot quick enough that the node never
// went NotReady leaves only the first sign.
func (a *Adapter) strandedByNodeRestart(pod *corev1.Pod, node *corev1.Node, now time.Time) bool {
	if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return false
	}
	if containerLost(pod) {
		return true
	}
	key := "stranded/" + string(pod.UID)
	if !unstartedSinceNodeReturned(pod, node) {
		a.seen.Clear(key)
		return false
	}
	return a.seen.SeenFor(key, now) > strandedPodGrace
}

// unstartedSinceNodeReturned reports whether pod is Pending with no running
// or finished container, and started before node last became Ready. Both
// times compared are the node kubelet's own.
func unstartedSinceNodeReturned(pod *corev1.Pod, node *corev1.Node) bool {
	if pod.Status.Phase != corev1.PodPending || pod.Status.StartTime == nil {
		return false
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Running != nil || cs.State.Terminated != nil {
			return false
		}
	}
	var readySince time.Time
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady && cond.Status == corev1.ConditionTrue {
			readySince = cond.LastTransitionTime.Time
		}
	}
	return !readySince.IsZero() && readySince.After(pod.Status.StartTime.Time)
}

// containerLost reports whether the kubelet has recorded pod's container as
// lost, which it does when the container disappeared from under it, as
// after a node reboot. A restartPolicy Never pod never runs that container
// again, so the pod would otherwise sit until activeDeadlineSeconds.
func containerLost(pod *corev1.Pod) bool {
	for _, cs := range pod.Status.ContainerStatuses {
		if t := cs.State.Terminated; t != nil && t.Reason == "ContainerStatusUnknown" {
			return true
		}
	}
	return false
}

// jobFailureDetail returns the line of a failed Job's output that best
// explains the failure, taken from its most recently terminated pod's
// termination message. Without it the group's status says only that the
// Job hit its backoff limit, and the actual cause (a kubeadm preflight
// refusal, a checksum mismatch) is only in pod logs that may already be
// gone. A pod whose container never started, as when its image is not on
// the node, is described by why it is waiting instead. Best-effort: an
// empty string means nothing useful was found.
func jobFailureDetail(ctx context.Context, c client.Client, job *batchv1.Job) string {
	var pods corev1.PodList
	if err := c.List(ctx, &pods,
		client.InNamespace(job.Namespace), client.MatchingLabels{jobNameLabel: job.Name}); err != nil {
		return ""
	}
	var latest *corev1.ContainerStateTerminated
	waiting := ""
	for i := range pods.Items {
		statuses := append(slices.Clone(pods.Items[i].Status.InitContainerStatuses),
			pods.Items[i].Status.ContainerStatuses...)
		for _, cs := range statuses {
			if w := cs.State.Waiting; w != nil && w.Reason != "" && w.Reason != "ContainerCreating" {
				waiting = strings.TrimSuffix(w.Reason+": "+w.Message, ": ")
			}
			t := cs.State.Terminated
			if t == nil || t.ExitCode == 0 || t.Message == "" {
				continue
			}
			if latest == nil || t.FinishedAt.After(latest.FinishedAt.Time) {
				latest = t
			}
		}
	}
	if latest == nil {
		return waiting
	}
	return explainingLine(latest.Message)
}

// keepFailedJob takes the TTL off a failed Job, so it and its pod's log
// stay until the upgrade is deleted, which removes them (see Abandon). The
// status keeps only one line of why it failed, and a failure found 10
// minutes after the fact would otherwise have nothing more to read. Jobs
// that succeed keep their TTL. A failed patch only costs the Job's
// longer life, so it is logged, not returned.
func keepFailedJob(ctx context.Context, uc provider.UpgradeContext, job *batchv1.Job) {
	if job.Spec.TTLSecondsAfterFinished == nil {
		return
	}
	patch := client.MergeFrom(job.DeepCopy())
	job.Spec.TTLSecondsAfterFinished = nil
	if err := uc.Client.Patch(ctx, job, patch); err != nil && !apierrors.IsNotFound(err) {
		uc.Log.Error(err, "Failed to keep failed executor Job", "job", job.Name)
	}
}

// explainingLine picks the line of a failed Job's output that says why it
// failed: kubeadm's [ERROR ...] preflight lines, joined, when there are
// any; otherwise its FATAL line, or etcdctl's line naming an unhealthy
// member; otherwise the last line, which is where
// the executor script and most tools report why they stopped. kubeadm
// follows the real error with hints about ignoring preflight errors or
// getting a stack trace, so the last line alone would hide it. A carriage
// return ends a line too: a progress meter, such as curl's, redraws its
// line with one, and in a status message it would garble kubectl's output.
func explainingLine(output string) string {
	var errs []string
	fatal, last := "", ""
	for line := range strings.FieldsFuncSeq(output, func(r rune) bool { return r == '\n' || r == '\r' }) {
		line = strings.TrimSpace(line)
		switch {
		case line == "" || isKubeadmHint(line):
		case strings.HasPrefix(line, "[ERROR"):
			errs = append(errs, line)
		// etcdctl names the member and why it is unhealthy on one line, and
		// ends with a bare "Error: unhealthy cluster".
		case strings.Contains(line, "FATAL") || strings.Contains(line, " is unhealthy: "):
			fatal = line
		default:
			last = line
		}
	}
	pick := last
	switch {
	case len(errs) > 0:
		pick = strings.Join(errs, "; ")
	case fatal != "":
		pick = fatal
	}
	return shorten(pick, 300)
}

// isKubeadmHint reports whether a line is advice kubeadm prints after an
// error rather than the error itself.
func isKubeadmHint(line string) bool {
	return strings.HasPrefix(line, "To see the stack trace") ||
		strings.Contains(line, "--ignore-preflight-errors")
}

func jobResult(nodeName string, job *batchv1.Job) provider.NodeResult {
	for _, cond := range job.Status.Conditions {
		if cond.Status != corev1.ConditionTrue {
			continue
		}
		switch cond.Type {
		case batchv1.JobComplete:
			return provider.NodeResult{
				NodeName: nodeName,
				Phase:    provider.NodePhaseUpgraded,
			}
		case batchv1.JobFailed:
			msg := cond.Message
			// The only pod failure policy on an upgrade Job is for
			// kubeadmRolledBackExit; the Job controller's own message
			// names just the exit code and rule.
			if cond.Reason == batchv1.JobReasonPodFailurePolicy {
				msg = "kubeadm put back the static Pod manifests it had replaced, so the Job was not retried"
			}
			return provider.NodeResult{
				NodeName: nodeName,
				Phase:    provider.NodePhaseFailed,
				Error:    fmt.Errorf("upgrade job for node %q failed: %s", nodeName, msg),
			}
		default:
			// Suspended, FailureTarget and SuccessCriteriaMet come before the
			// terminal Complete or Failed condition; keep waiting for it.
		}
	}
	return provider.NodeResult{
		NodeName: nodeName,
		Phase:    provider.NodePhaseInProgress,
	}
}

// Verify re-checks control-plane health after a batch completes, on top of
// the generic node-ready/version checks the NodeGroupUpgrade controller
// already performs via pkg/k8sutil. After the components stage, the
// kubelet still runs the old version, so the controller's version check
// says nothing; instead each batch node's own API server must be ready
// and serving the target version.
func (a *Adapter) Verify(ctx context.Context, uc provider.UpgradeContext) (bool, string, error) {
	health, err := k8sutil.CheckControlPlaneHealth(ctx, uc.Client)
	if err != nil {
		return false, "", err
	}
	if !health.Healthy {
		return false, health.Reason, nil
	}
	if stageOf(uc.Group) != upgradev1alpha1.StageControlPlaneComponents {
		return true, "", nil
	}

	if uc.RestConfig == nil {
		return false, "", fmt.Errorf(
			"cannot verify the upgraded API servers: no RestConfig configured for the kubeadm adapter",
		)
	}
	var batch []corev1.Node
	for _, name := range activeBatchNames(uc.Group) {
		var node corev1.Node
		if err := uc.Client.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			return false, "", fmt.Errorf("getting node %q: %w", name, err)
		}
		batch = append(batch, node)
	}
	return k8sutil.CheckAPIServersAtVersion(ctx, uc.RestConfig, uc.Reader(), batch, uc.TargetVersion)
}

// The add-ons `kubeadm upgrade apply` updates to the target version, by
// the names kubeadm gives them. A cluster that runs either of its own
// accord, or not at all, has no such object, and nothing to wait for.
const (
	kubeProxyDaemonSet = "kube-proxy"
	coreDNSDeployment  = "coredns"
)

// Postcheck confirms, once a hop has upgraded every group, what the
// control-plane upgrade changed beyond each node: the API server on every
// control-plane node is ready and serves the target, every one of them
// reaches etcd, and the kube-proxy and CoreDNS add-ons `kubeadm upgrade
// apply` updates have rolled out. Each batch is checked as it finishes,
// but a node checked early can fail later, and the add-ons roll out in the
// background after the first node. A worker group changes nothing beyond
// its nodes.
func (a *Adapter) Postcheck(ctx context.Context, uc provider.UpgradeContext) (bool, string, error) {
	if uc.Group == nil || uc.Group.Spec.Role != upgradev1alpha1.RoleControlPlane {
		return true, "", nil
	}
	if uc.RestConfig == nil {
		return false, "", fmt.Errorf(
			"cannot check the upgraded control plane: no RestConfig configured for the kubeadm adapter",
		)
	}
	reader := uc.Reader()
	var nodes []corev1.Node
	for _, name := range uc.Group.Spec.Nodes {
		var node corev1.Node
		if err := uc.Client.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return false, "", fmt.Errorf("getting node %q: %w", name, err)
		}
		nodes = append(nodes, node)
	}

	ok, reason, err := k8sutil.CheckAPIServersAtVersion(ctx, uc.RestConfig, reader, nodes, uc.TargetVersion)
	if err != nil || !ok {
		return false, reason, err
	}
	etcd, err := k8sutil.CheckEtcdQuorumViaAPIServers(ctx, uc.RestConfig, reader, nodes)
	if err != nil {
		return false, "", err
	}
	for i := range nodes {
		if !slices.Contains(etcd.HealthyNodes, nodes[i].Name) {
			return false, fmt.Sprintf("the API server on node %s does not report etcd healthy", nodes[i].Name), nil
		}
	}
	return addOnsRolledOut(ctx, uc.Client)
}

// addOnsRolledOut reports whether the add-ons `kubeadm upgrade apply`
// updates have rolled out.
func addOnsRolledOut(ctx context.Context, c client.Client) (bool, string, error) {
	var ds appsv1.DaemonSet
	err := c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceSystem, Name: kubeProxyDaemonSet}, &ds)
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return false, "", fmt.Errorf("getting DaemonSet %s/%s: %w", metav1.NamespaceSystem, kubeProxyDaemonSet, err)
	default:
		notReady, err := countNotReadyNodes(ctx, c)
		if err != nil {
			return false, "", err
		}
		if ok, reason := k8sutil.DaemonSetRolledOut(&ds, notReady); !ok {
			return false, reason, nil
		}
	}

	var deploy appsv1.Deployment
	err = c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceSystem, Name: coreDNSDeployment}, &deploy)
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return false, "", fmt.Errorf("getting Deployment %s/%s: %w", metav1.NamespaceSystem, coreDNSDeployment, err)
	default:
		if ok, reason := k8sutil.DeploymentRolledOut(&deploy); !ok {
			return false, reason, nil
		}
	}
	return true, "", nil
}

// countNotReadyNodes counts the cluster's nodes that are not Ready. It
// only reads them, so it lists them from the cache without copying every
// Node in the cluster on each check.
func countNotReadyNodes(ctx context.Context, c client.Client) (int32, error) {
	var nodes corev1.NodeList
	if err := c.List(ctx, &nodes, client.UnsafeDisableDeepCopy); err != nil {
		return 0, fmt.Errorf("listing nodes: %w", err)
	}
	var n int32
	for i := range nodes.Items {
		if !k8sutil.IsNodeReady(&nodes.Items[i]) {
			n++
		}
	}
	return n, nil
}

// activeBatchNames names the nodes of the group's current batch: started
// and not yet completed.
func activeBatchNames(group *upgradev1alpha1.NodeGroupUpgrade) []string {
	if group == nil {
		return nil
	}
	var names []string
	for _, np := range group.Status.NodeProgress {
		if np.StartedAt != nil && np.CompletedAt == nil {
			names = append(names, np.Name)
		}
	}
	return names
}
