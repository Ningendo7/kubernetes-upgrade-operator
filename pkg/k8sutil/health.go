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

package k8sutil

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// ControlPlaneLabelKey is the current well-known node label marking control-plane nodes.
	ControlPlaneLabelKey = "node-role.kubernetes.io/control-plane"
	// legacyControlPlaneLabelKey was used by older kubeadm versions; some
	// clusters still carry it instead of (or alongside) ControlPlaneLabelKey.
	LegacyControlPlaneLabelKey = "node-role.kubernetes.io/master"
)

// EtcdQuorumStatus is a point-in-time check of etcd's health as reported
// by each control-plane node's own apiserver.
type EtcdQuorumStatus struct {
	Healthy        bool
	TotalMembers   int
	HealthyMembers int
	// HealthyNodes names the control-plane nodes whose member reported
	// healthy, so ToleratesLosing can tell which members a batch would
	// take down.
	HealthyNodes []string
	// OtherMembers names the voting etcd members that no healthy
	// control-plane node runs and that are not named after one, such as a
	// member left behind by a removed node. They count toward
	// TotalMembers.
	OtherMembers []string
	Reason       string
}

// OtherMembersNote says which members EtcdQuorumStatus.OtherMembers names,
// and what to do about one that no longer exists.
func OtherMembersNote(others []string) string {
	return fmt.Sprintf("etcd also counts members no healthy control-plane node runs: %s. "+
		"Remove one that no longer exists with etcdctl member remove", strings.Join(others, ", "))
}

// ToleratesLosing reports whether etcd keeps its quorum while the members
// on nodes are down. Upgrading a control-plane node restarts its member,
// and a member that is already unhealthy cannot vote either, so the
// healthy members outside nodes must still be a majority of all members.
// A plain majority check is not enough: with one of three members already
// down, 2/3 passes, and upgrading either healthy node then leaves 1/3.
// Upgrading the unhealthy node itself is allowed, since that takes no vote
// away.
//
// With one or two members, quorum is every member, so restarting any of
// them loses it whatever the batch, and requiring quorum would mean such a
// cluster can never be upgraded. kubeadm upgrades it anyway, with writes
// paused while the member restarts. That is allowed here when every member
// is healthy and the batch restarts only one: the pause is then the
// shortest the topology permits.
func (s EtcdQuorumStatus) ToleratesLosing(nodes []string) (bool, string) {
	if s.TotalMembers == 0 {
		return true, ""
	}
	disrupted := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		disrupted[n] = true
	}
	remaining := 0
	for _, n := range s.HealthyNodes {
		if !disrupted[n] {
			remaining++
		}
	}
	quorum := s.TotalMembers/2 + 1
	if remaining >= quorum {
		return true, ""
	}
	if s.CannotKeepQuorum() && len(s.HealthyNodes) == s.TotalMembers && len(s.HealthyNodes)-remaining == 1 {
		return true, ""
	}
	healthy := append([]string(nil), s.HealthyNodes...)
	slices.Sort(healthy)
	why := fmt.Sprintf(
		"upgrading %v would leave %d/%d etcd members healthy (healthy now: %v), need at least %d to keep quorum",
		nodes,
		remaining,
		s.TotalMembers,
		healthy,
		quorum,
	)
	if len(s.OtherMembers) > 0 {
		why += "; " + OtherMembersNote(s.OtherMembers)
	}
	return false, why
}

// CannotKeepQuorum reports whether restarting any single member loses
// quorum, which is true of every etcd cluster with fewer than three members.
func (s EtcdQuorumStatus) CannotKeepQuorum() bool {
	return s.TotalMembers > 0 && s.TotalMembers < 3
}

// CheckEtcdQuorumViaAPIServers queries each control-plane node's own
// apiserver /healthz/etcd endpoint directly - by IP, bypassing any load
// balancer or Service, so each replica's own view is checked individually
// - and reports whether a majority report etcd healthy. This is a real
// signal (the apiserver's own etcd client), not an inference from
// unrelated Node conditions - but it's still a proxy for genuine
// cross-member quorum: it reflects "does this apiserver's local etcd
// connection look healthy," not a raft-level view of the whole etcd
// cluster (see docs/architecture.md for how it and the etcdctl check
// complement each other).
func CheckEtcdQuorumViaAPIServers(
	ctx context.Context,
	cfg *rest.Config,
	c client.Reader,
	nodes []corev1.Node,
) (EtcdQuorumStatus, error) {
	transport, err := rest.TransportFor(cfg)
	if err != nil {
		return EtcdQuorumStatus{}, fmt.Errorf("building transport for control-plane health checks: %w", err)
	}
	httpClient := &http.Client{
		Transport: transport,
		Timeout:   5 * time.Second,
	}

	hostPorts, err := apiServerHostPorts(ctx, c, nodes)
	if err != nil {
		return EtcdQuorumStatus{}, err
	}
	// A node without an address still counts as a member: there is no
	// evidence its etcd is healthy, so it must count against quorum.
	endpoints := make(map[string]string, len(hostPorts))
	for name, hostPort := range hostPorts {
		endpoints[name] = ""
		if hostPort != "" {
			endpoints[name] = "https://" + hostPort + "/healthz/etcd"
		}
	}
	return checkEtcdHealthzEndpoints(ctx, httpClient, endpoints), nil
}

// checkEtcdHealthzEndpoints is the directly-testable core: given a set of
// /healthz/etcd URLs and an http.Client already configured with whatever
// TLS/auth it needs, report whether a majority respond 200 OK. endpoints
// maps each node to its URL; an empty URL counts as unhealthy.
func checkEtcdHealthzEndpoints(
	ctx context.Context,
	httpClient *http.Client,
	endpoints map[string]string,
) EtcdQuorumStatus {
	if len(endpoints) == 0 {
		return EtcdQuorumStatus{
			Healthy: true,
			Reason:  "no control-plane apiservers to check",
		}
	}

	var healthyNodes []string
	for node, url := range endpoints {
		if url == "" {
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			continue
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			continue
		}
		ok := resp.StatusCode == http.StatusOK
		_ = resp.Body.Close()
		if ok {
			healthyNodes = append(healthyNodes, node)
		}
	}
	slices.Sort(healthyNodes)

	total := len(endpoints)
	healthy := len(healthyNodes)
	quorum := total/2 + 1
	status := EtcdQuorumStatus{
		TotalMembers:   total,
		HealthyMembers: healthy,
		HealthyNodes:   healthyNodes,
	}
	if healthy >= quorum {
		status.Healthy = true
		return status
	}
	status.Reason = fmt.Sprintf(
		"only %d/%d control-plane apiservers report etcd healthy, need at least %d",
		healthy,
		total,
		quorum,
	)
	return status
}

// CheckAPIServersAtVersion asks each given control-plane node's own API
// server - by IP, bypassing any load balancer - whether it is ready and
// serving targetVersion or newer. ok is false (with a reason) until every
// one is.
// Unlike node or mirror-pod status, this reads the answer from the
// running process itself, so it cannot report a version the API server
// has not actually started serving.
func CheckAPIServersAtVersion(
	ctx context.Context,
	cfg *rest.Config,
	c client.Reader,
	nodes []corev1.Node,
	targetVersion string,
) (bool, string, error) {
	transport, err := rest.TransportFor(cfg)
	if err != nil {
		return false, "", fmt.Errorf("building transport for API server version checks: %w", err)
	}
	httpClient := &http.Client{Transport: transport, Timeout: 5 * time.Second}

	hostPorts, err := apiServerHostPorts(ctx, c, nodes)
	if err != nil {
		return false, "", err
	}
	endpoints := make(map[string]string, len(hostPorts))
	for i := range nodes {
		hostPort := hostPorts[nodes[i].Name]
		if hostPort == "" {
			return false, fmt.Sprintf("node %s has no address to reach its API server on", nodes[i].Name), nil
		}
		endpoints[nodes[i].Name] = "https://" + hostPort
	}
	ok, reason := checkAPIServerVersions(ctx, httpClient, endpoints, targetVersion)
	return ok, reason, nil
}

// checkAPIServerVersions is the directly-testable core of
// CheckAPIServersAtVersion: endpoints maps node name to API server base URL.
func checkAPIServerVersions(
	ctx context.Context,
	httpClient *http.Client,
	endpoints map[string]string,
	targetVersion string,
) (bool, string) {
	names := make([]string, 0, len(endpoints))
	for name := range endpoints {
		names = append(names, name)
	}
	slices.Sort(names)

	for _, name := range names {
		base := endpoints[name]
		if code, _, err := httpGet(ctx, httpClient, base+"/readyz"); err != nil || code != http.StatusOK {
			return false, fmt.Sprintf("API server on node %s is not ready yet", name)
		}
		code, body, err := httpGet(ctx, httpClient, base+"/version")
		if err != nil || code != http.StatusOK {
			return false, fmt.Sprintf("could not read the version of the API server on node %s", name)
		}
		var info struct {
			GitVersion string `json:"gitVersion"`
		}
		if err := json.Unmarshal(body, &info); err != nil {
			return false, fmt.Sprintf("API server on node %s returned an unreadable version", name)
		}
		cmp, err := CompareVersions(info.GitVersion, targetVersion)
		if err != nil {
			return false, fmt.Sprintf("API server on node %s reports unparsable version %q", name, info.GitVersion)
		}
		// Newer is fine: a node already past this hop is skipped, not
		// downgraded, and must not hold the group up forever.
		if cmp < 0 {
			return false, fmt.Sprintf(
				"API server on node %s serves %s, waiting for %s",
				name,
				info.GitVersion,
				targetVersion,
			)
		}
	}
	return true, ""
}

func httpGet(ctx context.Context, httpClient *http.Client, url string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, nil, err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, body, err
}

// apiServerEndpointAnnotation is where kubeadm records, on its
// kube-apiserver static pod, the address that API server advertises and
// the port it listens on, as host:port with an IPv6 host in brackets.
const apiServerEndpointAnnotation = "kubeadm.kubernetes.io/kube-apiserver.advertise-address.endpoint"

// defaultAPIServerPort is kube-apiserver's own default --secure-port.
const defaultAPIServerPort = "6443"

// apiServerHostPorts returns, for each node, the host:port of the API
// server running on it, or "" when there is no address to reach it on.
// It is the endpoint kubeadm recorded on the node's kube-apiserver mirror
// pod, so an API server on a port other than 6443, or advertising the
// second address of a dual-stack node, is reached where it listens. A
// node whose mirror pod has none, such as while kubeadm replaces it, falls
// back to its first InternalIP on 6443. Only mirror pods count: the kubelet
// of the node alone can create one, and the manager sends its credentials
// to the address.
func apiServerHostPorts(ctx context.Context, c client.Reader, nodes []corev1.Node) (map[string]string, error) {
	var pods corev1.PodList
	if err := c.List(ctx, &pods,
		client.InNamespace(metav1.NamespaceSystem),
		client.MatchingLabels{"component": "kube-apiserver"},
	); err != nil {
		return nil, fmt.Errorf("listing kube-apiserver pods: %w", err)
	}
	advertised := make(map[string]string, len(pods.Items))
	for i := range pods.Items {
		pod := &pods.Items[i]
		if _, isMirror := pod.Annotations[corev1.MirrorPodAnnotationKey]; !isMirror {
			continue
		}
		if hostPort := pod.Annotations[apiServerEndpointAnnotation]; isIPHostPort(hostPort) {
			advertised[pod.Spec.NodeName] = hostPort
		}
	}
	hostPorts := make(map[string]string, len(nodes))
	for i := range nodes {
		name := nodes[i].Name
		switch addr := nodeInternalIP(&nodes[i]); {
		case advertised[name] != "":
			hostPorts[name] = advertised[name]
		case addr != "":
			hostPorts[name] = net.JoinHostPort(addr, defaultAPIServerPort)
		default:
			hostPorts[name] = ""
		}
	}
	return hostPorts, nil
}

// isIPHostPort reports whether s is an IP address and a TCP port, the only
// form kubeadm writes, so nothing else in the annotation reaches a URL.
func isIPHostPort(s string) bool {
	host, port, err := net.SplitHostPort(s)
	if err != nil || net.ParseIP(host) == nil {
		return false
	}
	n, err := strconv.Atoi(port)
	return err == nil && n >= 1 && n <= 65535 && strconv.Itoa(n) == port
}

func nodeInternalIP(node *corev1.Node) string {
	for _, addr := range node.Status.Addresses {
		if addr.Type == corev1.NodeInternalIP {
			return addr.Address
		}
	}
	return ""
}

// ListControlPlaneNodes returns all nodes labeled as control-plane, under
// either the current or legacy label key and with any value, deduplicated.
// Discovery counts a node as control plane by the key alone, so this must
// too, or a node labeled "true" is upgraded as control plane but missing
// from its health checks.
func ListControlPlaneNodes(ctx context.Context, c client.Client) ([]corev1.Node, error) {
	seen := map[string]corev1.Node{}
	for _, key := range []string{ControlPlaneLabelKey, LegacyControlPlaneLabelKey} {
		var nodes corev1.NodeList
		if err := c.List(ctx, &nodes, client.HasLabels{key}); err != nil {
			return nil, fmt.Errorf("listing nodes labeled %q: %w", key, err)
		}
		for _, n := range nodes.Items {
			seen[n.Name] = n
		}
	}
	result := make([]corev1.Node, 0, len(seen))
	for _, n := range seen {
		result = append(result, n)
	}
	return result, nil
}

// ControlPlaneHealth summarizes a point-in-time proxy health check.
type ControlPlaneHealth struct {
	Healthy    bool
	TotalNodes int
	ReadyNodes int
	Reason     string
}

// CheckControlPlaneHealth reports whether a majority of control-plane nodes
// are Ready. This is a proxy for etcd quorum health: reaching etcd directly
// requires privileged access this controller doesn't have in MVP, so a
// Ready-majority of CP nodes stands in for it. Clusters with no visible
// control-plane Nodes (e.g. EKS/LKE, where the control plane is managed and
// not represented as schedulable Nodes) report Healthy=true trivially, since
// there's nothing for this controller to gate on.
func CheckControlPlaneHealth(ctx context.Context, c client.Client) (ControlPlaneHealth, error) {
	nodes, err := ListControlPlaneNodes(ctx, c)
	if err != nil {
		return ControlPlaneHealth{}, err
	}

	total := len(nodes)
	ready := 0
	for i := range nodes {
		if IsNodeReady(&nodes[i]) {
			ready++
		}
	}

	health := ControlPlaneHealth{
		TotalNodes: total,
		ReadyNodes: ready,
	}

	if total == 0 {
		health.Healthy = true
		health.Reason = "no control-plane nodes found (managed control plane, or labels missing)"
		return health, nil
	}

	quorum := total/2 + 1
	if ready >= quorum {
		health.Healthy = true
		return health, nil
	}

	health.Reason = fmt.Sprintf(
		"only %d/%d control-plane nodes Ready, need at least %d for quorum",
		ready,
		total,
		quorum,
	)
	return health, nil
}

// CheckNodeSystemPods reports whether the pods that make a node useful
// are running on it after an upgrade: its static pods (the control plane
// on a kubeadm control-plane node) and its DaemonSet pods (CNI,
// kube-proxy, storage and log agents). A node can report Ready at the new
// version while none of these can start - for example, when its kubelet
// cannot build pod environments - and moving on would then spread the
// breakage to the next node.
//
// A DaemonSet pod only counts against the node when the same DaemonSet has
// Ready pods elsewhere, so a DaemonSet that is broken everywhere (which no
// node upgrade caused) does not block the upgrade. Static pods must always
// be Ready.
func CheckNodeSystemPods(ctx context.Context, c client.Client, nodeName string) (bool, string, error) {
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.MatchingFields{NodeNameIndexField: nodeName}); err != nil {
		return false, "", fmt.Errorf("listing pods on node %q: %w", nodeName, err)
	}

	var notReady []string
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded {
			continue
		}
		if podReady(pod) {
			continue
		}
		switch {
		case isMirrorPod(pod):
			notReady = append(notReady, describeNotReady(pod))
		case isDaemonSetPod(pod):
			worksElsewhere, err := daemonSetReadyElsewhere(ctx, c, pod)
			if err != nil {
				return false, "", err
			}
			if worksElsewhere {
				notReady = append(notReady, describeNotReady(pod))
			}
		}
	}
	if len(notReady) == 0 {
		return true, "", nil
	}
	slices.Sort(notReady)
	return false, fmt.Sprintf("system pods on node %s are not ready: %v", nodeName, notReady), nil
}

// daemonSetReadyElsewhere reports whether the DaemonSet owning pod has at
// least one Ready pod; pod itself is not Ready, so that pod is on another
// node.
func daemonSetReadyElsewhere(ctx context.Context, c client.Client, pod *corev1.Pod) (bool, error) {
	for _, ref := range pod.OwnerReferences {
		if ref.Kind != "DaemonSet" {
			continue
		}
		var ds appsv1.DaemonSet
		if err := c.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: ref.Name}, &ds); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, fmt.Errorf("getting DaemonSet %s/%s: %w", pod.Namespace, ref.Name, err)
		}
		return ds.Status.NumberReady > 0, nil
	}
	return false, nil
}

func podReady(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

// describeNotReady names the pod and, when a container is stuck waiting,
// why - the waiting reason (e.g. CreateContainerConfigError) is usually
// what an operator needs to see.
func describeNotReady(pod *corev1.Pod) string {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Waiting != nil && cs.State.Waiting.Reason != "" {
			return fmt.Sprintf("%s/%s (%s)", pod.Namespace, pod.Name, cs.State.Waiting.Reason)
		}
	}
	return fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
}

// DaemonSetRolledOut reports whether ds runs its current pod template,
// available, on every node it is meant to, as `kubectl rollout status`
// does. Up to notReadyNodes pods may be missing from either count: a node
// that is not Ready can neither start a pod nor have its old one replaced,
// so one that is down outside the upgrade would otherwise hold it forever.
// Under OnDelete, pods change only when deleted, so only availability is
// checked.
func DaemonSetRolledOut(ds *appsv1.DaemonSet, notReadyNodes int32) (bool, string) {
	name := ds.Namespace + "/" + ds.Name
	if ds.Status.ObservedGeneration < ds.Generation {
		return false, fmt.Sprintf("DaemonSet %s has not acted on its latest change yet", name)
	}
	desired := ds.Status.DesiredNumberScheduled
	want := desired - notReadyNodes
	if ds.Spec.UpdateStrategy.Type != appsv1.OnDeleteDaemonSetStrategyType && ds.Status.UpdatedNumberScheduled < want {
		return false, fmt.Sprintf("DaemonSet %s has updated %d of %d pods",
			name, ds.Status.UpdatedNumberScheduled, desired)
	}
	if ds.Status.NumberAvailable < want {
		return false, fmt.Sprintf("DaemonSet %s has %d of %d pods available",
			name, ds.Status.NumberAvailable, desired)
	}
	return true, ""
}

// DeploymentRolledOut reports whether d runs only its current pod
// template, with every replica available, as `kubectl rollout status`
// does.
func DeploymentRolledOut(d *appsv1.Deployment) (bool, string) {
	name := d.Namespace + "/" + d.Name
	if d.Status.ObservedGeneration < d.Generation {
		return false, fmt.Sprintf("Deployment %s has not acted on its latest change yet", name)
	}
	replicas := int32(1)
	if d.Spec.Replicas != nil {
		replicas = *d.Spec.Replicas
	}
	switch {
	case d.Status.UpdatedReplicas < replicas:
		return false, fmt.Sprintf("Deployment %s has updated %d of %d replicas",
			name, d.Status.UpdatedReplicas, replicas)
	case d.Status.Replicas > d.Status.UpdatedReplicas:
		return false, fmt.Sprintf("Deployment %s still runs %d old replicas",
			name, d.Status.Replicas-d.Status.UpdatedReplicas)
	case d.Status.AvailableReplicas < d.Status.UpdatedReplicas:
		return false, fmt.Sprintf("Deployment %s has %d of %d replicas available",
			name, d.Status.AvailableReplicas, d.Status.UpdatedReplicas)
	}
	return true, ""
}
