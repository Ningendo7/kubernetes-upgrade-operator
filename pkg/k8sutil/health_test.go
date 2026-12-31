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
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func cpNode(name string, ready bool) *corev1.Node {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return &corev1.Node{
		Name:   name,
		Labels: map[string]string{ControlPlaneLabelKey: ""},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}},
		},
	}
}

func newHealthTestClient(objs ...client.Object) client.Client {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
}

func TestCheckControlPlaneHealth(t *testing.T) {
	tests := []struct {
		name        string
		nodes       []client.Object
		wantHealthy bool
	}{
		{name: "no control-plane nodes (managed control plane)", nodes: nil, wantHealthy: true},
		{name: "single node, ready", nodes: []client.Object{cpNode("cp-1", true)}, wantHealthy: true},
		{
			name:        "3 nodes, 2 ready - quorum met",
			nodes:       []client.Object{cpNode("cp-1", true), cpNode("cp-2", true), cpNode("cp-3", false)},
			wantHealthy: true,
		},
		{
			name:        "3 nodes, 1 ready - quorum lost",
			nodes:       []client.Object{cpNode("cp-1", true), cpNode("cp-2", false), cpNode("cp-3", false)},
			wantHealthy: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newHealthTestClient(tt.nodes...)
			health, err := CheckControlPlaneHealth(context.Background(), c)
			if err != nil {
				t.Fatalf("CheckControlPlaneHealth: %v", err)
			}
			if health.Healthy != tt.wantHealthy {
				t.Errorf("Healthy = %v, want %v (reason: %s)", health.Healthy, tt.wantHealthy, health.Reason)
			}
		})
	}
}

// TestListControlPlaneNodes_AnyLabelValue: discovery counts a node as
// control plane whenever it carries the label, whatever its value, so the
// etcd checks and the worker hold must see the same nodes.
func TestListControlPlaneNodes_AnyLabelValue(t *testing.T) {
	c := newHealthTestClient(
		&corev1.Node{Name: "empty", Labels: map[string]string{ControlPlaneLabelKey: ""}},
		&corev1.Node{Name: "true", Labels: map[string]string{ControlPlaneLabelKey: "true"}},
		&corev1.Node{Name: "legacy", Labels: map[string]string{LegacyControlPlaneLabelKey: "true"}},
		&corev1.Node{Name: "both", Labels: map[string]string{ControlPlaneLabelKey: "", LegacyControlPlaneLabelKey: ""}},
		&corev1.Node{Name: "worker", Labels: map[string]string{"node-role.kubernetes.io/worker": ""}},
	)
	nodes, err := ListControlPlaneNodes(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, 0, len(nodes))
	for _, n := range nodes {
		got = append(got, n.Name)
	}
	slices.Sort(got)
	if want := []string{"both", "empty", "legacy", "true"}; !slices.Equal(got, want) {
		t.Errorf("ListControlPlaneNodes = %v, want %v", got, want)
	}
}

// These tests exercise checkEtcdHealthzEndpoints directly (the
// testable core), not the public CheckEtcdQuorumViaAPIServers wrapper -
// that split is what lets this test use a plain httptest.NewServer
// (a real, goroutine-backed HTTP server, genuinely listening on a random
// local port) instead of needing a fake rest.Config/TLS setup. So this is
// a real HTTP round-trip, closer to production behavior than most of our
// other unit tests get to be, without any cluster/envtest needed.

func healthzServer(t *testing.T, status int) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestCheckEtcdHealthzEndpoints_MajorityHealthy(t *testing.T) {
	healthyA := healthzServer(t, http.StatusOK)
	healthyB := healthzServer(t, http.StatusOK)
	unhealthy := healthzServer(t, http.StatusInternalServerError)

	status := checkEtcdHealthzEndpoints(
		context.Background(),
		http.DefaultClient,
		map[string]string{"cp1": healthyA, "cp2": healthyB, "cp3": unhealthy},
	)

	if !status.Healthy {
		t.Errorf("expected healthy with a 2/3 majority, got %+v", status)
	}
	if status.HealthyMembers != 2 || status.TotalMembers != 3 {
		t.Errorf("got HealthyMembers=%d TotalMembers=%d, want 2 and 3", status.HealthyMembers, status.TotalMembers)
	}
	if fmt.Sprint(status.HealthyNodes) != "[cp1 cp2]" {
		t.Errorf("HealthyNodes = %v, want [cp1 cp2]", status.HealthyNodes)
	}
}

// TestEtcdQuorumStatus_ToleratesLosing: a batch may only start if the
// healthy members outside it still form a quorum on their own.
func TestEtcdQuorumStatus_ToleratesLosing(t *testing.T) {
	cases := []struct {
		name    string
		total   int
		healthy []string
		batch   []string
		want    bool
	}{
		{"all healthy, one node upgraded", 3, []string{"cp1", "cp2", "cp3"}, []string{"cp1"}, true},
		{"one member down, upgrading a healthy node", 3, []string{"cp1", "cp2"}, []string{"cp1"}, false},
		{"one member down, upgrading the unhealthy node", 3, []string{"cp1", "cp2"}, []string{"cp3"}, true},
		{"five members, one down, one upgraded", 5, []string{"cp1", "cp2", "cp3", "cp4"}, []string{"cp1"}, true},
		{"five members, two down, one upgraded", 5, []string{"cp1", "cp2", "cp3"}, []string{"cp1"}, false},
		{"single member, healthy", 1, []string{"cp1"}, []string{"cp1"}, true},
		{"single member, unhealthy", 1, nil, []string{"cp1"}, false},
		{"two members, both healthy, one upgraded", 2, []string{"cp1", "cp2"}, []string{"cp1"}, true},
		{"two members, both upgraded at once", 2, []string{"cp1", "cp2"}, []string{"cp1", "cp2"}, false},
		{"two members, one down, upgrading the healthy one", 2, []string{"cp1"}, []string{"cp1"}, false},
		{"no batch yet, majority healthy", 3, []string{"cp1", "cp2"}, nil, true},
		{"nothing to check", 0, nil, []string{"cp1"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := EtcdQuorumStatus{TotalMembers: tc.total, HealthyMembers: len(tc.healthy), HealthyNodes: tc.healthy}
			got, reason := s.ToleratesLosing(tc.batch)
			if got != tc.want {
				t.Fatalf("ToleratesLosing(%v) = %v (%s), want %v", tc.batch, got, reason, tc.want)
			}
			if !got && reason == "" {
				t.Error("expected a reason when refusing")
			}
		})
	}
}

func TestCheckEtcdHealthzEndpoints_NoQuorum(t *testing.T) {
	// Same 3-member shape as the majority case, but only 1 healthy - this
	// is the actual safety-relevant case: it's what stops the controller
	// from advancing to the next control-plane node.
	healthy := healthzServer(t, http.StatusOK)
	unhealthyA := healthzServer(t, http.StatusInternalServerError)
	unhealthyB := healthzServer(t, http.StatusInternalServerError)

	status := checkEtcdHealthzEndpoints(
		context.Background(),
		http.DefaultClient,
		map[string]string{"cp1": healthy, "cp2": unhealthyA, "cp3": unhealthyB},
	)

	if status.Healthy {
		t.Errorf("expected unhealthy with only 1/3 reporting healthy, got %+v", status)
	}
	if status.Reason == "" {
		t.Errorf("expected a reason explaining the lost quorum")
	}
}

func TestCheckEtcdHealthzEndpoints_UnreachableCountsAsUnhealthy(t *testing.T) {
	// Nothing listens on this address. A network error (as opposed to a
	// non-200 response) must still count against quorum, not be silently
	// skipped - we have zero evidence that apiserver is fine, so it must
	// never count toward the majority. Failing open here would let an
	// upgrade proceed on no evidence at all.
	status := checkEtcdHealthzEndpoints(
		context.Background(),
		http.DefaultClient,
		map[string]string{"cp1": "http://127.0.0.1:1", "cp2": ""},
	)

	if status.Healthy {
		t.Errorf("expected an unreachable endpoint to count as unhealthy, got %+v", status)
	}
	if status.HealthyMembers != 0 || status.TotalMembers != 2 {
		t.Errorf("got HealthyMembers=%d TotalMembers=%d, want 0 and 2", status.HealthyMembers, status.TotalMembers)
	}
}

func TestCheckEtcdHealthzEndpoints_NoEndpointsIsTriviallyHealthy(t *testing.T) {
	// Mirrors CheckControlPlaneHealth's "no control-plane nodes found"
	// case: a control plane run outside the cluster has nothing for this
	// check to gate on, so it must not block anything.
	status := checkEtcdHealthzEndpoints(context.Background(), http.DefaultClient, nil)

	if !status.Healthy {
		t.Errorf("expected no endpoints to check to be trivially healthy, got %+v", status)
	}
}

// apiServerStub serves /readyz and /version the way one control-plane
// node's API server would.
func apiServerStub(t *testing.T, ready bool, gitVersion string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/readyz":
			if !ready {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			_, _ = w.Write([]byte("ok"))
		case "/version":
			_, _ = w.Write([]byte(`{"major":"1","gitVersion":"` + gitVersion + `"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestCheckAPIServerVersions(t *testing.T) {
	cases := []struct {
		name      string
		endpoints func(t *testing.T) map[string]string
		wantOK    bool
	}{
		{"all at target", func(t *testing.T) map[string]string {
			return map[string]string{
				"cp-1": apiServerStub(t, true, "v1.31.0"),
				"cp-2": apiServerStub(t, true, "v1.31.0"),
			}
		}, true},
		{"newer than target is fine", func(t *testing.T) map[string]string {
			return map[string]string{"cp-1": apiServerStub(t, true, "v1.31.4")}
		}, true},
		{"one still old", func(t *testing.T) map[string]string {
			return map[string]string{
				"cp-1": apiServerStub(t, true, "v1.31.0"),
				"cp-2": apiServerStub(t, true, "v1.30.14"),
			}
		}, false},
		{"at target but not ready", func(t *testing.T) map[string]string {
			return map[string]string{"cp-1": apiServerStub(t, false, "v1.31.0")}
		}, false},
		{"unreachable", func(t *testing.T) map[string]string {
			return map[string]string{"cp-1": "http://127.0.0.1:1"}
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ok, reason := checkAPIServerVersions(context.Background(), http.DefaultClient, tc.endpoints(t), "v1.31.0")
			if ok != tc.wantOK {
				t.Fatalf("ok = %v (reason %q), want %v", ok, reason, tc.wantOK)
			}
			if !ok && reason == "" {
				t.Error("expected a reason when not ok")
			}
		})
	}
}

func newSystemPodsClient(objs ...client.Object) client.Client {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	return fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&corev1.Pod{}, NodeNameIndexField, PodNodeName).
		WithObjects(objs...).
		Build()
}

type podOpt func(*corev1.Pod)

func ownedByDaemonSet(name string) podOpt {
	return func(p *corev1.Pod) {
		p.OwnerReferences = []metav1.OwnerReference{
			{APIVersion: "apps/v1", Kind: "DaemonSet", Name: name, UID: "uid-ds"},
		}
	}
}

func mirror() podOpt {
	return func(p *corev1.Pod) { p.Annotations = map[string]string{"kubernetes.io/config.mirror": "hash"} }
}

func waiting(reason string) podOpt {
	return func(p *corev1.Pod) {
		p.Status.ContainerStatuses = []corev1.ContainerStatus{
			{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}}},
		}
	}
}

func sysPod(name, node string, ready bool, opts ...podOpt) *corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	p := &corev1.Pod{
		Name: name, Namespace: "kube-system",
		Spec: corev1.PodSpec{NodeName: node},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: status}},
		},
	}
	for _, o := range opts {
		o(p)
	}
	return p
}

func daemonSet(name string, numberReady int32) *appsv1.DaemonSet {
	return &appsv1.DaemonSet{
		Name: name, Namespace: "kube-system",
		Status: appsv1.DaemonSetStatus{NumberReady: numberReady},
	}
}

func TestCheckNodeSystemPods(t *testing.T) {
	cases := []struct {
		name       string
		objs       []client.Object
		wantOK     bool
		wantReason string
	}{
		{
			name: "all system pods ready",
			objs: []client.Object{
				sysPod("kube-proxy-a", "n1", true, ownedByDaemonSet("kube-proxy")), daemonSet("kube-proxy", 3),
				sysPod("kube-apiserver-n1", "n1", true, mirror()),
			},
			wantOK: true,
		},
		{
			// The failure mode a too-new kubelet causes: the node is Ready,
			// but no DaemonSet pod can start on it while they run elsewhere.
			name: "DaemonSet pod stuck here but ready elsewhere",
			objs: []client.Object{
				sysPod(
					"kube-proxy-a",
					"n1",
					false,
					ownedByDaemonSet("kube-proxy"),
					waiting("CreateContainerConfigError"),
				),
				daemonSet("kube-proxy", 2),
			},
			wantOK:     false,
			wantReason: "kube-system/kube-proxy-a (CreateContainerConfigError)",
		},
		{
			name: "DaemonSet broken everywhere does not block",
			objs: []client.Object{
				sysPod("broken-agent-a", "n1", false, ownedByDaemonSet("broken-agent")), daemonSet("broken-agent", 0),
			},
			wantOK: true,
		},
		{
			name:       "static pod not ready",
			objs:       []client.Object{sysPod("etcd-n1", "n1", false, mirror())},
			wantOK:     false,
			wantReason: "kube-system/etcd-n1",
		},
		{
			name:   "ordinary workload pods are not system pods",
			objs:   []client.Object{sysPod("web-1", "n1", false)},
			wantOK: true,
		},
		{
			name: "pods on other nodes are ignored",
			objs: []client.Object{
				sysPod("kube-proxy-b", "n2", false, ownedByDaemonSet("kube-proxy")), daemonSet("kube-proxy", 2),
			},
			wantOK: true,
		},
		{
			name: "completed pods are ignored",
			objs: []client.Object{func() client.Object {
				p := sysPod("installer", "n1", false, mirror())
				p.Status.Phase = corev1.PodSucceeded
				return p
			}()},
			wantOK: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ok, reason, err := CheckNodeSystemPods(context.Background(), newSystemPodsClient(tc.objs...), "n1")
			if err != nil {
				t.Fatal(err)
			}
			if ok != tc.wantOK {
				t.Fatalf("ok = %v (reason %q), want %v", ok, reason, tc.wantOK)
			}
			if tc.wantReason != "" && !strings.Contains(reason, tc.wantReason) {
				t.Errorf("reason %q does not mention %q", reason, tc.wantReason)
			}
		})
	}
}

// apiServerPod is a kube-apiserver pod on node, a mirror pod when mirrored,
// with kubeadm's endpoint annotation when endpoint is set.
func apiServerPod(node, endpoint string, mirrored bool) *corev1.Pod {
	p := &corev1.Pod{
		Name: "kube-apiserver-" + node, Namespace: "kube-system",
		Labels:      map[string]string{"component": "kube-apiserver", "tier": "control-plane"},
		Annotations: map[string]string{},
		Spec:        corev1.PodSpec{NodeName: node},
	}
	if mirrored {
		p.Annotations[corev1.MirrorPodAnnotationKey] = "hash"
	}
	if endpoint != "" {
		p.Annotations[apiServerEndpointAnnotation] = endpoint
	}
	return p
}

func nodeAt(name string, internalIPs ...string) corev1.Node {
	n := cpNode(name, true)
	for _, ip := range internalIPs {
		n.Status.Addresses = append(n.Status.Addresses, corev1.NodeAddress{Type: corev1.NodeInternalIP, Address: ip})
	}
	return *n
}

func TestAPIServerHostPorts(t *testing.T) {
	nodes := []corev1.Node{
		nodeAt("bind-port", "10.0.0.1"),
		nodeAt("ipv6", "fd00::2"),
		nodeAt("dual-stack", "10.0.0.3", "fd00::3"),
		nodeAt("no-pod-ipv6", "fd00::4"),
		nodeAt("not-mirror", "10.0.0.5"),
		nodeAt("not-an-ip", "10.0.0.6"),
		nodeAt("no-annotation", "10.0.0.7"),
		nodeAt("no-address"),
	}
	c := newHealthTestClient(
		apiServerPod("bind-port", "10.0.0.1:8443", true),
		apiServerPod("ipv6", "[fd00::2]:6443", true),
		apiServerPod("dual-stack", "[fd00::3]:443", true),
		apiServerPod("not-mirror", "203.0.113.9:443", false),
		apiServerPod("not-an-ip", "api.example.com:443", true),
		apiServerPod("no-annotation", "", true),
	)
	got, err := apiServerHostPorts(context.Background(), c, nodes)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"bind-port":     "10.0.0.1:8443",
		"ipv6":          "[fd00::2]:6443",
		"dual-stack":    "[fd00::3]:443",
		"no-pod-ipv6":   "[fd00::4]:6443",
		"not-mirror":    "10.0.0.5:6443",
		"not-an-ip":     "10.0.0.6:6443",
		"no-annotation": "10.0.0.7:6443",
		"no-address":    "",
	}
	for name, w := range want {
		if got[name] != w {
			t.Errorf("%s: got %q, want %q", name, got[name], w)
		}
	}
}

func TestIsIPHostPort(t *testing.T) {
	for s, want := range map[string]bool{
		"10.0.0.1:6443": true, "[fd00::1]:443": true,
		"10.0.0.1": false, "fd00::1:6443": false, "host:6443": false, "10.0.0.1:0": false,
		"10.0.0.1:65536": false, "10.0.0.1:+443": false, "10.0.0.1:0443": false, "10.0.0.1:/x": false, "": false,
	} {
		if got := isIPHostPort(s); got != want {
			t.Errorf("isIPHostPort(%q) = %v, want %v", s, got, want)
		}
	}
}

// The probes reach each API server where kubeadm says it listens, here a
// TLS server on a port other than 6443 named only by the annotation.
func TestAPIServerProbes_UseTheAdvertisedEndpoint(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/readyz", "/healthz/etcd":
			_, _ = w.Write([]byte("ok"))
		case "/version":
			_, _ = w.Write([]byte(`{"major":"1","gitVersion":"v1.31.0"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	hostPort := strings.TrimPrefix(srv.URL, "https://")
	nodes := []corev1.Node{nodeAt("cp-1", "127.0.0.1")}
	c := newHealthTestClient(apiServerPod("cp-1", hostPort, true))
	cfg := &rest.Config{Host: srv.URL, Insecure: true}

	ok, reason, err := CheckAPIServersAtVersion(context.Background(), cfg, c, nodes, "v1.31.0")
	if err != nil || !ok {
		t.Errorf("version check: ok = %v, reason %q, err %v; want ok", ok, reason, err)
	}
	status, err := CheckEtcdQuorumViaAPIServers(context.Background(), cfg, c, nodes)
	if err != nil || !status.Healthy || status.HealthyMembers != 1 {
		t.Errorf("etcd check: %+v, err %v; want 1 healthy member", status, err)
	}
}

// TestDaemonSetRolledOut: as `kubectl rollout status`, except that a pod
// that cannot start because its node is down does not count against it.
func TestDaemonSetRolledOut(t *testing.T) {
	ds := func(generation, observed int64, desired, updated, available int32) *appsv1.DaemonSet {
		return &appsv1.DaemonSet{
			Name: "kube-proxy", Namespace: "kube-system", Generation: generation,
			Status: appsv1.DaemonSetStatus{ObservedGeneration: observed, DesiredNumberScheduled: desired,
				UpdatedNumberScheduled: updated, NumberAvailable: available},
		}
	}
	onDelete := ds(1, 1, 3, 1, 3)
	onDelete.Spec.UpdateStrategy.Type = appsv1.OnDeleteDaemonSetStrategyType
	for _, tc := range []struct {
		name       string
		ds         *appsv1.DaemonSet
		notReady   int32
		wantOK     bool
		wantReason string
	}{
		{"rolled out", ds(2, 2, 3, 3, 3), 0, true, ""},
		{"change not seen yet", ds(2, 1, 3, 3, 3), 0, false, "latest change"},
		{"pods not updated", ds(2, 2, 3, 2, 3), 0, false, "updated 2 of 3"},
		{"pods not available", ds(2, 2, 3, 3, 2), 0, false, "2 of 3 pods available"},
		{"the missing pod is on a down node", ds(2, 2, 3, 2, 2), 1, true, ""},
		{"more missing than down nodes", ds(2, 2, 3, 1, 1), 1, false, "updated 1 of 3"},
		{"OnDelete checks availability only", onDelete, 0, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ok, reason := DaemonSetRolledOut(tc.ds, tc.notReady)
			if ok != tc.wantOK || !strings.Contains(reason, tc.wantReason) {
				t.Errorf("got (%v, %q), want (%v, %q)", ok, reason, tc.wantOK, tc.wantReason)
			}
		})
	}
}

// TestDeploymentRolledOut: as `kubectl rollout status`.
func TestDeploymentRolledOut(t *testing.T) {
	deploy := func(generation, observed int64, replicas, total, updated, available int32) *appsv1.Deployment {
		return &appsv1.Deployment{
			Name: "coredns", Namespace: "kube-system", Generation: generation,
			Spec: appsv1.DeploymentSpec{Replicas: &replicas},
			Status: appsv1.DeploymentStatus{ObservedGeneration: observed, Replicas: total,
				UpdatedReplicas: updated, AvailableReplicas: available},
		}
	}
	for _, tc := range []struct {
		name       string
		deploy     *appsv1.Deployment
		wantOK     bool
		wantReason string
	}{
		{"rolled out", deploy(3, 3, 2, 2, 2, 2), true, ""},
		{"change not seen yet", deploy(3, 2, 2, 2, 2, 2), false, "latest change"},
		{"replicas not updated", deploy(3, 3, 2, 2, 1, 2), false, "updated 1 of 2"},
		{"old replicas still running", deploy(3, 3, 2, 3, 2, 2), false, "1 old replicas"},
		{"replicas not available", deploy(3, 3, 2, 2, 2, 1), false, "1 of 2 replicas available"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ok, reason := DeploymentRolledOut(tc.deploy)
			if ok != tc.wantOK || !strings.Contains(reason, tc.wantReason) {
				t.Errorf("got (%v, %q), want (%v, %q)", ok, reason, tc.wantOK, tc.wantReason)
			}
		})
	}
}
