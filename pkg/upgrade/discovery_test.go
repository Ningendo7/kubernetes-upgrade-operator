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

package upgrade

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
)

func node(name string, labels, annotations map[string]string, providerID string) corev1.Node {
	return corev1.Node{
		Name:        name,
		Labels:      labels,
		Annotations: annotations,
		Spec:        corev1.NodeSpec{ProviderID: providerID},
	}
}

func TestDiscoverGroups_Classification(t *testing.T) {
	tests := []struct {
		name           string
		node           corev1.Node
		kubeadmCluster bool
		wantRole       upgradev1alpha1.NodeGroupRole
		wantProvider   upgradev1alpha1.ProviderType
		wantGroup      string
		wantHeuristic  bool
		checkRef       func(t *testing.T, ref *upgradev1alpha1.ProviderRef)
	}{
		{
			name:          "kubeadm control-plane node",
			node:          node("cp-1", map[string]string{k8sutil.ControlPlaneLabelKey: ""}, nil, ""),
			wantRole:      upgradev1alpha1.RoleControlPlane,
			wantProvider:  upgradev1alpha1.ProviderKubeadm,
			wantGroup:     "control-plane",
			wantHeuristic: false,
		},
		{
			name:          "kubeadm worker node",
			node:          node("worker-1", nil, nil, ""),
			wantRole:      upgradev1alpha1.RoleWorker,
			wantProvider:  upgradev1alpha1.ProviderKubeadm,
			wantGroup:     "workers",
			wantHeuristic: false,
		},
		{
			name: "EKS managed node group worker",
			node: node("eks-1",
				map[string]string{EKSNodeGroupLabel: "ng-1", EKSClusterNameLabel: "my-cluster"},
				nil,
				"aws:///us-east-1a/i-0123456789abcdef0"),
			wantRole:      upgradev1alpha1.RoleWorker,
			wantProvider:  upgradev1alpha1.ProviderAWSEKSManagedNodeGroup,
			wantGroup:     "eks-ng-1",
			wantHeuristic: false,
			checkRef: func(t *testing.T, ref *upgradev1alpha1.ProviderRef) {
				if ref == nil || ref.AWSEKS == nil {
					t.Fatalf("expected AWSEKS providerRef, got %+v", ref)
				}
				if ref.AWSEKS.NodeGroupName != "ng-1" || ref.AWSEKS.ClusterName != "my-cluster" ||
					ref.AWSEKS.Region != "us-east-1" {
					t.Fatalf("unexpected AWSEKS ref: %+v", ref.AWSEKS)
				}
			},
		},
		{
			name:          "AWS self-managed ASG worker (no EKS label)",
			node:          node("asg-1", nil, nil, "aws:///us-west-2b/i-0fedcba9876543210"),
			wantRole:      upgradev1alpha1.RoleWorker,
			wantProvider:  upgradev1alpha1.ProviderAWSAutoScalingGroup,
			wantGroup:     "asg-workers",
			wantHeuristic: true,
			checkRef: func(t *testing.T, ref *upgradev1alpha1.ProviderRef) {
				if ref == nil || ref.AWSASG == nil || ref.AWSASG.Region != "us-west-2" {
					t.Fatalf("unexpected AWSASG ref: %+v", ref)
				}
			},
		},
		{
			name: "Linode LKE worker",
			node: node("lke-1",
				map[string]string{LinodeLKEPoolLabel: "pool-1", LinodeLKEClusterIDLabel: "12345"},
				nil,
				"linode://98765"),
			wantRole:      upgradev1alpha1.RoleWorker,
			wantProvider:  upgradev1alpha1.ProviderLinodeLKE,
			wantGroup:     "lke-pool-1",
			wantHeuristic: false,
			checkRef: func(t *testing.T, ref *upgradev1alpha1.ProviderRef) {
				if ref == nil || ref.LinodeLKE == nil || ref.LinodeLKE.PoolID != "pool-1" ||
					ref.LinodeLKE.ClusterID != "12345" {
					t.Fatalf("unexpected LinodeLKE ref: %+v", ref)
				}
			},
		},
		{
			name:           "bare AWS worker on a kubeadm cluster is Generic",
			node:           node("aws-w-1", nil, nil, "aws:///us-west-2b/i-0fedcba9876543210"),
			kubeadmCluster: true,
			wantRole:       upgradev1alpha1.RoleWorker,
			wantProvider:   upgradev1alpha1.ProviderGeneric,
			wantGroup:      "workers",
			wantHeuristic:  false,
		},
		{
			name: "bare AWS control plane on a kubeadm cluster is Generic",
			node: node("aws-cp-1", map[string]string{k8sutil.ControlPlaneLabelKey: ""}, nil,
				"aws:///us-west-2b/i-0123456789abcdef0"),
			kubeadmCluster: true,
			wantRole:       upgradev1alpha1.RoleControlPlane,
			wantProvider:   upgradev1alpha1.ProviderGeneric,
			wantGroup:      "control-plane",
			wantHeuristic:  false,
		},
		{
			name: "EKS label wins on a kubeadm cluster too",
			node: node("eks-2", map[string]string{EKSNodeGroupLabel: "ng-2"}, nil,
				"aws:///us-east-1a/i-0123456789abcdef1"),
			kubeadmCluster: true,
			wantRole:       upgradev1alpha1.RoleWorker,
			wantProvider:   upgradev1alpha1.ProviderAWSEKSManagedNodeGroup,
			wantGroup:      "eks-ng-2",
			wantHeuristic:  false,
		},
		{
			name:          "unrecognized providerID falls back to Generic",
			node:          node("mystery-1", nil, nil, "somecloud://abc123"),
			wantRole:      upgradev1alpha1.RoleWorker,
			wantProvider:  upgradev1alpha1.ProviderGeneric,
			wantGroup:     "workers",
			wantHeuristic: false,
		},
		{
			name: "provider-override annotation wins over providerID heuristics",
			node: node("override-1",
				nil,
				map[string]string{ProviderOverrideAnnotation: "Kubeadm"},
				"aws:///us-east-1a/i-0123456789abcdef0"),
			wantRole:      upgradev1alpha1.RoleWorker,
			wantProvider:  upgradev1alpha1.ProviderKubeadm,
			wantGroup:     "workers",
			wantHeuristic: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			groups, err := DiscoverGroups([]corev1.Node{tt.node}, nil, tt.kubeadmCluster)
			if err != nil {
				t.Fatalf("DiscoverGroups: %v", err)
			}
			if len(groups) != 1 {
				t.Fatalf("got %d groups, want 1: %+v", len(groups), groups)
			}
			g := groups[0]
			if g.Role != tt.wantRole {
				t.Errorf("Role = %v, want %v", g.Role, tt.wantRole)
			}
			if g.Provider != tt.wantProvider {
				t.Errorf("Provider = %v, want %v", g.Provider, tt.wantProvider)
			}
			if g.Name != tt.wantGroup {
				t.Errorf("Name = %v, want %v", g.Name, tt.wantGroup)
			}
			if g.Heuristic != tt.wantHeuristic {
				t.Errorf("Heuristic = %v, want %v", g.Heuristic, tt.wantHeuristic)
			}
			if tt.checkRef != nil {
				tt.checkRef(t, g.ProviderRef)
			}
		})
	}
}

func TestDiscoverGroups_GroupsMultipleNodesTogether(t *testing.T) {
	nodes := []corev1.Node{
		node("cp-1", map[string]string{k8sutil.ControlPlaneLabelKey: ""}, nil, ""),
		node("cp-2", map[string]string{k8sutil.ControlPlaneLabelKey: ""}, nil, ""),
		node("eks-b", map[string]string{EKSNodeGroupLabel: "ng-1"}, nil, "aws:///us-east-1a/i-2"),
		node("eks-a", map[string]string{EKSNodeGroupLabel: "ng-1"}, nil, "aws:///us-east-1a/i-1"),
	}

	groups, err := DiscoverGroups(nodes, nil, false)
	if err != nil {
		t.Fatalf("DiscoverGroups: %v", err)
	}
	if len(groups) != 2 {
		t.Fatalf("got %d groups, want 2: %+v", len(groups), groups)
	}

	byName := map[string]DiscoveredGroup{}
	for _, g := range groups {
		byName[g.Name] = g
	}

	cp, ok := byName["control-plane"]
	if !ok {
		t.Fatalf("expected a control-plane group, got %+v", byName)
	}
	if !reflect.DeepEqual(cp.Nodes, []string{"cp-1", "cp-2"}) {
		t.Errorf("control-plane nodes = %v, want [cp-1 cp-2]", cp.Nodes)
	}

	ng1, ok := byName["eks-ng-1"]
	if !ok {
		t.Fatalf("expected an eks-ng-1 group, got %+v", byName)
	}
	if !reflect.DeepEqual(ng1.Nodes, []string{"eks-a", "eks-b"}) {
		t.Errorf("eks-ng-1 nodes = %v, want [eks-a eks-b] (sorted)", ng1.Nodes)
	}
}

// TestDiscoverGroups_KeepsProvidersApart: a group holds nodes of one
// provider, or Kubeadm and Generic nodes, which are upgraded the same way.
// A pool named like a built-in group and a worker of a provider the
// operator cannot upgrade each get a group of their own, whatever order
// the nodes come in; a mixed Kubeadm and Generic group is Kubeadm.
func TestDiscoverGroups_KeepsProvidersApart(t *testing.T) {
	cp := map[string]string{k8sutil.ControlPlaneLabelKey: ""}
	type group struct {
		provider upgradev1alpha1.ProviderType
		nodes    []string
	}
	cases := []struct {
		name           string
		kubeadmCluster bool
		nodes          []corev1.Node
		want           map[string]group
	}{
		{
			name: "EKS node groups named like the built-in groups",
			nodes: []corev1.Node{
				node("cp-1", cp, nil, ""),
				node("w-1", nil, nil, ""),
				node("eks-w", map[string]string{EKSNodeGroupLabel: "workers"}, nil, "aws:///us-east-1a/i-1"),
				node("eks-cp", map[string]string{EKSNodeGroupLabel: "control-plane"}, nil, "aws:///us-east-1a/i-2"),
			},
			want: map[string]group{
				"control-plane":     {upgradev1alpha1.ProviderKubeadm, []string{"cp-1"}},
				"workers":           {upgradev1alpha1.ProviderKubeadm, []string{"w-1"}},
				"eks-workers":       {upgradev1alpha1.ProviderAWSEKSManagedNodeGroup, []string{"eks-w"}},
				"eks-control-plane": {upgradev1alpha1.ProviderAWSEKSManagedNodeGroup, []string{"eks-cp"}},
			},
		},
		{
			name: "kubeadm and Auto Scaling Group nodes",
			nodes: []corev1.Node{
				node("asg-cp", cp, nil, "aws:///us-east-1a/i-1"),
				node("asg-w", nil, nil, "aws:///us-east-1a/i-2"),
				node("cp-1", cp, nil, ""),
				node("w-1", nil, nil, ""),
			},
			want: map[string]group{
				"control-plane":     {upgradev1alpha1.ProviderKubeadm, []string{"cp-1"}},
				"workers":           {upgradev1alpha1.ProviderKubeadm, []string{"w-1"}},
				"asg-control-plane": {upgradev1alpha1.ProviderAWSAutoScalingGroup, []string{"asg-cp"}},
				"asg-workers":       {upgradev1alpha1.ProviderAWSAutoScalingGroup, []string{"asg-w"}},
			},
		},
		{
			name:           "kubeadm and Generic nodes",
			kubeadmCluster: true,
			nodes: []corev1.Node{
				node("cp-1", cp, nil, "aws:///us-east-1a/i-1"),
				node("cp-2", cp, nil, ""),
				node("w-1", nil, nil, "custom://w-1"),
				node("w-2", nil, nil, ""),
				node("w-3", nil, nil, "custom://w-3"),
			},
			want: map[string]group{
				"control-plane": {upgradev1alpha1.ProviderKubeadm, []string{"cp-1", "cp-2"}},
				"workers":       {upgradev1alpha1.ProviderKubeadm, []string{"w-1", "w-2", "w-3"}},
			},
		},
	}
	for _, tc := range cases {
		for _, order := range []string{"listed", "reversed"} {
			t.Run(tc.name+", "+order, func(t *testing.T) {
				nodes := slices.Clone(tc.nodes)
				if order == "reversed" {
					slices.Reverse(nodes)
				}
				groups, err := DiscoverGroups(nodes, nil, tc.kubeadmCluster)
				if err != nil {
					t.Fatal(err)
				}
				got := map[string]group{}
				for _, g := range groups {
					got[g.Name] = group{g.Provider, g.Nodes}
				}
				if !reflect.DeepEqual(got, tc.want) {
					t.Errorf("groups %v, want %v", got, tc.want)
				}
			})
		}
	}
}

// TestDiscoverGroups_NamesFitALabelValue: a group's children carry its
// name in a label, so a name longer than a label value allows, as an EKS
// node group's of 63 characters is with its prefix, is shortened to one
// that is still a valid label value and still tells two such groups apart.
func TestDiscoverGroups_NamesFitALabelValue(t *testing.T) {
	long := strings.Repeat("a", 60)
	nodes := []corev1.Node{
		node("eks-1", map[string]string{EKSNodeGroupLabel: long + "-x1"}, nil, "aws:///us-east-1a/i-1"),
		node("eks-2", map[string]string{EKSNodeGroupLabel: long + "-y1"}, nil, "aws:///us-east-1a/i-2"),
		node("eks-3", map[string]string{EKSNodeGroupLabel: "short"}, nil, "aws:///us-east-1a/i-3"),
	}
	groups, err := DiscoverGroups(nodes, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 3 {
		t.Fatalf("got %d groups, want 3: %+v", len(groups), groups)
	}
	for _, g := range groups {
		if errs := validation.IsValidLabelValue(g.Name); len(errs) > 0 {
			t.Errorf("group %q (nodes %v) is not a valid label value: %v", g.Name, g.Nodes, errs)
		}
		if g.Nodes[0] == "eks-3" && g.Name != "eks-short" {
			t.Errorf("group %q, want a name that fits kept as eks-short", g.Name)
		}
	}
	again, _ := DiscoverGroups(nodes, nil, false)
	if !reflect.DeepEqual(groups, again) {
		t.Errorf("names differ between passes: %v then %v", groups, again)
	}
}

func TestDiscoverGroups_ScopeFiltersNodes(t *testing.T) {
	nodes := []corev1.Node{
		node("in-scope", map[string]string{"env": "prod"}, nil, ""),
		node("out-of-scope", map[string]string{"env": "staging"}, nil, ""),
	}
	scope := &upgradev1alpha1.UpgradeScope{
		NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"env": "prod"}},
	}

	groups, err := DiscoverGroups(nodes, scope, false)
	if err != nil {
		t.Fatalf("DiscoverGroups: %v", err)
	}
	if len(groups) != 1 || len(groups[0].Nodes) != 1 || groups[0].Nodes[0] != "in-scope" {
		t.Fatalf("got %+v, want exactly node in-scope", groups)
	}
}

// TestExclusion: the operator leaves out a node it cannot upgrade: one
// that does not run Linux, by its label or, without one, by what its
// kubelet reports; a virtual kubelet, by its label or its taint; and an EKS
// Fargate node. A Linux node, labelled or not, is upgraded.
func TestExclusion(t *testing.T) {
	reports := func(os string) corev1.Node {
		n := node("n", nil, nil, "")
		n.Status.NodeInfo.OperatingSystem = os
		return n
	}
	tainted := node("n", nil, nil, "")
	tainted.Spec.Taints = []corev1.Taint{
		{Key: "virtual-kubelet.io/provider", Value: "azure", Effect: corev1.TaintEffectNoSchedule},
	}
	linuxLabelWindowsReport := reports("windows")
	linuxLabelWindowsReport.Labels = map[string]string{corev1.LabelOSStable: "linux"}

	labelled := func(kv ...string) corev1.Node {
		labels := map[string]string{}
		for i := 0; i < len(kv); i += 2 {
			labels[kv[i]] = kv[i+1]
		}
		return node("n", labels, nil, "")
	}
	fargate := labelled(EKSComputeTypeLabel, "fargate")
	fargate.Spec.ProviderID = "aws:///us-east-1a/fargate-ip"
	notLinux, vk := upgradev1alpha1.ExclusionNotLinux, upgradev1alpha1.ExclusionVirtualKubelet

	for name, tc := range map[string]struct {
		node corev1.Node
		want upgradev1alpha1.ExclusionReason
	}{
		"windows label":              {labelled(corev1.LabelOSStable, "windows"), notLinux},
		"no label, reports windows":  {reports("windows"), notLinux},
		"label wins over the report": {linuxLabelWindowsReport, ""},
		"linux label":                {labelled(corev1.LabelOSStable, "linux"), ""},
		"no label, reports linux":    {reports("linux"), ""},
		"no label, reports nothing":  {node("n", nil, nil, ""), ""},
		"virtual-kubelet label":      {labelled("type", "virtual-kubelet"), vk},
		"virtual-kubelet taint":      {tainted, vk},
		"another type label":         {labelled("type", "gpu"), ""},
		"fargate":                    {fargate, upgradev1alpha1.ExclusionFargate},
		"ec2 compute type":           {labelled(EKSComputeTypeLabel, "ec2"), ""},
	} {
		if got := Exclusion(&tc.node); got != tc.want {
			t.Errorf("%s: Exclusion = %q, want %q", name, got, tc.want)
		}
	}
}

// TestDiscoverGroups_LeavesOutNodesItCannotUpgrade: an excluded node is in
// no group, and status counts it by reason, naming the first ten by name,
// and only the nodes in scope.
func TestDiscoverGroups_LeavesOutNodesItCannotUpgrade(t *testing.T) {
	nodes := []corev1.Node{
		node("linux-1", map[string]string{corev1.LabelOSStable: "linux"}, nil, ""),
		node("vk-1", map[string]string{"type": "virtual-kubelet"}, nil, ""),
		node("win-other", map[string]string{corev1.LabelOSStable: "windows", "env": "staging"}, nil, ""),
	}
	for i := 12; i > 0; i-- {
		nodes = append(nodes, node(fmt.Sprintf("win-%02d", i),
			map[string]string{corev1.LabelOSStable: "windows", "env": "prod"}, nil, ""))
	}
	for i := range nodes {
		if nodes[i].Labels["env"] == "" {
			nodes[i].Labels["env"] = "prod"
		}
	}
	scope := &upgradev1alpha1.UpgradeScope{
		NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"env": "prod"}},
	}

	groups, err := DiscoverGroups(nodes, scope, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 1 || !reflect.DeepEqual(groups[0].Nodes, []string{"linux-1"}) {
		t.Fatalf("groups %+v, want one holding only linux-1", groups)
	}

	excluded, err := ExcludedNodes(nodes, scope)
	if err != nil {
		t.Fatal(err)
	}
	want := []upgradev1alpha1.ExcludedNodes{
		{Reason: upgradev1alpha1.ExclusionNotLinux, NodeCount: 12, Nodes: []string{
			"win-01", "win-02", "win-03", "win-04", "win-05", "win-06", "win-07", "win-08", "win-09", "win-10"}},
		{Reason: upgradev1alpha1.ExclusionVirtualKubelet, NodeCount: 1, Nodes: []string{"vk-1"}},
	}
	if !reflect.DeepEqual(excluded, want) {
		t.Errorf("ExcludedNodes = %+v, want %+v", excluded, want)
	}
}

func nodeWithVersion(name, kubeletVersion string) corev1.Node {
	return corev1.Node{
		Name: name,
		Status: corev1.NodeStatus{
			NodeInfo: corev1.NodeSystemInfo{KubeletVersion: kubeletVersion},
		},
	}
}

// TestGroupCurrentVersion: a group's own current version must come from its actual member nodes,
// not the apiserver's version - a group that started behind the rest of
// the cluster (e.g. a previous upgrade paused partway through) has its
// own, different current version.
func TestGroupCurrentVersion(t *testing.T) {
	tests := []struct {
		name    string
		nodes   []corev1.Node
		group   DiscoveredGroup
		want    string
		wantErr bool
	}{
		{
			name:  "single node",
			nodes: []corev1.Node{nodeWithVersion("worker-1", "v1.29.15")},
			group: DiscoveredGroup{Name: "workers", Nodes: []string{"worker-1"}},
			want:  "v1.29.15",
		},
		{
			name: "mixed-version group: returns the oldest, not an arbitrary one",
			nodes: []corev1.Node{
				nodeWithVersion("worker-1", "v1.29.15"),
				nodeWithVersion("worker-2", "v1.28.15"),
				nodeWithVersion("worker-3", "v1.29.15"),
			},
			group: DiscoveredGroup{Name: "workers", Nodes: []string{"worker-1", "worker-2", "worker-3"}},
			want:  "v1.28.15",
		},
		{
			name: "ignores nodes outside the group",
			nodes: []corev1.Node{
				nodeWithVersion("worker-1", "v1.29.15"),
				nodeWithVersion("other-group-node", "v1.20.0"),
			},
			group: DiscoveredGroup{Name: "workers", Nodes: []string{"worker-1"}},
			want:  "v1.29.15",
		},
		{
			name:    "no member nodes found in the live node list",
			nodes:   []corev1.Node{nodeWithVersion("worker-1", "v1.29.15")},
			group:   DiscoveredGroup{Name: "workers", Nodes: []string{"missing-node"}},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := GroupCurrentVersion(tt.nodes, tt.group)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil (result=%q)", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

// TestIsKubeadmCluster: a cluster kubeadm set up has its ClusterConfiguration
// ConfigMap. One the operator may not read counts as missing, and any
// other error is returned, so discovery retries instead of classifying the
// nodes without it.
func TestIsKubeadmCluster(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	config := &corev1.ConfigMap{Name: KubeadmConfigName, Namespace: KubeadmConfigNamespace}
	failing := func(err error) client.Client {
		return fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				return err
			},
		}).Build()
	}
	gr := schema.GroupResource{Resource: "configmaps"}
	for _, tc := range []struct {
		name    string
		c       client.Client
		want    bool
		wantErr bool
	}{
		{"present", fake.NewClientBuilder().WithScheme(scheme).WithObjects(config).Build(), true, false},
		{"missing", fake.NewClientBuilder().WithScheme(scheme).Build(), false, false},
		{"forbidden", failing(apierrors.NewForbidden(gr, KubeadmConfigName, errors.New("no"))), false, false},
		{"unreachable", failing(apierrors.NewServiceUnavailable("down")), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := IsKubeadmCluster(context.Background(), tc.c)
			if got != tc.want || (err != nil) != tc.wantErr {
				t.Errorf("got %v, err %v; want %v, error %v", got, err, tc.want, tc.wantErr)
			}
		})
	}
}
