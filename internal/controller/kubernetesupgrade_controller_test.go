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

package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	authorizationv1 "k8s.io/api/authorization/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/util/jsonpath"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider/kubeadm"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

// configManifests returns the objects in the named files under config/.
func configManifests(paths ...string) []*unstructured.Unstructured {
	var objs []*unstructured.Unstructured
	for _, path := range paths {
		data, err := os.ReadFile(filepath.Join("..", "..", "config", path))
		Expect(err).NotTo(HaveOccurred())
		decoder := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(data), 4096)
		for {
			obj := &unstructured.Unstructured{}
			if err := decoder.Decode(&obj.Object); errors.Is(err, io.EOF) {
				break
			} else {
				Expect(err).NotTo(HaveOccurred(), path)
			}
			if len(obj.Object) > 0 {
				objs = append(objs, obj)
			}
		}
	}
	return objs
}

var _ = Describe("KubernetesUpgrade Controller", func() {
	// Creating either kind runs privileged Jobs on the nodes it covers. A
	// namespaced kind could be granted by a role confined to one namespace,
	// such as a tenant's namespace admin, which would make that role root on
	// every node.
	It("serves both kinds cluster-scoped, so only a ClusterRole can grant them", func() {
		for _, obj := range []client.Object{&upgradev1alpha1.KubernetesUpgrade{}, &upgradev1alpha1.NodeGroupUpgrade{}} {
			namespaced, err := k8sClient.IsObjectNamespaced(obj)
			Expect(err).NotTo(HaveOccurred())
			Expect(namespaced).To(BeFalse(), "%T is namespaced", obj)
		}
	})

	// The operator's account creates privileged pods and evicts any pod, so
	// what it may not do matters as much as what it may. A Job's pod runs as
	// any ServiceAccount of its namespace, and Leases decide whether a node
	// is alive and which kube-controller-manager leads.
	It("grants the operator Jobs and Leases only where it needs them", func() {
		ctx := context.Background()
		const (
			operatorNamespace = "kubernetes-upgrade-operator-system"
			account           = "kubernetes-upgrade-operator-controller-manager"
		)
		for _, ns := range []string{operatorNamespace, kubeadm.ExecutorNamespace} {
			if err := k8sClient.Create(ctx, &corev1.Namespace{Name: ns}); !apierrors.IsAlreadyExists(err) {
				Expect(err).NotTo(HaveOccurred())
			}
		}
		create := func(obj client.Object) {
			Expect(k8sClient.Create(ctx, obj)).To(Succeed())
			DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, obj))).To(Succeed()) })
		}
		subjects := []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: account, Namespace: operatorNamespace}}
		// config/default binds this to the operator's account and prefixes
		// its name.
		for _, obj := range configManifests("rbac/role.yaml") {
			obj.SetName("rbac-test-" + obj.GetName())
			ref := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: obj.GetKind(), Name: obj.GetName()}
			if obj.GetKind() == "ClusterRole" {
				create(obj)
				create(&rbacv1.ClusterRoleBinding{Name: obj.GetName(), Subjects: subjects, RoleRef: ref})
				continue
			}
			obj.SetNamespace(operatorNamespace)
			create(obj)
			create(&rbacv1.RoleBinding{Name: obj.GetName(), Namespace: operatorNamespace, Subjects: subjects, RoleRef: ref})
		}
		// These carry their own namespaces and bindings, and are applied as
		// they are.
		for _, obj := range configManifests("executor/executor_jobs_role.yaml", "executor/kubeadm_config_reader.yaml",
			"executor/leases_role.yaml") {
			create(obj)
		}

		allowed := func(verb, group, resource, namespace, name string) bool {
			review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
				User:   "system:serviceaccount:" + operatorNamespace + ":" + account,
				Groups: []string{"system:serviceaccounts", "system:serviceaccounts:" + operatorNamespace, "system:authenticated"},
				ResourceAttributes: &authorizationv1.ResourceAttributes{
					Verb: verb, Group: group, Resource: resource, Namespace: namespace, Name: name,
				},
			}}
			Expect(k8sClient.Create(ctx, review)).To(Succeed())
			return review.Status.Allowed
		}
		for _, verb := range []string{"get", "list", "watch", "create", "patch", "delete"} {
			Expect(allowed(verb, "batch", "jobs", kubeadm.ExecutorNamespace, "")).To(BeTrue(),
				"%s jobs in the executor namespace", verb)
		}
		for _, ns := range []string{"kube-system", "default", ""} {
			Expect(allowed("create", "batch", "jobs", ns, "")).To(BeFalse(), "create jobs in %q", ns)
		}
		// The leader-election Lease, named in cmd/main.go, and the upgrade
		// lease, both in kube-system for every install.
		Expect(allowed("create", "coordination.k8s.io", "leases", "kube-system", "")).To(BeTrue())
		for _, name := range []string{"e6f48364.ningendo7.github.io", UpgradeLeaseName} {
			for _, verb := range []string{"get", "update", "delete"} {
				Expect(allowed(verb, "coordination.k8s.io", "leases", "kube-system", name)).To(BeTrue(),
					"%s lease %s in kube-system", verb, name)
			}
		}
		for _, name := range []string{"kube-controller-manager", "kube-scheduler", ""} {
			Expect(allowed("update", "coordination.k8s.io", "leases", "kube-system", name)).To(BeFalse(),
				"update lease %q in kube-system", name)
		}
		for _, ns := range []string{operatorNamespace, "kube-node-lease", ""} {
			Expect(allowed("update", "coordination.k8s.io", "leases", ns, "")).To(BeFalse(), "update leases in %q", ns)
		}
		Expect(allowed("get", "", "pods/log", kubeadm.ExecutorNamespace, "")).To(BeTrue(), "read executor pod logs")
		for _, ns := range []string{"kube-system", "default", ""} {
			Expect(allowed("get", "", "pods/log", ns, "")).To(BeFalse(), "read pod logs in %q", ns)
		}
		Expect(allowed("get", "", "configmaps", "kube-system", "kubeadm-config")).To(BeTrue())
		Expect(allowed("get", "", "configmaps", "kube-system", "kube-proxy")).To(BeFalse())
	})

	Context("When discovering node groups across different providers", func() {

		ctx := context.Background()

		It("classifies nodes and creates one NodeGroupUpgrade child per discovered group", func() {
			// Compute a valid, one-minor-ahead target relative to the real
			// envtest apiserver's own reported version, so this test
			// doesn't silently break if the pinned envtest version changes.
			discoveryClient, err := discovery.NewDiscoveryClientForConfig(cfg)
			Expect(err).NotTo(HaveOccurred())
			serverVersion, err := discoveryClient.ServerVersion()
			Expect(err).NotTo(HaveOccurred())
			current, err := k8sutil.ParseVersion(serverVersion.GitVersion)
			Expect(err).NotTo(HaveOccurred())
			targetVersion := fmt.Sprintf("v%d.%d.0", int64(current.Major()), int64(current.Minor())+1)

			readyStatus := corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				NodeInfo:   corev1.NodeSystemInfo{KubeletVersion: serverVersion.GitVersion},
			}

			nodes := []*corev1.Node{
				{
					// Empty providerID + control-plane label -> Kubeadm, ControlPlane.
					Name:   "discovery-cp-1",
					Labels: map[string]string{k8sutil.ControlPlaneLabelKey: ""},
				},
				{
					// Empty providerID, no labels -> Kubeadm, Worker, group "workers".
					Name: "discovery-worker-1",
				},
				{
					// AWS providerID + EKS nodegroup label -> AWSEKSManagedNodeGroup, group "eks-ng-1".
					Name:   "discovery-eks-1",
					Labels: map[string]string{upgrade.EKSNodeGroupLabel: "ng-1"},
					Spec:   corev1.NodeSpec{ProviderID: "aws:///us-east-1a/i-0123456789abcdef0"},
				},
				// Nodes the operator cannot upgrade, which no group holds.
				{
					Name:   "discovery-windows-1",
					Labels: map[string]string{corev1.LabelOSStable: "windows"},
				},
				{
					Name:   "discovery-virtual-1",
					Labels: map[string]string{"type": "virtual-kubelet"},
				},
				{
					Name: "discovery-fargate-1",
					Labels: map[string]string{upgrade.EKSComputeTypeLabel: "fargate",
						upgrade.EKSNodeGroupLabel: "ng-1"},
					Spec: corev1.NodeSpec{ProviderID: "aws:///us-east-1a/fargate-ip-10-0-0-1"},
				},
			}

			for _, n := range nodes {
				Expect(k8sClient.Create(ctx, n)).To(Succeed())
				n.Status = readyStatus
				Expect(k8sClient.Status().Update(ctx, n)).To(Succeed())
			}
			DeferCleanup(func() {
				for _, n := range nodes {
					Expect(k8sClient.Delete(ctx, n)).To(Succeed())
				}
			})

			ku := &upgradev1alpha1.KubernetesUpgrade{
				Name: "discovery-test",
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: targetVersion},
			}
			Expect(k8sClient.Create(ctx, ku)).To(Succeed())
			DeferCleanup(func() {
				Expect(k8sClient.Delete(ctx, ku)).To(Succeed())
			})

			key := types.NamespacedName{Name: ku.Name}

			By("waiting for discovery to populate status.discoveredGroups")
			Eventually(func() int {
				var got upgradev1alpha1.KubernetesUpgrade
				if err := k8sClient.Get(ctx, key, &got); err != nil {
					return 0
				}
				return len(got.Status.DiscoveredGroups)
			}, 30*time.Second, 250*time.Millisecond).Should(Equal(3))

			var final upgradev1alpha1.KubernetesUpgrade
			Expect(k8sClient.Get(ctx, key, &final)).To(Succeed())

			byName := map[string]upgradev1alpha1.DiscoveredGroupStatus{}
			for _, g := range final.Status.DiscoveredGroups {
				byName[g.Name] = g
			}

			cp, ok := byName["control-plane"]
			Expect(ok).To(BeTrue(), "expected a control-plane group")
			Expect(cp.Provider).To(Equal(upgradev1alpha1.ProviderKubeadm))
			Expect(cp.Role).To(Equal(upgradev1alpha1.RoleControlPlane))
			Expect(cp.Strategy).To(Equal(upgradev1alpha1.StrategyInPlace))

			workers, ok := byName["workers"]
			Expect(ok).To(BeTrue(), "expected a workers group")
			Expect(workers.Provider).To(Equal(upgradev1alpha1.ProviderKubeadm))
			Expect(workers.Strategy).To(Equal(upgradev1alpha1.StrategyInPlace))

			eks, ok := byName["eks-ng-1"]
			Expect(ok).To(BeTrue(), "expected an eks-ng-1 group")
			Expect(eks.Provider).To(Equal(upgradev1alpha1.ProviderAWSEKSManagedNodeGroup))
			Expect(eks.Strategy).To(Equal(upgradev1alpha1.StrategyReplace))

			By("confirming a matching NodeGroupUpgrade child exists for each group")
			var children upgradev1alpha1.NodeGroupUpgradeList
			Expect(k8sClient.List(ctx, &children,
				client.MatchingLabels{parentLabelKey: ku.Name},
			)).To(Succeed())
			Expect(children.Items).To(HaveLen(3))
			for _, child := range children.Items {
				Expect(child.Spec.Nodes).NotTo(ContainElements("discovery-windows-1", "discovery-virtual-1",
					"discovery-fargate-1"), "group %s", child.Name)
			}

			By("confirming status counts the nodes the operator cannot upgrade")
			Expect(final.Status.ExcludedNodes).To(Equal([]upgradev1alpha1.ExcludedNodes{
				{Reason: upgradev1alpha1.ExclusionNotLinux, NodeCount: 1, Nodes: []string{"discovery-windows-1"}},
				{Reason: upgradev1alpha1.ExclusionVirtualKubelet, NodeCount: 1, Nodes: []string{"discovery-virtual-1"}},
				{Reason: upgradev1alpha1.ExclusionFargate, NodeCount: 1, Nodes: []string{"discovery-fargate-1"}},
			}))
		})
	})

	Context("When a target is more than one minor version ahead", func() {

		ctx := context.Background()

		It("drives every hop to completion, including control-plane-before-workers sequencing", func() {
			discoveryClient, err := discovery.NewDiscoveryClientForConfig(cfg)
			Expect(err).NotTo(HaveOccurred())
			serverVersion, err := discoveryClient.ServerVersion()
			Expect(err).NotTo(HaveOccurred())
			current, err := k8sutil.ParseVersion(serverVersion.GitVersion)
			Expect(err).NotTo(HaveOccurred())
			major := int64(current.Major())
			minor := int64(current.Minor())
			targetVersion := fmt.Sprintf("v%d.%d.0", major, minor+2) // 2 hops

			cpNode := &corev1.Node{
				Name:   "cycle-cp-1",
				Labels: map[string]string{k8sutil.ControlPlaneLabelKey: ""},
			}
			workerNode := &corev1.Node{Name: "cycle-worker-1"}
			testNodes := []*corev1.Node{cpNode, workerNode}

			for _, n := range testNodes {
				Expect(k8sClient.Create(ctx, n)).To(Succeed())
				n.Status = corev1.NodeStatus{
					Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
					NodeInfo:   corev1.NodeSystemInfo{KubeletVersion: serverVersion.GitVersion},
				}
				Expect(k8sClient.Status().Update(ctx, n)).To(Succeed())
			}
			DeferCleanup(func() {
				for _, n := range testNodes {
					Expect(k8sClient.Delete(ctx, n)).To(Succeed())
				}
			})

			ku := &upgradev1alpha1.KubernetesUpgrade{
				Name: "full-cycle-test",
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: targetVersion},
			}
			Expect(k8sClient.Create(ctx, ku)).To(Succeed())
			DeferCleanup(func() {
				Expect(k8sClient.Delete(ctx, ku)).To(Succeed())
			})

			key := types.NamespacedName{Name: ku.Name}

			// Nothing in this test simulates a real kubeadm/cloud upgrade -
			// the envtest suite's NodeGroupUpgrade controller uses a fake
			// adapter that always reports success instantly. But Verifying
			// still checks the real Node object's reported kubelet version
			// against the CURRENT hop's target, and nothing updates that
			// automatically. So this polling function does double duty:
			// it's both the Eventually condition AND the simulation of
			// "the adapter successfully upgraded the node," keeping both
			// synthetic nodes' reported version in sync with whichever hop
			// is currently active.
			Eventually(func(g Gomega) upgradev1alpha1.KubernetesUpgradePhase {
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, key, &got)).To(Succeed())

				if len(got.Status.StepPlan) > 0 && int(got.Status.CurrentStepIndex) < len(got.Status.StepPlan) {
					hopTarget := got.Status.StepPlan[got.Status.CurrentStepIndex].ToVersion
					for _, n := range testNodes {
						var live corev1.Node
						g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: n.Name}, &live)).To(Succeed())
						if live.Status.NodeInfo.KubeletVersion != hopTarget {
							live.Status.NodeInfo.KubeletVersion = hopTarget
							g.Expect(k8sClient.Status().Update(ctx, &live)).To(Succeed())
						}
					}
				}

				return got.Status.Phase
			}, 60*time.Second, 500*time.Millisecond).Should(Equal(upgradev1alpha1.PhaseComplete))

			var final upgradev1alpha1.KubernetesUpgrade
			Expect(k8sClient.Get(ctx, key, &final)).To(Succeed())
			Expect(final.Status.StepPlan).To(HaveLen(2), "expected exactly 2 single-minor hops")
			for _, step := range final.Status.StepPlan {
				Expect(step.CompletedAt).NotTo(BeNil(), "expected every hop to be marked completed")
			}

			// kubectl wait --for=condition=Ready and kstatus read these.
			Expect(meta.IsStatusConditionTrue(final.Status.Conditions, readyConditionType)).To(BeTrue())
			Expect(meta.FindStatusCondition(final.Status.Conditions, reconcilingConditionType)).To(BeNil())
			Expect(meta.FindStatusCondition(final.Status.Conditions, stalledConditionType)).To(BeNil())
			Expect(final.Status.ObservedGeneration).To(Equal(final.Generation))
			var children upgradev1alpha1.NodeGroupUpgradeList
			Expect(k8sClient.List(ctx, &children, client.MatchingLabels{parentLabelKey: ku.Name})).To(Succeed())
			Expect(children.Items).NotTo(BeEmpty())
			for _, child := range children.Items {
				Expect(meta.IsStatusConditionTrue(child.Status.Conditions, readyConditionType)).To(BeTrue(),
					"group %s is not Ready", child.Name)
			}

			// An edit to a finished upgrade changes nothing it does, but is
			// still taken in: tools that compare observedGeneration with
			// generation would otherwise wait on it for ever. A batch size
			// is a setting no step of a finished upgrade writes status for.
			final.Spec.Defaults = &upgradev1alpha1.UpgradeDefaults{BatchSize: ptr.To[int32](2)}
			Expect(k8sClient.Update(ctx, &final)).To(Succeed())
			Eventually(func(g Gomega) {
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, key, &got)).To(Succeed())
				g.Expect(got.Generation).To(BeNumerically(">", final.Status.ObservedGeneration))
				g.Expect(got.Status.ObservedGeneration).To(Equal(got.Generation))
				g.Expect(meta.IsStatusConditionTrue(got.Status.Conditions, readyConditionType)).To(BeTrue())
			}, 30*time.Second, 250*time.Millisecond).Should(Succeed())
		})
	})

	Context("When one group starts multiple minors behind another", func() {

		ctx := context.Background()

		It("never skips a minor version for the lagging group, even though the global step plan has only one hop", func() {
			// The bug: status.startingVersion (and so the global step
			// plan) comes from the apiserver's own version, not any
			// specific group's actual version. A control-plane node
			// already caught up to the apiserver looks like a single
			// one-minor hop to target; a worker group still several
			// minors behind must NOT be handed that same jump.
			discoveryClient, err := discovery.NewDiscoveryClientForConfig(cfg)
			Expect(err).NotTo(HaveOccurred())
			serverVersion, err := discoveryClient.ServerVersion()
			Expect(err).NotTo(HaveOccurred())
			current, err := k8sutil.ParseVersion(serverVersion.GitVersion)
			Expect(err).NotTo(HaveOccurred())
			major := int64(current.Major())
			minor := int64(current.Minor())
			Expect(minor).To(BeNumerically(">=", 2), "test needs room below the pinned envtest version")

			targetVersion := fmt.Sprintf("v%d.%d.0", major, minor+1) // one hop from the apiserver's own version

			cpNode := &corev1.Node{
				Name:   "skew-cp-1",
				Labels: map[string]string{k8sutil.ControlPlaneLabelKey: ""},
			}
			laggingWorker := &corev1.Node{Name: "skew-worker-1"}
			testNodes := []*corev1.Node{cpNode, laggingWorker}

			statuses := map[string]string{
				cpNode.Name:        serverVersion.GitVersion,                // already caught up: v(minor)
				laggingWorker.Name: fmt.Sprintf("v%d.%d.0", major, minor-2), // two minors behind
			}
			for _, n := range testNodes {
				Expect(k8sClient.Create(ctx, n)).To(Succeed())
				n.Status = corev1.NodeStatus{
					Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
					NodeInfo:   corev1.NodeSystemInfo{KubeletVersion: statuses[n.Name]},
				}
				Expect(k8sClient.Status().Update(ctx, n)).To(Succeed())
			}
			DeferCleanup(func() {
				for _, n := range testNodes {
					Expect(k8sClient.Delete(ctx, n)).To(Succeed())
				}
			})

			ku := &upgradev1alpha1.KubernetesUpgrade{
				Name: "skew-test",
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: targetVersion},
			}
			Expect(k8sClient.Create(ctx, ku)).To(Succeed())
			DeferCleanup(func() {
				Expect(k8sClient.Delete(ctx, ku)).To(Succeed())
			})

			key := types.NamespacedName{Name: ku.Name}
			cpChildKey := types.NamespacedName{Name: childName(ku.Name, "control-plane")}
			workersChildKey := types.NamespacedName{Name: childName(ku.Name, "workers")}

			seenWorkerTargets := map[string]bool{}

			// Same double-duty simulation as the multi-hop test above,
			// but per-group rather than per-global-hop: each group's
			// child can be asking for a different intermediate version
			// at the same time, since the lagging group needs more
			// passes than the caught-up one.
			Eventually(func(g Gomega) upgradev1alpha1.KubernetesUpgradePhase {
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, key, &got)).To(Succeed())

				for nodeName, childKey := range map[string]types.NamespacedName{
					cpNode.Name:        cpChildKey,
					laggingWorker.Name: workersChildKey,
				} {
					var child upgradev1alpha1.NodeGroupUpgrade
					if err := k8sClient.Get(ctx, childKey, &child); err != nil {
						continue
					}
					if nodeName == laggingWorker.Name {
						seenWorkerTargets[child.Spec.TargetVersion] = true
					}
					var live corev1.Node
					g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &live)).To(Succeed())
					if live.Status.NodeInfo.KubeletVersion != child.Spec.TargetVersion {
						live.Status.NodeInfo.KubeletVersion = child.Spec.TargetVersion
						g.Expect(k8sClient.Status().Update(ctx, &live)).To(Succeed())
					}
				}

				return got.Status.Phase
			}, 90*time.Second, 250*time.Millisecond).Should(Equal(upgradev1alpha1.PhaseComplete))

			// The core assertion: the lagging worker group must have been
			// driven through its OWN intermediate waypoint(s), never
			// handed the final target directly from two minors behind.
			// The waypoint's patch is the newest pinned one for that minor,
			// so only the minor is asserted.
			intermediateMinor := fmt.Sprintf("v%d.%d.", major, minor-1)
			Expect(slices.ContainsFunc(slices.Collect(maps.Keys(seenWorkerTargets)), func(v string) bool {
				return strings.HasPrefix(v, intermediateMinor)
			})).To(BeTrue(),
				"expected the lagging worker group to pass through its own one-minor waypoint %sx, saw targets %v",
				intermediateMinor, seenWorkerTargets)
			Expect(seenWorkerTargets).To(HaveKey(targetVersion),
				"expected the lagging worker group to eventually reach the real target %q, saw targets %v",
				targetVersion, seenWorkerTargets)

			var laggingLive corev1.Node
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: laggingWorker.Name}, &laggingLive)).To(Succeed())
			Expect(laggingLive.Status.NodeInfo.KubeletVersion).To(Equal(targetVersion))
		})
	})

	Context("When the target equals the apiservers own version but a group is behind it", func() {

		ctx := context.Background()

		It("still drives the lagging group forward instead of short-circuiting to Complete", func() {
			// The bug: status.startingVersion (and whether there is
			// anything to do at all) was decided purely by comparing the
			// apiservers own version against the target - if they already
			// matched, reconcileDiscovering returned Complete immediately,
			// without ever listing nodes or discovering groups. A real
			// cluster where the control plane already sits at the target
			// but a worker group does not (e.g. right after upgrading the
			// control plane first) hit exactly this: the KubernetesUpgrade
			// reported "already at the target version" while a real node
			// sat two minors behind.
			discoveryClient, err := discovery.NewDiscoveryClientForConfig(cfg)
			Expect(err).NotTo(HaveOccurred())
			serverVersion, err := discoveryClient.ServerVersion()
			Expect(err).NotTo(HaveOccurred())
			current, err := k8sutil.ParseVersion(serverVersion.GitVersion)
			Expect(err).NotTo(HaveOccurred())
			major := int64(current.Major())
			minor := int64(current.Minor())
			Expect(minor).To(BeNumerically(">=", 2), "test needs room below the pinned envtest version")

			targetVersion := serverVersion.GitVersion // deliberately NOT ahead of the apiserver

			laggingWorker := &corev1.Node{Name: "already-at-target-worker-1"}
			Expect(k8sClient.Create(ctx, laggingWorker)).To(Succeed())
			laggingWorker.Status = corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				NodeInfo:   corev1.NodeSystemInfo{KubeletVersion: fmt.Sprintf("v%d.%d.0", major, minor-2)},
			}
			Expect(k8sClient.Status().Update(ctx, laggingWorker)).To(Succeed())
			DeferCleanup(func() {
				Expect(k8sClient.Delete(ctx, laggingWorker)).To(Succeed())
			})

			ku := &upgradev1alpha1.KubernetesUpgrade{
				Name: "already-at-target-test",
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: targetVersion},
			}
			Expect(k8sClient.Create(ctx, ku)).To(Succeed())
			DeferCleanup(func() {
				Expect(k8sClient.Delete(ctx, ku)).To(Succeed())
			})

			key := types.NamespacedName{Name: ku.Name}
			workersChildKey := types.NamespacedName{Name: childName(ku.Name, "workers")}

			Eventually(func(g Gomega) upgradev1alpha1.KubernetesUpgradePhase {
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, key, &got)).To(Succeed())

				var child upgradev1alpha1.NodeGroupUpgrade
				if err := k8sClient.Get(ctx, workersChildKey, &child); err == nil {
					var live corev1.Node
					g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: laggingWorker.Name}, &live)).To(Succeed())
					if live.Status.NodeInfo.KubeletVersion != child.Spec.TargetVersion {
						live.Status.NodeInfo.KubeletVersion = child.Spec.TargetVersion
						g.Expect(k8sClient.Status().Update(ctx, &live)).To(Succeed())
					}
				}

				return got.Status.Phase
			}, 60*time.Second, 250*time.Millisecond).Should(Equal(upgradev1alpha1.PhaseComplete))

			var final upgradev1alpha1.KubernetesUpgrade
			Expect(k8sClient.Get(ctx, key, &final)).To(Succeed())
			Expect(final.Status.Message).NotTo(Equal("cluster is already at the target version"),
				"expected the lagging group to actually be driven forward, not short-circuited")

			var finalNode corev1.Node
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: laggingWorker.Name}, &finalNode)).To(Succeed())
			Expect(finalNode.Status.NodeInfo.KubeletVersion).To(Equal(targetVersion))
		})
	})

	Context("When one group is already at the final target while another needs multiple hops", func() {

		ctx := context.Background()

		It("never asks the already-finished group to regress to an earlier hop", func() {
			// A group already strictly AHEAD of a hop's target (like a
			// control-plane group that finished a previous run entirely)
			// must keep its version. Handing it the hop's target would be
			// a downgrade instruction, re-pointing an upgraded control
			// plane at an earlier intermediate version while a lagging
			// worker group climbs through its own waypoints.
			discoveryClient, err := discovery.NewDiscoveryClientForConfig(cfg)
			Expect(err).NotTo(HaveOccurred())
			serverVersion, err := discoveryClient.ServerVersion()
			Expect(err).NotTo(HaveOccurred())
			current, err := k8sutil.ParseVersion(serverVersion.GitVersion)
			Expect(err).NotTo(HaveOccurred())
			major := int64(current.Major())
			minor := int64(current.Minor())
			Expect(minor).To(BeNumerically(">=", 2), "test needs room below the pinned envtest version")

			targetVersion := fmt.Sprintf("v%d.%d.0", major, minor+1) // one hop above the apiserver

			cpNode := &corev1.Node{
				Name:   "finished-cp-1",
				Labels: map[string]string{k8sutil.ControlPlaneLabelKey: ""},
			}
			laggingWorker := &corev1.Node{Name: "climbing-worker-1"}
			testNodes := []*corev1.Node{cpNode, laggingWorker}

			statuses := map[string]string{
				cpNode.Name:        targetVersion,                           // already fully done
				laggingWorker.Name: fmt.Sprintf("v%d.%d.0", major, minor-2), // needs multiple hops
			}
			for _, n := range testNodes {
				Expect(k8sClient.Create(ctx, n)).To(Succeed())
				n.Status = corev1.NodeStatus{
					Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
					NodeInfo:   corev1.NodeSystemInfo{KubeletVersion: statuses[n.Name]},
				}
				Expect(k8sClient.Status().Update(ctx, n)).To(Succeed())
			}
			DeferCleanup(func() {
				for _, n := range testNodes {
					Expect(k8sClient.Delete(ctx, n)).To(Succeed())
				}
			})

			ku := &upgradev1alpha1.KubernetesUpgrade{
				Name: "no-regression-test",
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: targetVersion},
			}
			Expect(k8sClient.Create(ctx, ku)).To(Succeed())
			DeferCleanup(func() {
				Expect(k8sClient.Delete(ctx, ku)).To(Succeed())
			})

			key := types.NamespacedName{Name: ku.Name}
			cpChildKey := types.NamespacedName{Name: childName(ku.Name, "control-plane")}
			workersChildKey := types.NamespacedName{Name: childName(ku.Name, "workers")}

			seenCPTargets := map[string]bool{}

			Eventually(func(g Gomega) upgradev1alpha1.KubernetesUpgradePhase {
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, key, &got)).To(Succeed())

				for nodeName, childKey := range map[string]types.NamespacedName{
					cpNode.Name:        cpChildKey,
					laggingWorker.Name: workersChildKey,
				} {
					var child upgradev1alpha1.NodeGroupUpgrade
					if err := k8sClient.Get(ctx, childKey, &child); err != nil {
						continue
					}
					if nodeName == cpNode.Name {
						seenCPTargets[child.Spec.TargetVersion] = true
					}
					var live corev1.Node
					g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &live)).To(Succeed())
					if live.Status.NodeInfo.KubeletVersion != child.Spec.TargetVersion {
						live.Status.NodeInfo.KubeletVersion = child.Spec.TargetVersion
						g.Expect(k8sClient.Status().Update(ctx, &live)).To(Succeed())
					}
				}

				return got.Status.Phase
			}, 90*time.Second, 250*time.Millisecond).Should(Equal(upgradev1alpha1.PhaseComplete))

			Expect(seenCPTargets).To(Equal(map[string]bool{targetVersion: true}),
				"expected the already-finished control-plane group to only ever be asked for the final target, never an earlier hop; saw %v", seenCPTargets)

			var finalCPNode corev1.Node
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: cpNode.Name}, &finalCPNode)).To(Succeed())
			Expect(finalCPNode.Status.NodeInfo.KubeletVersion).To(Equal(targetVersion),
				"the already-finished control-plane group must not have been regressed")
		})
	})

	Context("When the requested target cannot or must not be reached", func() {

		ctx := context.Background()

		createNodeAtServerVersion := func(name string) {
			_, _, version := serverMinor()
			node := &corev1.Node{Name: name}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())
			node.Status = corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				NodeInfo:   corev1.NodeSystemInfo{KubeletVersion: version},
			}
			Expect(k8sClient.Status().Update(ctx, node)).To(Succeed())
			DeferCleanup(func() {
				Expect(k8sClient.Delete(ctx, node)).To(Succeed())
			})
		}

		expectSpecFailedWith := func(name string, spec upgradev1alpha1.KubernetesUpgradeSpec, wantMessage string) {
			ku := &upgradev1alpha1.KubernetesUpgrade{Name: name, Spec: spec}
			Expect(k8sClient.Create(ctx, ku)).To(Succeed())
			DeferCleanup(func() {
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, ku))).To(Succeed())
			})
			Eventually(func(g Gomega) {
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got)).To(Succeed())
				g.Expect(got.Status.Phase).To(Equal(upgradev1alpha1.PhaseFailed))
				g.Expect(got.Status.Message).To(ContainSubstring(wantMessage))
				g.Expect(got.Status.DiscoveredGroups).To(BeEmpty(), "nothing may be planned for an unreachable target")
				// A failed upgrade waits for a person, which tools reading
				// kstatus report as a failure rather than as still running.
				stalled := meta.FindStatusCondition(got.Status.Conditions, stalledConditionType)
				g.Expect(stalled).NotTo(BeNil())
				g.Expect(stalled.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(stalled.Message).To(ContainSubstring(wantMessage))
				g.Expect(meta.IsStatusConditionFalse(got.Status.Conditions, readyConditionType)).To(BeTrue())
				g.Expect(meta.FindStatusCondition(got.Status.Conditions, reconcilingConditionType)).To(BeNil())
			}, 30*time.Second, 250*time.Millisecond).Should(Succeed())

			var children upgradev1alpha1.NodeGroupUpgradeList
			Expect(k8sClient.List(ctx, &children,
				client.MatchingLabels{parentLabelKey: ku.Name})).To(Succeed())
			Expect(children.Items).To(BeEmpty())

			// A failed upgrade holds back the next one until it is deleted.
			Expect(k8sClient.Delete(ctx, ku)).To(Succeed())
			Eventually(func() bool {
				return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &upgradev1alpha1.KubernetesUpgrade{}))
			}, 30*time.Second, 250*time.Millisecond).Should(BeTrue())
		}
		expectFailedWith := func(name, target, wantMessage string) {
			expectSpecFailedWith(name, upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: target}, wantMessage)
		}

		It("fails a downgrade before touching any node", func() {
			createNodeAtServerVersion("downgrade-node")
			major, minor, _ := serverMinor()
			expectFailedWith("downgrade-test", fmt.Sprintf("v%d.%d.0", major, minor-1),
				"downgrades are not supported")
		})

		It("fails a target implausibly many minor versions ahead", func() {
			createNodeAtServerVersion("far-ahead-node")
			major, minor, _ := serverMinor()
			expectFailedWith("far-ahead-test", fmt.Sprintf("v%d.%d.0", major, minor+6), "minor versions ahead")
		})

		// The target version ends up in download URLs and in Job labels, and
		// the parent's name in its children's labels; a value the operator
		// cannot use must be refused when it is written, not found later as
		// a reconcile error no one sees.
		It("refuses input it could never act on when it is written", func() {
			create := func(name string, mutate func(*upgradev1alpha1.KubernetesUpgrade)) error {
				ku := &upgradev1alpha1.KubernetesUpgrade{
					Name: name,
					Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.36.7", Paused: true},
				}
				mutate(ku)
				err := k8sClient.Create(ctx, ku)
				if err == nil {
					// Names are reused, and the controller's finalizer keeps a
					// deleted upgrade until it has been reconciled.
					Expect(k8sClient.Delete(ctx, ku)).To(Succeed())
					Eventually(func() bool {
						return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &upgradev1alpha1.KubernetesUpgrade{}))
					}, 30*time.Second, 250*time.Millisecond).Should(BeTrue())
				}
				return err
			}
			for _, v := range []string{"v1.36.7", "1.36.7"} {
				Expect(create("version-ok", func(ku *upgradev1alpha1.KubernetesUpgrade) {
					ku.Spec.TargetVersion = v
				})).To(Succeed(), "targetVersion %q", v)
			}
			for _, v := range []string{"v1.36.7 ", "v1.36.7/../../x", "v1.36.7foo", "v01.36.7", "v1.36.7+build.1", "v1.36.7-", "v1.36", "v1.36.0-rc.1", "v1.36.0-alpha.2"} {
				Expect(create("version-bad", func(ku *upgradev1alpha1.KubernetesUpgrade) {
					ku.Spec.TargetVersion = v
				})).To(MatchError(ContainSubstring("targetVersion")), "targetVersion %q", v)
			}

			Expect(create(strings.Repeat("k", 63), func(*upgradev1alpha1.KubernetesUpgrade) {})).To(Succeed())
			Expect(create(strings.Repeat("k", 64), func(*upgradev1alpha1.KubernetesUpgrade) {})).
				To(MatchError(ContainSubstring("63 characters")))
		})

		// A kubelet must never be a newer minor than the API server it talks
		// to. An upgrade that leaves the control plane out cannot bring it
		// along, so it must not take workers past it either.
		It("fails when workers would pass a control plane the upgrade leaves out", func() {
			v := clusterVersions()
			createTestNode("skew-cp", true, v.old, "")
			createTestNode("skew-worker", false, v.old, "")
			workersOnly := &upgradev1alpha1.UpgradeScope{NodeSelector: &metav1.LabelSelector{
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{Key: k8sutil.ControlPlaneLabelKey, Operator: metav1.LabelSelectorOpDoesNotExist},
				},
			}}
			expectSpecFailedWith("skew-scope-test", upgradev1alpha1.KubernetesUpgradeSpec{
				TargetVersion: v.target, Scope: workersOnly,
			}, "control-plane node skew-cp")
			skip := true
			expectSpecFailedWith("skew-skip-test", upgradev1alpha1.KubernetesUpgradeSpec{
				TargetVersion:  v.target,
				GroupOverrides: []upgradev1alpha1.NodeGroupOverride{{GroupName: upgrade.ControlPlaneGroupName, Skip: &skip}},
			}, "control-plane node skew-cp")
		})

		It("fails when the target would leave a worker it cannot upgrade too far behind the control plane", func() {
			v := clusterVersions()
			target, err := k8sutil.ParseVersion(v.target)
			Expect(err).NotTo(HaveOccurred())
			fourBehind := fmt.Sprintf("v%d.%d.0", target.Major(), target.Minor()-4)
			createTestNode("lag-cp", true, v.old, "")
			createTestNode("lag-windows", false, fourBehind, "")
			var windows corev1.Node
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "lag-windows"}, &windows)).To(Succeed())
			windows.Labels = map[string]string{corev1.LabelOSStable: "windows"}
			Expect(k8sClient.Update(ctx, &windows)).To(Succeed())

			expectSpecFailedWith("lag-test", upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: v.target},
				"more than 3 minor versions past node lag-windows (kubelet "+fourBehind+"), which this upgrade "+
					"leaves out as a node the operator cannot upgrade (NotLinux)")
		})

		It("upgrades workers alone once the control plane is already at the target", func() {
			v := clusterVersions()
			createTestNode("ahead-cp", true, v.target, "")
			createTestNode("ahead-worker", false, v.old, "")
			ku := &upgradev1alpha1.KubernetesUpgrade{
				Name: "workers-alone-test",
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{
					TargetVersion: v.target,
					Scope: &upgradev1alpha1.UpgradeScope{NodeSelector: &metav1.LabelSelector{
						MatchExpressions: []metav1.LabelSelectorRequirement{
							{Key: k8sutil.ControlPlaneLabelKey, Operator: metav1.LabelSelectorOpDoesNotExist},
						},
					}},
				},
			}
			Expect(k8sClient.Create(ctx, ku)).To(Succeed())
			DeferCleanup(func() {
				Expect(client.IgnoreNotFound(k8sClient.Delete(context.Background(), ku))).To(Succeed())
			})
			sim := newUpgradeSim(ku.Name)
			Eventually(func(g Gomega) upgradev1alpha1.KubernetesUpgradePhase {
				sim.observe(g)
				sim.step(g)
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got)).To(Succeed())
				g.Expect(got.Status.Phase).NotTo(Equal(upgradev1alpha1.PhaseFailed), "upgrade failed: %s", got.Status.Message)
				return got.Status.Phase
			}, 60*time.Second, 250*time.Millisecond).Should(Equal(upgradev1alpha1.PhaseComplete))
			Expect(kubeletVersion("ahead-worker")).To(Equal(v.target))
		})

		// Past its deadline an upgrade runs no prechecks, so its etcd
		// snapshot is taken just before the first batch, and a group
		// finishes the batch it has under way but starts no other. A group
		// held back waits for nothing but an edit to its upgrade, so
		// removing the deadline must reach it.
		It("starts no batch past its deadline, and goes on once the deadline is removed", func() {
			v := clusterVersions()
			createTestNode("deadline-cp", true, v.target, "")
			createTestNode("deadline-worker-a", false, v.old, "")
			createTestNode("deadline-worker-b", false, v.old, "")
			ku := &upgradev1alpha1.KubernetesUpgrade{
				Name: "deadline-test",
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{
					TargetVersion: v.target,
					Deadline:      &metav1.Time{Time: time.Now().Add(-time.Minute)},
					Defaults:      &upgradev1alpha1.UpgradeDefaults{BatchSize: ptr.To(int32(1))},
					Scope: &upgradev1alpha1.UpgradeScope{NodeSelector: &metav1.LabelSelector{
						MatchExpressions: []metav1.LabelSelectorRequirement{
							{Key: k8sutil.ControlPlaneLabelKey, Operator: metav1.LabelSelectorOpDoesNotExist},
						},
					}},
				},
			}
			Expect(k8sClient.Create(ctx, ku)).To(Succeed())
			DeferCleanup(func() {
				Expect(client.IgnoreNotFound(k8sClient.Delete(context.Background(), ku))).To(Succeed())
			})
			sim := newUpgradeSim(ku.Name)
			setDeadline := func(deadline *metav1.Time) {
				Eventually(func() error {
					var got upgradev1alpha1.KubernetesUpgrade
					if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got); err != nil {
						return err
					}
					got.Spec.Deadline = deadline
					return k8sClient.Update(ctx, &got)
				}, 10*time.Second, 250*time.Millisecond).Should(Succeed())
			}
			upgradeHalted := func(g Gomega) upgradev1alpha1.KubernetesUpgrade {
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got)).To(Succeed())
				cond := meta.FindStatusCondition(got.Status.Conditions, haltedConditionType)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Reason).To(Equal(upgrade.DeadlinePassedReason))
				return got
			}
			untouched := func(g Gomega, name string) {
				var node corev1.Node
				g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: name}, &node)).To(Succeed())
				g.Expect(node.Spec.Unschedulable).To(BeFalse(), name)
				g.Expect(node.Status.NodeInfo.KubeletVersion).To(Equal(v.old), name)
			}

			Eventually(func(g Gomega) {
				got := upgradeHalted(g)
				g.Expect(got.Status.Phase).To(Equal(upgradev1alpha1.PhasePrechecks))
			}, 30*time.Second, 250*time.Millisecond).Should(Succeed())
			Consistently(func(g Gomega) {
				got := upgradeHalted(g)
				g.Expect(got.Status.Phase).To(Equal(upgradev1alpha1.PhasePrechecks))
				g.Expect(meta.FindStatusCondition(got.Status.Conditions, preflightConditionType)).To(BeNil())
				untouched(g, "deadline-worker-a")
				untouched(g, "deadline-worker-b")
			}, 2*time.Second, 250*time.Millisecond).Should(Succeed())

			setDeadline(nil)
			first, second := "", ""
			Eventually(func(g Gomega) {
				sim.observe(g)
				switch {
				case sim.awaitingUpgrade(g, "deadline-worker-a"):
					first, second = "deadline-worker-a", "deadline-worker-b"
				case sim.awaitingUpgrade(g, "deadline-worker-b"):
					first, second = "deadline-worker-b", "deadline-worker-a"
				}
				g.Expect(first).NotTo(BeEmpty(), "no batch under way")
			}, 30*time.Second, 250*time.Millisecond).Should(Succeed())
			setDeadline(&metav1.Time{Time: time.Now().Add(-time.Minute)})
			Eventually(func(g Gomega) {
				sim.observe(g)
				sim.step(g)
				g.Expect(upgradeHalted(g).Status.Phase).To(Equal(upgradev1alpha1.PhaseWorkersUpgrade))
				var group upgradev1alpha1.NodeGroupUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: ku.Name + "-workers"}, &group)).To(Succeed())
				cond := meta.FindStatusCondition(group.Status.Conditions, haltedConditionType)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Reason).To(Equal(upgrade.DeadlinePassedReason))
				g.Expect(activeBatch(group.Status.NodeProgress)).To(BeEmpty())
				g.Expect(kubeletVersion(first)).To(Equal(v.target))
			}, 30*time.Second, 250*time.Millisecond).Should(Succeed())
			Consistently(func(g Gomega) {
				sim.observe(g)
				sim.step(g)
				untouched(g, second)
			}, 3*time.Second, 250*time.Millisecond).Should(Succeed())

			setDeadline(nil)
			Eventually(func(g Gomega) upgradev1alpha1.KubernetesUpgradePhase {
				sim.observe(g)
				sim.step(g)
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got)).To(Succeed())
				g.Expect(got.Status.Phase).NotTo(Equal(upgradev1alpha1.PhaseFailed), "upgrade failed: %s", got.Status.Message)
				return got.Status.Phase
			}, 60*time.Second, 250*time.Millisecond).Should(Equal(upgradev1alpha1.PhaseComplete))
			Expect(kubeletVersion(second)).To(Equal(v.target))
			var got upgradev1alpha1.KubernetesUpgrade
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got)).To(Succeed())
			Expect(meta.FindStatusCondition(got.Status.Conditions, haltedConditionType)).To(BeNil())
		})

		// A skipped group stays at the old version on purpose, so the final
		// check must not count it as a group still to catch up, or the
		// upgrade cycles back through every phase forever.
		It("completes when a group it skips stays at the old version", func() {
			v := clusterVersions()
			createTestNode("skipped-cp", true, v.old, "")
			createTestNode("skipped-worker", false, v.old, "")
			skip := true
			ku := &upgradev1alpha1.KubernetesUpgrade{
				Name: "skip-workers-test",
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{
					TargetVersion:  v.target,
					GroupOverrides: []upgradev1alpha1.NodeGroupOverride{{GroupName: "workers", Skip: &skip}},
				},
			}
			Expect(k8sClient.Create(ctx, ku)).To(Succeed())
			DeferCleanup(func() {
				Expect(client.IgnoreNotFound(k8sClient.Delete(context.Background(), ku))).To(Succeed())
			})
			sim := newUpgradeSim(ku.Name)
			Eventually(func(g Gomega) upgradev1alpha1.KubernetesUpgradePhase {
				sim.observe(g)
				sim.step(g)
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got)).To(Succeed())
				g.Expect(got.Status.Phase).NotTo(Equal(upgradev1alpha1.PhaseFailed), "upgrade failed: %s", got.Status.Message)
				return got.Status.Phase
			}, 60*time.Second, 250*time.Millisecond).Should(Equal(upgradev1alpha1.PhaseComplete))
			Expect(kubeletVersion("skipped-cp")).To(Equal(v.target))
			Expect(kubeletVersion("skipped-worker")).To(Equal(v.old))
		})

		// With nothing to upgrade, every phase passes trivially and the
		// upgrade would end Complete, "upgraded to" a version no node runs:
		// a mistyped selector would look like a finished upgrade.
		It("fails when its scope or overrides leave no node to upgrade", func() {
			v := clusterVersions()
			createTestNode("empty-scope-worker", false, v.old, "")
			expectSpecFailedWith("empty-scope-test", upgradev1alpha1.KubernetesUpgradeSpec{
				TargetVersion: v.target,
				Scope: &upgradev1alpha1.UpgradeScope{NodeSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"pool": "no-such-pool"},
				}},
			}, "spec.scope.nodeSelector matches no nodes")
			skip := true
			expectSpecFailedWith("all-skipped-test", upgradev1alpha1.KubernetesUpgradeSpec{
				TargetVersion:  v.target,
				GroupOverrides: []upgradev1alpha1.NodeGroupOverride{{GroupName: "workers", Skip: &skip}},
			}, "every node group is skipped")
		})

		// Edits reach running groups, so a malformed maxUnavailable is
		// refused when it is written where the schema can afford the check:
		// in a running group it would fail every attempt to pick the next
		// batch. The check costs too much on each groupOverrides entry, so
		// there a malformed one fails the upgrade before it plans anything.
		It("rejects a malformed maxUnavailable", func() {
			createNodeAtServerVersion("max-unavailable-node")
			major, minor, _ := serverMinor()
			target := fmt.Sprintf("v%d.%d.0", major, minor+1)
			expectSpecFailedWith("bad-override-test", upgradev1alpha1.KubernetesUpgradeSpec{
				TargetVersion: target,
				GroupOverrides: []upgradev1alpha1.NodeGroupOverride{
					{GroupName: "workers", MaxUnavailable: ptr.To(intstr.FromString("150%"))}},
			}, `spec.groupOverrides[workers]: maxUnavailable "150%"`)
			for name, spec := range map[string]upgradev1alpha1.KubernetesUpgradeSpec{
				"bad-default-test": {TargetVersion: target,
					Defaults: &upgradev1alpha1.UpgradeDefaults{MaxUnavailable: ptr.To(intstr.FromString("50"))}},
				"bad-count-test": {TargetVersion: target,
					Defaults: &upgradev1alpha1.UpgradeDefaults{MaxUnavailable: ptr.To(intstr.FromInt32(-1))}},
			} {
				err := k8sClient.Create(ctx, &upgradev1alpha1.KubernetesUpgrade{Name: name, Spec: spec})
				Expect(err).To(HaveOccurred(), name)
				Expect(err.Error()).To(ContainSubstring("maxUnavailable must be a count of 0 or more"), name)
			}
			for _, v := range []intstr.IntOrString{intstr.FromInt32(0), intstr.FromInt32(3), intstr.FromString("100%"),
				intstr.FromString("5%")} {
				ku := &upgradev1alpha1.KubernetesUpgrade{Name: "good-max-unavailable-test", Spec: upgradev1alpha1.KubernetesUpgradeSpec{
					TargetVersion: target, Paused: true, Defaults: &upgradev1alpha1.UpgradeDefaults{MaxUnavailable: &v}}}
				Expect(k8sClient.Create(ctx, ku)).To(Succeed(), v.String())
				Expect(k8sClient.Delete(ctx, ku)).To(Succeed())
				Eventually(func() bool {
					return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &upgradev1alpha1.KubernetesUpgrade{}))
				}, 30*time.Second, 250*time.Millisecond).Should(BeTrue())
			}
		})

		// A time zone is looked up only when the window is used, so one the
		// database does not have fails the upgrade before it plans
		// anything; the rest of a window the schema refuses when written.
		It("rejects a maintenance window it cannot use", func() {
			createNodeAtServerVersion("window-node")
			major, minor, _ := serverMinor()
			target := fmt.Sprintf("v%d.%d.0", major, minor+1)
			at := func(zone, start string, d time.Duration, days ...upgradev1alpha1.Weekday) *upgradev1alpha1.MaintenanceWindow {
				return &upgradev1alpha1.MaintenanceWindow{TimeZone: zone, Windows: []upgradev1alpha1.TimeWindow{{
					Days: days, Start: start, DurationMinutes: int32(d / time.Minute)}}}
			}
			expectSpecFailedWith("bad-zone-test", upgradev1alpha1.KubernetesUpgradeSpec{
				TargetVersion: target, MaintenanceWindow: at("Nowhere/Town", "22:00", time.Hour, "Sat"),
			}, `spec.maintenanceWindow: timeZone "Nowhere/Town"`)

			for name, tc := range map[string]struct {
				window *upgradev1alpha1.MaintenanceWindow
				want   string
			}{
				"bad-start-test":     {at("", "24:00", time.Hour, "Sat"), "spec.maintenanceWindow.windows[0].start"},
				"short-start-test":   {at("", "2:00", time.Hour, "Sat"), "spec.maintenanceWindow.windows[0].start"},
				"short-window-test":  {at("", "22:00", 30*time.Second, "Sat"), "spec.maintenanceWindow.windows[0].durationMinutes"},
				"long-window-test":   {at("", "22:00", 169*time.Hour, "Sat"), "should be less than or equal to 10080"},
				"bad-day-test":       {at("", "22:00", time.Hour, "Saturday"), "spec.maintenanceWindow.windows[0].days[0]"},
				"no-day-test":        {at("", "22:00", time.Hour), "spec.maintenanceWindow.windows[0].days"},
				"repeated-day-test":  {at("", "22:00", time.Hour, "Sat", "Sat"), "Duplicate value"},
				"no-window-test":     {&upgradev1alpha1.MaintenanceWindow{}, "spec.maintenanceWindow.windows"},
				"bad-zone-name-test": {at("Europe/Berlin; rm", "22:00", time.Hour, "Sat"), "spec.maintenanceWindow.timeZone"},
			} {
				err := k8sClient.Create(ctx, &upgradev1alpha1.KubernetesUpgrade{Name: name,
					Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: target, MaintenanceWindow: tc.window}})
				Expect(err).To(HaveOccurred(), name)
				Expect(err.Error()).To(ContainSubstring(tc.want), name)
			}
			ku := &upgradev1alpha1.KubernetesUpgrade{Name: "good-window-test", Spec: upgradev1alpha1.KubernetesUpgradeSpec{
				TargetVersion: target, Paused: true, MaintenanceWindow: at("America/Argentina/Buenos_Aires", "00:00",
					168*time.Hour, "Mon", "Sun"),
				Deadline: &metav1.Time{Time: time.Now().Add(time.Hour)}}}
			Expect(k8sClient.Create(ctx, ku)).To(Succeed())
			Expect(k8sClient.Delete(ctx, ku)).To(Succeed())
			Eventually(func() bool {
				return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &upgradev1alpha1.KubernetesUpgrade{}))
			}, 30*time.Second, 250*time.Millisecond).Should(BeTrue())
		})

		It("rejects drain and batch settings that defeat their purpose", func() {
			major, minor, _ := serverMinor()
			target := fmt.Sprintf("v%d.%d.0", major, minor+1)
			for name, tc := range map[string]struct {
				defaults  *upgradev1alpha1.UpgradeDefaults
				overrides []upgradev1alpha1.NodeGroupOverride
				want      string
			}{
				"no-batch-test": {defaults: &upgradev1alpha1.UpgradeDefaults{BatchSize: ptr.To(int32(0))},
					want: "spec.defaults.batchSize in body should be greater than or equal to 1"},
				"no-override-batch-test": {overrides: []upgradev1alpha1.NodeGroupOverride{
					{GroupName: "workers", BatchSize: ptr.To(int32(0))}},
					want: "batchSize in body should be greater than or equal to 1"},
				"no-drain-wait-test": {defaults: &upgradev1alpha1.UpgradeDefaults{DrainTimeoutSeconds: ptr.To(int32(0))},
					want: "spec.defaults.drainTimeoutSeconds in body should be greater than or equal to 1"},
				"short-forced-drain-test": {defaults: &upgradev1alpha1.UpgradeDefaults{
					ForceDrainAfterTimeout: ptr.To(true), DrainTimeoutSeconds: ptr.To(int32(59))},
					want: "drainTimeoutSeconds must be at least 60 when forceDrainAfterTimeout is true"},
			} {
				err := k8sClient.Create(ctx, &upgradev1alpha1.KubernetesUpgrade{Name: name, Spec: upgradev1alpha1.KubernetesUpgradeSpec{
					TargetVersion: target, Paused: true, Defaults: tc.defaults, GroupOverrides: tc.overrides}})
				Expect(err).To(HaveOccurred(), name)
				Expect(err.Error()).To(ContainSubstring(tc.want), name)
			}
			for name, defaults := range map[string]upgradev1alpha1.UpgradeDefaults{
				"forced after a minute":       {ForceDrainAfterTimeout: ptr.To(true), DrainTimeoutSeconds: ptr.To(int32(60))},
				"short wait, not forced":      {ForceDrainAfterTimeout: ptr.To(false), DrainTimeoutSeconds: ptr.To(int32(30))},
				"forced after the default":    {ForceDrainAfterTimeout: ptr.To(true)},
				"one node at a time, at once": {BatchSize: ptr.To(int32(1)), DrainTimeoutSeconds: ptr.To(int32(1))},
			} {
				ku := &upgradev1alpha1.KubernetesUpgrade{Name: "good-drain-test", Spec: upgradev1alpha1.KubernetesUpgradeSpec{
					TargetVersion: target, Paused: true, Defaults: &defaults}}
				Expect(k8sClient.Create(ctx, ku)).To(Succeed(), name)
				Expect(k8sClient.Delete(ctx, ku)).To(Succeed())
				Eventually(func() bool {
					return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &upgradev1alpha1.KubernetesUpgrade{}))
				}, 30*time.Second, 250*time.Millisecond).Should(BeTrue())
			}
		})

		It("rejects changing targetVersion after creation", func() {
			major, minor, _ := serverMinor()
			ku := &upgradev1alpha1.KubernetesUpgrade{
				Name: "immutable-target-test",
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{
					TargetVersion: fmt.Sprintf("v%d.%d.0", major, minor+1),
					Paused:        true,
				},
			}
			Expect(k8sClient.Create(ctx, ku)).To(Succeed())
			DeferCleanup(func() {
				Expect(k8sClient.Delete(ctx, ku)).To(Succeed())
			})

			Eventually(func(g Gomega) {
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got)).To(Succeed())
				got.Spec.TargetVersion = fmt.Sprintf("v%d.%d.0", major, minor+2)
				err := k8sClient.Update(ctx, &got)
				g.Expect(err).To(HaveOccurred())
				g.Expect(err.Error()).To(ContainSubstring("targetVersion is immutable"))
			}, 10*time.Second, 250*time.Millisecond).Should(Succeed())

			// Other fields stay editable, e.g. pausing or resuming.
			Eventually(func() error {
				var got upgradev1alpha1.KubernetesUpgrade
				if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got); err != nil {
					return err
				}
				got.Spec.Paused = false
				got.Spec.TargetVersion = ku.Spec.TargetVersion
				return k8sClient.Update(ctx, &got)
			}, 10*time.Second, 250*time.Millisecond).Should(Succeed())
		})
	})

	Context("When an upgrade's spec is edited after it has started", func() {
		ctx := context.Background()

		// Settings that decide what is upgraded or how cannot change under
		// groups already part way through; the tunables can. Before the
		// upgrade starts, while it is queued, everything can.
		It("rejects changing strategy, skip or skipEtcdSnapshot, and accepts the tunables", func() {
			major, minor, _ := serverMinor()
			ku := &upgradev1alpha1.KubernetesUpgrade{
				Name: "locked-once-started-test",
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{
					TargetVersion: fmt.Sprintf("v%d.%d.0", major, minor+1),
					Paused:        true,
					GroupOverrides: []upgradev1alpha1.NodeGroupOverride{
						{GroupName: "pool-a", Strategy: ptr.To(upgradev1alpha1.StrategyInPlace)},
						{GroupName: "pool-b", BatchSize: ptr.To(int32(1))},
					},
				},
			}
			Expect(k8sClient.Create(ctx, ku)).To(Succeed())
			DeferCleanup(func() {
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, ku))).To(Succeed())
			})
			// edit retries a write that lost a race with the controller's own
			// writes, and returns the first answer that is not a conflict.
			edit := func(change func(*upgradev1alpha1.KubernetesUpgrade)) error {
				for {
					var got upgradev1alpha1.KubernetesUpgrade
					if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got); err != nil {
						return err
					}
					change(&got)
					if err := k8sClient.Update(ctx, &got); !apierrors.IsConflict(err) {
						return err
					}
				}
			}
			editEventually := func(change func(*upgradev1alpha1.KubernetesUpgrade)) {
				Eventually(func() error { return edit(change) }, 10*time.Second, 250*time.Millisecond).Should(Succeed())
			}
			setStrategy := func(s upgradev1alpha1.NodeGroupStrategy) func(*upgradev1alpha1.KubernetesUpgrade) {
				return func(k *upgradev1alpha1.KubernetesUpgrade) { k.Spec.GroupOverrides[0].Strategy = &s }
			}

			// Queued: not started yet.
			editEventually(setStrategy(upgradev1alpha1.StrategyReplace))
			editEventually(setStrategy(upgradev1alpha1.StrategyInPlace))

			Eventually(func() error {
				var got upgradev1alpha1.KubernetesUpgrade
				if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got); err != nil {
					return err
				}
				got.Status.Phase = upgradev1alpha1.PhaseWorkersUpgrade
				return k8sClient.Status().Update(ctx, &got)
			}, 10*time.Second, 250*time.Millisecond).Should(Succeed())

			for _, tc := range []struct {
				name, want string
				change     func(*upgradev1alpha1.KubernetesUpgrade)
			}{
				{"change a strategy", "groupOverrides[].strategy cannot change", setStrategy(upgradev1alpha1.StrategyReplace)},
				{"drop an override with a strategy", "groupOverrides[].strategy cannot change",
					func(k *upgradev1alpha1.KubernetesUpgrade) { k.Spec.GroupOverrides = k.Spec.GroupOverrides[1:] }},
				{"skip a group", "groupOverrides[].skip cannot change",
					func(k *upgradev1alpha1.KubernetesUpgrade) { k.Spec.GroupOverrides[1].Skip = ptr.To(true) }},
				{"skip the etcd snapshot", "safety.skipEtcdSnapshot cannot change",
					func(k *upgradev1alpha1.KubernetesUpgrade) {
						k.Spec.Safety = &upgradev1alpha1.SafetyPolicy{SkipEtcdSnapshot: true}
					}},
			} {
				err := edit(tc.change)
				Expect(err).To(HaveOccurred(), tc.name)
				Expect(err.Error()).To(ContainSubstring(tc.want), tc.name)
			}

			editEventually(func(k *upgradev1alpha1.KubernetesUpgrade) {
				k.Spec.Defaults = &upgradev1alpha1.UpgradeDefaults{
					BatchSize: ptr.To(int32(3)), ForceDrainAfterTimeout: ptr.To(true), DrainTimeoutSeconds: ptr.To(int32(60)),
				}
				k.Spec.GroupOverrides[1].BatchSize = ptr.To(int32(2))
				k.Spec.GroupOverrides[1].Pause = ptr.To(true)
				k.Spec.Safety = &upgradev1alpha1.SafetyPolicy{ControlPlaneHealthTimeoutSeconds: ptr.To(int32(60))}
				// The same overrides in another order change nothing.
				k.Spec.GroupOverrides[0], k.Spec.GroupOverrides[1] = k.Spec.GroupOverrides[1], k.Spec.GroupOverrides[0]
			})
		})

		// An edit reaches a group already part way through and changes what
		// it does next: a larger batch size takes the rest of the nodes in
		// one batch, and a node-ready timeout shorter than the batch has
		// already waited fails it at once.
		It("applies edited settings to a group already upgrading", func() {
			major, minor, version := serverMinor()
			target := fmt.Sprintf("v%d.%d.0", major, minor+1)
			names := []string{"live-edit-1", "live-edit-2", "live-edit-3"}
			for _, name := range names {
				node := &corev1.Node{Name: name}
				Expect(k8sClient.Create(ctx, node)).To(Succeed())
				node.Status = corev1.NodeStatus{
					Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
					NodeInfo:   corev1.NodeSystemInfo{KubeletVersion: version},
				}
				Expect(k8sClient.Status().Update(ctx, node)).To(Succeed())
				DeferCleanup(func() {
					Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, node))).To(Succeed())
				})
			}
			ku := &upgradev1alpha1.KubernetesUpgrade{
				Name: "live-edit-test",
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{
					TargetVersion: target,
					Defaults:      &upgradev1alpha1.UpgradeDefaults{BatchSize: ptr.To(int32(1))},
				},
			}
			Expect(k8sClient.Create(ctx, ku)).To(Succeed())
			DeferCleanup(func() {
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, ku))).To(Succeed())
				Eventually(func() bool {
					return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &upgradev1alpha1.KubernetesUpgrade{}))
				}, 30*time.Second, 250*time.Millisecond).Should(BeTrue())
			})
			childKey := types.NamespacedName{Name: childName(ku.Name, "workers")}
			// inFlight names the group's nodes whose batch has started and
			// not finished. Nothing upgrades their kubelets here, so a
			// batch waits in verification until the test moves it on.
			inFlight := func(g Gomega) []string {
				var child upgradev1alpha1.NodeGroupUpgrade
				g.Expect(k8sClient.Get(ctx, childKey, &child)).To(Succeed())
				var names []string
				for _, np := range child.Status.NodeProgress {
					if np.StartedAt != nil && np.CompletedAt == nil {
						names = append(names, np.Name)
					}
				}
				return names
			}
			editUpgrade := func(change func(*upgradev1alpha1.KubernetesUpgrade)) {
				Eventually(func() error {
					var got upgradev1alpha1.KubernetesUpgrade
					if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got); err != nil {
						return err
					}
					change(&got)
					return k8sClient.Update(ctx, &got)
				}, 10*time.Second, 250*time.Millisecond).Should(Succeed())
			}

			By("waiting for the first batch of one node")
			var first []string
			Eventually(func(g Gomega) {
				first = inFlight(g)
				g.Expect(first).To(HaveLen(1))
			}, 60*time.Second, 250*time.Millisecond).Should(Succeed())

			By("raising the batch size while that batch waits")
			editUpgrade(func(k *upgradev1alpha1.KubernetesUpgrade) { k.Spec.Defaults.BatchSize = ptr.To(int32(3)) })
			Eventually(func(g Gomega) {
				var child upgradev1alpha1.NodeGroupUpgrade
				g.Expect(k8sClient.Get(ctx, childKey, &child)).To(Succeed())
				g.Expect(child.Spec.BatchSize).To(Equal(ptr.To(int32(3))))
			}, 30*time.Second, 250*time.Millisecond).Should(Succeed())
			Expect(inFlight(Default)).To(Equal(first), "a running batch must not grow")

			By("holding back an edit the schema could not check, until it is fixed")
			editUpgrade(func(k *upgradev1alpha1.KubernetesUpgrade) {
				k.Spec.Defaults.BatchSize = ptr.To(int32(2))
				k.Spec.GroupOverrides = []upgradev1alpha1.NodeGroupOverride{
					{GroupName: "workers", MaxUnavailable: ptr.To(intstr.FromString("150%"))}}
			})
			Eventually(func(g Gomega) {
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got)).To(Succeed())
				cond := meta.FindStatusCondition(got.Status.Conditions, settingsRejectedConditionType)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Message).To(ContainSubstring(`spec.groupOverrides[workers]: maxUnavailable "150%"`))
			}, 30*time.Second, 250*time.Millisecond).Should(Succeed())
			Consistently(func(g Gomega) {
				var child upgradev1alpha1.NodeGroupUpgrade
				g.Expect(k8sClient.Get(ctx, childKey, &child)).To(Succeed())
				g.Expect(child.Spec.BatchSize).To(Equal(ptr.To(int32(3))), "no part of a rejected edit is applied")
				g.Expect(child.Spec.MaxUnavailable).To(BeNil())
			}, 3*time.Second, 250*time.Millisecond).Should(Succeed())
			editUpgrade(func(k *upgradev1alpha1.KubernetesUpgrade) {
				k.Spec.Defaults.BatchSize = ptr.To(int32(3))
				k.Spec.GroupOverrides = nil
			})
			Eventually(func(g Gomega) {
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got)).To(Succeed())
				g.Expect(meta.FindStatusCondition(got.Status.Conditions, settingsRejectedConditionType)).To(BeNil())
			}, 30*time.Second, 250*time.Millisecond).Should(Succeed())

			By("finishing the first batch: the other two nodes start together")
			var node corev1.Node
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: first[0]}, &node)).To(Succeed())
			node.Status.NodeInfo.KubeletVersion = target
			Expect(k8sClient.Status().Update(ctx, &node)).To(Succeed())
			rest := slices.DeleteFunc(slices.Clone(names), func(n string) bool { return n == first[0] })
			Eventually(func(g Gomega) {
				g.Expect(inFlight(g)).To(ConsistOf(rest))
			}, 60*time.Second, 250*time.Millisecond).Should(Succeed())

			By("shortening the node-ready timeout below what that batch has waited")
			time.Sleep(2 * time.Second)
			editUpgrade(func(k *upgradev1alpha1.KubernetesUpgrade) {
				k.Spec.Defaults.NodeReadyTimeoutSeconds = ptr.To(int32(1))
			})
			Eventually(func(g Gomega) {
				var child upgradev1alpha1.NodeGroupUpgrade
				g.Expect(k8sClient.Get(ctx, childKey, &child)).To(Succeed())
				g.Expect(child.Status.Phase).To(Equal(upgradev1alpha1.NGFailed))
				g.Expect(child.Status.Message).To(ContainSubstring("(limit 1s)"))
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got)).To(Succeed())
				g.Expect(got.Status.Phase).To(Equal(upgradev1alpha1.PhaseFailed))
			}, 30*time.Second, 250*time.Millisecond).Should(Succeed())
		})
	})

	Context("When a Generic-provider group requests strategy=Replace", func() {

		ctx := context.Background()

		currentServerVersion := func() string {
			discoveryClient, err := discovery.NewDiscoveryClientForConfig(cfg)
			Expect(err).NotTo(HaveOccurred())
			serverVersion, err := discoveryClient.ServerVersion()
			Expect(err).NotTo(HaveOccurred())
			return serverVersion.GitVersion
		}

		computeTargetVersion := func() string {
			current, err := k8sutil.ParseVersion(currentServerVersion())
			Expect(err).NotTo(HaveOccurred())
			return fmt.Sprintf("v%d.%d.0", int64(current.Major()), int64(current.Minor())+1)
		}

		createGenericNode := func(name string) {
			node := &corev1.Node{
				Name: name,
				Spec: corev1.NodeSpec{ProviderID: "unknown-cloud://" + name},
			}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())
			node.Status = corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				// This group's own current version drives how far
				// upgrade.NextGroupTarget lets it move in one pass - match
				// the apiserver's version, same baseline computeTargetVersion
				// bumps one minor above, so this stays the single-hop case
				// these tests are actually exercising.
				NodeInfo: corev1.NodeSystemInfo{KubeletVersion: currentServerVersion()},
			}
			Expect(k8sClient.Status().Update(ctx, node)).To(Succeed())
			DeferCleanup(func() {
				Expect(k8sClient.Delete(ctx, node)).To(Succeed())
			})
		}

		// Deleting a Node object does nothing to the machine behind it, so a
		// generic group cannot be replaced. Falling back to InPlace instead
		// would upgrade the group in a way nobody chose.
		It("fails the upgrade before creating any group, naming the override", func() {
			createGenericNode("generic-replace-1")

			ku := &upgradev1alpha1.KubernetesUpgrade{
				Name: "generic-replace-test",
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{
					TargetVersion: computeTargetVersion(),
					GroupOverrides: []upgradev1alpha1.NodeGroupOverride{
						{GroupName: "workers", Strategy: strategyPtr(upgradev1alpha1.StrategyReplace)},
					},
				},
			}
			Expect(k8sClient.Create(ctx, ku)).To(Succeed())
			DeferCleanup(func() {
				Expect(k8sClient.Delete(ctx, ku)).To(Succeed())
			})

			Eventually(func(g Gomega) {
				var got upgradev1alpha1.KubernetesUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ku), &got)).To(Succeed())
				g.Expect(got.Status.Phase).To(Equal(upgradev1alpha1.PhaseFailed))
				g.Expect(got.Status.Message).To(Equal(
					"spec.groupOverrides[workers]: strategy Replace is not supported for Generic groups"))
			}, 30*time.Second, 250*time.Millisecond).Should(Succeed())

			var children upgradev1alpha1.NodeGroupUpgradeList
			Expect(k8sClient.List(ctx, &children,
				client.MatchingLabels{parentLabelKey: ku.Name},
			)).To(Succeed())
			Expect(children.Items).To(BeEmpty())
		})
	})
})

func strategyPtr(s upgradev1alpha1.NodeGroupStrategy) *upgradev1alpha1.NodeGroupStrategy { return &s }

var _ = Describe("A reconcile pass that never returns", func() {
	// hangingClient answers a Get only once its context ends, as a request
	// to an API server that stopped answering would.
	ctx := context.Background()
	hangingClient := func() client.Client {
		scheme := runtime.NewScheme()
		Expect(upgradev1alpha1.AddToScheme(scheme)).To(Succeed())
		return fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, _ client.WithWatch, _ client.ObjectKey, _ client.Object,
				_ ...client.GetOption) error {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(5 * time.Second):
					return fmt.Errorf("the pass was never cut off")
				}
			},
		}).Build()
	}

	It("is cut off after ReconcileTimeout and retried, for either kind", func() {
		for _, r := range []interface {
			Reconcile(context.Context, ctrl.Request) (ctrl.Result, error)
		}{
			&KubernetesUpgradeReconciler{Client: hangingClient(), ReconcileTimeout: 100 * time.Millisecond},
			&NodeGroupUpgradeReconciler{Client: hangingClient(), ReconcileTimeout: 100 * time.Millisecond},
		} {
			start := time.Now()
			_, err := r.Reconcile(ctx, ctrl.Request{Name: "hung"})
			Expect(err).To(MatchError(ContainSubstring("reconcile cut off after 100ms")), "%T", r)
			Expect(errors.Is(err, context.DeadlineExceeded)).To(BeTrue(), "%T", r)
			Expect(time.Since(start)).To(BeNumerically("<", 2*time.Second), "%T", r)
		}
	})

	It("stays within the upgrade lease, which every pass of the active upgrade renews", func() {
		Expect(2 * MaxReconcileTimeout).To(BeNumerically("<=", leaseDuration))
	})
})

var _ = Describe("Write conflicts", func() {
	ctx := context.Background()

	// conflictingStatusClient fails every status write with a conflict,
	// as when the cache has not caught up with the previous pass's write.
	conflictingStatusClient := func(objs ...client.Object) client.Client {
		scheme := runtime.NewScheme()
		Expect(upgradev1alpha1.AddToScheme(scheme)).To(Succeed())
		Expect(coordinationv1.AddToScheme(scheme)).To(Succeed())
		return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
			WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{}).
			WithInterceptorFuncs(interceptor.Funcs{
				SubResourceUpdate: func(_ context.Context, _ client.Client, _ string, obj client.Object,
					_ ...client.SubResourceUpdateOption) error {
					return apierrors.NewConflict(schema.GroupResource{Group: "upgrade.ningendo7.github.io",
						Resource: "kubernetesupgrades"}, obj.GetName(), fmt.Errorf("the object has been modified"))
				},
			}).Build()
	}

	It("requeues quietly instead of reporting an error", func() {
		ku := &upgradev1alpha1.KubernetesUpgrade{
			Name:       "conflicted",
			Finalizers: []string{kubernetesUpgradeFinalizer},
			Spec:       upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.31.14"},
		}
		r := &KubernetesUpgradeReconciler{Client: conflictingStatusClient(ku), LeaseNamespace: "operator-ns"}

		result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ku)})
		Expect(err).NotTo(HaveOccurred())
		Expect(result.RequeueAfter).To(Equal(conflictRequeueDelay))
	})

	It("passes every other result and error through unchanged", func() {
		boom := fmt.Errorf("wrapped: %w", apierrors.NewInternalError(fmt.Errorf("boom")))
		result, err := requeueOnConflict(ctx, ctrl.Result{RequeueAfter: time.Minute}, boom)
		Expect(err).To(MatchError(boom))
		Expect(result.RequeueAfter).To(Equal(time.Minute))

		result, err = requeueOnConflict(ctx, ctrl.Result{RequeueAfter: time.Minute}, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(result.RequeueAfter).To(Equal(time.Minute))
	})

	It("recognises a conflict wrapped by the code that hit it", func() {
		conflict := apierrors.NewConflict(schema.GroupResource{Resource: "leases"}, "x", fmt.Errorf("modified"))
		_, err := requeueOnConflict(ctx, ctrl.Result{}, fmt.Errorf("acquiring upgrade lease: %w", conflict))
		Expect(err).NotTo(HaveOccurred())
	})

	It("skips a status write that changes nothing, and reports only writes that were stored", func() {
		ku := &upgradev1alpha1.KubernetesUpgrade{Name: "idle"}
		passCtx := withPassStatus(ctx, *ku.Status.DeepCopy())
		stored := 0
		onStored := func(upgradev1alpha1.KubernetesUpgradeStatus) { stored++ }

		c := conflictingStatusClient(ku)
		Expect(writeStatus(passCtx, c, ku, &ku.Status, onStored)).To(Succeed(),
			"an unchanged status must not be written, so it cannot conflict")

		ku.Status.Message = "changed"
		Expect(apierrors.IsConflict(writeStatus(passCtx, c, ku, &ku.Status, onStored))).To(BeTrue(),
			"a changed status must be written")
		Expect(stored).To(BeZero(), "a write that conflicted stored nothing to report")
	})
})

// upgradeSim stands in for real hosts. A node's reported kubelet version
// changes only once the operator has actually dispatched that node
// (NodeProgress phase Upgrading or Upgraded), so a node the operator never
// picks up stays at its old version and the test fails instead of passing
// by accident. It also records what each scenario asserts on afterwards.
type upgradeSim struct {
	parent string

	// frozenUntil pauses all simulated upgrades, standing in for a real
	// node upgrade taking minutes rather than milliseconds.
	frozenUntil time.Time

	versions     map[string][]string // node -> every version it reported, in order
	everCordoned map[string]bool
	started      map[string]bool
	// dispatched maps each node dispatched at the last observe to the
	// target it was dispatched for.
	dispatched map[string]string
	// skewViolations lists worker nodes that started while some
	// control-plane node was still behind that worker's target.
	skewViolations []string
}

func newUpgradeSim(parent string) *upgradeSim {
	return &upgradeSim{
		parent:       parent,
		versions:     map[string][]string{},
		everCordoned: map[string]bool{},
		started:      map[string]bool{},
	}
}

// step performs the simulated upgrades of the nodes that were dispatched at
// the last observe. A node dispatched since then waits for the next poll, so
// a scenario's trigger always gets to see it dispatched but not yet
// upgraded.
func (s *upgradeSim) step(g Gomega) {
	if time.Now().Before(s.frozenUntil) {
		return
	}
	for name, target := range s.dispatched {
		var node corev1.Node
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: name}, &node); err != nil {
			continue // removed by the scenario
		}
		if cmp, err := k8sutil.CompareVersions(node.Status.NodeInfo.KubeletVersion, target); err == nil && cmp < 0 {
			node.Status.NodeInfo.KubeletVersion = target
			g.Expect(k8sClient.Status().Update(ctx, &node)).To(Succeed())
		}
	}
}

// observe records node versions, cordons, newly started nodes and the
// nodes dispatched for upgrade, checking each worker start against the
// control plane as it is at that moment. It runs before a scenario's
// trigger each poll, so a start that happened before a join is not judged
// against the joined node.
func (s *upgradeSim) observe(g Gomega) {
	var nodes corev1.NodeList
	g.Expect(k8sClient.List(ctx, &nodes)).To(Succeed())
	byName := map[string]*corev1.Node{}
	for i := range nodes.Items {
		n := &nodes.Items[i]
		byName[n.Name] = n
		if n.Spec.Unschedulable {
			s.everCordoned[n.Name] = true
		}
		if v := s.versions[n.Name]; len(v) == 0 || v[len(v)-1] != n.Status.NodeInfo.KubeletVersion {
			s.versions[n.Name] = append(v, n.Status.NodeInfo.KubeletVersion)
		}
	}

	var children upgradev1alpha1.NodeGroupUpgradeList
	g.Expect(k8sClient.List(ctx, &children, client.InNamespace("default"),
		client.MatchingLabels{parentLabelKey: s.parent})).To(Succeed())

	s.dispatched = map[string]string{}
	for _, child := range children.Items {
		for _, np := range child.Status.NodeProgress {
			if _, ok := byName[np.Name]; !ok {
				continue
			}
			if np.Phase == "Upgrading" || np.Phase == "Upgraded" {
				s.dispatched[np.Name] = child.Spec.TargetVersion
			}
			if np.StartedAt != nil && np.CompletedAt == nil && !s.started[np.Name] {
				s.started[np.Name] = true
				if child.Spec.Role == upgradev1alpha1.RoleWorker {
					for _, cp := range nodes.Items {
						if _, isCP := cp.Labels[k8sutil.ControlPlaneLabelKey]; !isCP {
							continue
						}
						if cmp, err := k8sutil.CompareVersions(cp.Status.NodeInfo.KubeletVersion, child.Spec.TargetVersion); err == nil && cmp < 0 {
							s.skewViolations = append(s.skewViolations,
								fmt.Sprintf("worker %s started for %s while control-plane %s was at %s",
									np.Name, child.Spec.TargetVersion, cp.Name, cp.Status.NodeInfo.KubeletVersion))
						}
					}
				}
			}
		}
	}
}

// progressOf returns the NodeProgress entry for node in any child of the
// sim's parent, if one exists.
func (s *upgradeSim) progressOf(g Gomega, node string) (upgradev1alpha1.NodeProgress, upgradev1alpha1.NodeGroupUpgrade, bool) {
	var children upgradev1alpha1.NodeGroupUpgradeList
	g.Expect(k8sClient.List(ctx, &children, client.InNamespace("default"),
		client.MatchingLabels{parentLabelKey: s.parent})).To(Succeed())
	for _, child := range children.Items {
		for _, np := range child.Status.NodeProgress {
			if np.Name == node {
				return np, child, true
			}
		}
	}
	return upgradev1alpha1.NodeProgress{}, upgradev1alpha1.NodeGroupUpgrade{}, false
}

// awaitingUpgrade reports whether node has been dispatched but its
// simulated upgrade has not happened yet - the moment a scenario injects
// its join or removal, so it lands mid-batch deterministically.
func (s *upgradeSim) awaitingUpgrade(g Gomega, node string) bool {
	np, child, ok := s.progressOf(g, node)
	if !ok || (np.Phase != "Upgrading" && np.Phase != "Upgraded") {
		return false
	}
	var live corev1.Node
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: node}, &live); err != nil {
		return false
	}
	cmp, err := k8sutil.CompareVersions(live.Status.NodeInfo.KubeletVersion, child.Spec.TargetVersion)
	return err == nil && cmp < 0
}

type membershipScenario struct {
	name string
	cps  []string
	ws   []string
	// trigger runs every poll until it returns true; it performs the
	// scenario's join or removal at the right moment.
	trigger func(g Gomega, sim *upgradeSim, v versions) bool
	// verify runs after the upgrade reaches Complete.
	verify func(sim *upgradeSim, v versions)
}

// versions holds the minor versions a scenario works with, derived from
// the envtest API server's own version so the tests never go stale.
type versions struct {
	old, target, twoBehind string
}

func clusterVersions() versions {
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	Expect(err).NotTo(HaveOccurred())
	sv, err := dc.ServerVersion()
	Expect(err).NotTo(HaveOccurred())
	cur, err := k8sutil.ParseVersion(sv.GitVersion)
	Expect(err).NotTo(HaveOccurred())
	mk := func(minor int64) string { return fmt.Sprintf("v%d.%d.0", cur.Major(), minor) }
	minor := int64(cur.Minor())
	return versions{old: mk(minor), target: mk(minor + 1), twoBehind: mk(minor - 1)}
}

func createTestNode(name string, controlPlane bool, version, providerID string) {
	n := &corev1.Node{Name: name, Spec: corev1.NodeSpec{ProviderID: providerID}}
	if controlPlane {
		n.Labels = map[string]string{k8sutil.ControlPlaneLabelKey: ""}
	}
	Expect(k8sClient.Create(ctx, n)).To(Succeed())
	n.Status = corev1.NodeStatus{
		Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		NodeInfo:   corev1.NodeSystemInfo{KubeletVersion: version},
	}
	Expect(k8sClient.Status().Update(ctx, n)).To(Succeed())
	DeferCleanup(func() {
		err := k8sClient.Delete(context.Background(), &corev1.Node{Name: name})
		if err != nil && !apierrors.IsNotFound(err) {
			Expect(err).NotTo(HaveOccurred())
		}
	})
}

func deleteTestNode(g Gomega, name string) {
	err := k8sClient.Delete(ctx, &corev1.Node{Name: name})
	if err != nil && !apierrors.IsNotFound(err) {
		g.Expect(err).NotTo(HaveOccurred())
	}
}

func kubeletVersion(name string) string {
	var n corev1.Node
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name}, &n)).To(Succeed())
	return n.Status.NodeInfo.KubeletVersion
}

func expectNoMinorSkipped(sim *upgradeSim, node string) {
	history := sim.versions[node]
	for i := 1; i < len(history); i++ {
		prev, err := k8sutil.ParseVersion(history[i-1])
		Expect(err).NotTo(HaveOccurred())
		next, err := k8sutil.ParseVersion(history[i])
		Expect(err).NotTo(HaveOccurred())
		Expect(next.Minor()-prev.Minor()).To(BeNumerically("<=", 1),
			"node %s skipped a minor version: %v", node, history)
	}
}

func runMembershipScenario(sc membershipScenario) {
	v := clusterVersions()
	for _, n := range sc.cps {
		createTestNode(n, true, v.old, "")
	}
	for _, n := range sc.ws {
		createTestNode(n, false, v.old, "")
	}

	batchSize := int32(1)
	ku := &upgradev1alpha1.KubernetesUpgrade{
		Name: sc.name,
		Spec: upgradev1alpha1.KubernetesUpgradeSpec{
			TargetVersion: v.target,
			Defaults:      &upgradev1alpha1.UpgradeDefaults{BatchSize: &batchSize},
		},
	}
	Expect(k8sClient.Create(ctx, ku)).To(Succeed())
	DeferCleanup(func() {
		Expect(client.IgnoreNotFound(k8sClient.Delete(context.Background(), ku))).To(Succeed())
	})

	sim := newUpgradeSim(sc.name)
	triggered := false
	key := types.NamespacedName{Name: ku.Name, Namespace: "default"}
	Eventually(func(g Gomega) upgradev1alpha1.KubernetesUpgradePhase {
		sim.observe(g)
		if !triggered {
			triggered = sc.trigger(g, sim, v)
		}
		sim.step(g)
		var got upgradev1alpha1.KubernetesUpgrade
		g.Expect(k8sClient.Get(ctx, key, &got)).To(Succeed())
		g.Expect(got.Status.Phase).NotTo(Equal(upgradev1alpha1.PhaseFailed), "upgrade failed: %s", got.Status.Message)
		return got.Status.Phase
	}, 90*time.Second, 250*time.Millisecond).Should(Equal(upgradev1alpha1.PhaseComplete))

	Expect(triggered).To(BeTrue(), "the scenario's join/removal never happened")
	Expect(sim.skewViolations).To(BeEmpty(), "a worker started ahead of the control plane")

	var nodes corev1.NodeList
	Expect(k8sClient.List(ctx, &nodes)).To(Succeed())
	for _, n := range nodes.Items {
		if !sim.started[n.Name] && len(sim.versions[n.Name]) == 0 {
			continue // not part of this scenario
		}
		Expect(n.Spec.Unschedulable).To(BeFalse(), "node %s was left cordoned", n.Name)
		Expect(n.Status.NodeInfo.KubeletVersion).To(Equal(v.target), "node %s did not reach the target", n.Name)
		expectNoMinorSkipped(sim, n.Name)
	}
	if sc.verify != nil {
		sc.verify(sim, v)
	}
}

// joinWhen returns a trigger that creates node `name` at `version` once
// `waitFor` has been dispatched but not yet upgraded.
func joinWhen(waitFor, name string, controlPlane bool, version func(versions) string) func(Gomega, *upgradeSim, versions) bool {
	return func(g Gomega, sim *upgradeSim, v versions) bool {
		if !sim.awaitingUpgrade(g, waitFor) {
			return false
		}
		createTestNode(name, controlPlane, version(v), "")
		// A real node upgrade takes minutes; give the operator the
		// seconds it needs to notice the join before the batch moves on.
		sim.frozenUntil = time.Now().Add(3 * time.Second)
		return true
	}
}

func oldVersion(v versions) string       { return v.old }
func targetVersion(v versions) string    { return v.target }
func twoBehindVersion(v versions) string { return v.twoBehind }

var _ = Describe("Node membership changes during an upgrade", func() {
	Context("a worker joins", func() {
		It("at the old version while its group is mid-batch, and is upgraded", func() {
			runMembershipScenario(membershipScenario{
				name: "join-w-midbatch", cps: []string{"jwm-cp1"}, ws: []string{"jwm-w1", "jwm-w2"},
				trigger: joinWhen("jwm-w1", "jwm-w3", false, oldVersion),
				verify: func(sim *upgradeSim, _ versions) {
					Expect(sim.started["jwm-w3"]).To(BeTrue(), "joined worker was never upgraded")
				},
			})
		})

		It("at the old version while workers are held for the control plane, and is upgraded", func() {
			runMembershipScenario(membershipScenario{
				name: "join-w-cpphase", cps: []string{"jwc-cp1"}, ws: []string{"jwc-w1"},
				trigger: joinWhen("jwc-cp1", "jwc-w2", false, oldVersion),
				verify: func(sim *upgradeSim, _ versions) {
					Expect(sim.started["jwc-w2"]).To(BeTrue(), "joined worker was never upgraded")
				},
			})
		})

		It("already at the target version, and is never cordoned or drained", func() {
			runMembershipScenario(membershipScenario{
				name: "join-w-attarget", cps: []string{"jwt-cp1"}, ws: []string{"jwt-w1", "jwt-w2"},
				trigger: joinWhen("jwt-w1", "jwt-w3", false, targetVersion),
				verify: func(sim *upgradeSim, _ versions) {
					Expect(sim.everCordoned["jwt-w3"]).To(BeFalse(), "an already-upgraded node was cordoned")
				},
			})
		})

		It("two minors behind the target, and is upgraded one minor at a time", func() {
			runMembershipScenario(membershipScenario{
				name: "join-w-twobehind", cps: []string{"jw2-cp1"}, ws: []string{"jw2-w1", "jw2-w2"},
				trigger: joinWhen("jw2-w1", "jw2-w3", false, twoBehindVersion),
				verify: func(sim *upgradeSim, v versions) {
					// The middle hop lands on the newest pinned patch of its
					// minor, so only that minor is asserted.
					hopMinor := strings.TrimSuffix(v.old, "0")
					history := sim.versions["jw2-w3"]
					Expect(history).To(HaveLen(3), "versions seen: %v", history)
					Expect(history[0]).To(Equal(v.twoBehind))
					Expect(history[1]).To(HavePrefix(hopMinor), "versions seen: %v", history)
					Expect(history[2]).To(Equal(v.target))
				},
			})
		})

		It("in a new node group, which is discovered and upgraded", func() {
			runMembershipScenario(membershipScenario{
				name: "join-w-newgroup", cps: []string{"jwg-cp1"}, ws: []string{"jwg-w1", "jwg-w2"},
				trigger: func(g Gomega, sim *upgradeSim, v versions) bool {
					if !sim.awaitingUpgrade(g, "jwg-w1") {
						return false
					}
					// An unrecognized providerID classifies as Generic,
					// a different group from the existing kubeadm workers.
					createTestNode("jwg-g1", false, v.old, "custom://jwg-g1")
					sim.frozenUntil = time.Now().Add(3 * time.Second)
					return true
				},
				verify: func(sim *upgradeSim, _ versions) {
					Expect(sim.started["jwg-g1"]).To(BeTrue(), "node in the new group was never upgraded")
				},
			})
		})
	})

	Context("a worker is removed", func() {
		It("while it is being upgraded, and the rest of the group still finishes", func() {
			runMembershipScenario(membershipScenario{
				name: "remove-w-midbatch", cps: []string{"rwm-cp1"}, ws: []string{"rwm-w1", "rwm-w2"},
				trigger: func(g Gomega, sim *upgradeSim, _ versions) bool {
					if !sim.awaitingUpgrade(g, "rwm-w1") {
						return false
					}
					deleteTestNode(g, "rwm-w1")
					return true
				},
				verify: func(sim *upgradeSim, v versions) {
					Expect(kubeletVersion("rwm-w2")).To(Equal(v.target))
				},
			})
		})
	})

	Context("a control-plane node joins", func() {
		It("at the old version while the control plane is mid-upgrade, and is upgraded before any worker", func() {
			runMembershipScenario(membershipScenario{
				name: "join-cp-cpphase", cps: []string{"jcc-cp1", "jcc-cp2"}, ws: []string{"jcc-w1"},
				trigger: joinWhen("jcc-cp1", "jcc-cp3", true, oldVersion),
				verify: func(sim *upgradeSim, _ versions) {
					Expect(sim.started["jcc-cp3"]).To(BeTrue(), "joined control-plane node was never upgraded")
				},
			})
		})

		It("at the old version while workers are upgrading, and no further worker starts until it catches up", func() {
			runMembershipScenario(membershipScenario{
				name: "join-cp-wphase", cps: []string{"jcw-cp1"}, ws: []string{"jcw-w1", "jcw-w2", "jcw-w3"},
				trigger: joinWhen("jcw-w1", "jcw-cp2", true, oldVersion),
				verify: func(sim *upgradeSim, _ versions) {
					Expect(sim.started["jcw-cp2"]).To(BeTrue(), "joined control-plane node was never upgraded")
				},
			})
		})

		It("already at the target version while workers are upgrading, and is never cordoned", func() {
			runMembershipScenario(membershipScenario{
				name: "join-cp-attarget", cps: []string{"jct-cp1"}, ws: []string{"jct-w1", "jct-w2"},
				trigger: joinWhen("jct-w1", "jct-cp2", true, targetVersion),
				verify: func(sim *upgradeSim, _ versions) {
					Expect(sim.everCordoned["jct-cp2"]).To(BeFalse(), "an already-upgraded control-plane node was cordoned")
				},
			})
		})
	})

	Context("a control-plane node is removed", func() {
		It("while it is being upgraded, and the remaining control plane and workers still finish", func() {
			runMembershipScenario(membershipScenario{
				name: "remove-cp-midbatch", cps: []string{"rcm-cp1", "rcm-cp2", "rcm-cp3"}, ws: []string{"rcm-w1"},
				trigger: func(g Gomega, sim *upgradeSim, _ versions) bool {
					if !sim.awaitingUpgrade(g, "rcm-cp1") {
						return false
					}
					deleteTestNode(g, "rcm-cp1")
					return true
				},
			})
		})
	})

	// A NodeGroupUpgrade deleted by hand is recreated by its upgrade once its
	// nodes pass preflight. Until then the phase must wait for it: the
	// control plane must not be skipped and its workers started ahead of it,
	// and the workers phase must not finish without the group.
	Context("a node group's NodeGroupUpgrade is deleted by hand", func() {
		It("for the control plane while it is mid-upgrade, and no worker starts until it is recreated and done", func() {
			runMembershipScenario(membershipScenario{
				name: "delete-cp-group", cps: []string{"dcg-cp1", "dcg-cp2"}, ws: []string{"dcg-w1"},
				trigger: deleteGroupWhen("dcg-cp1", "delete-cp-group", upgrade.ControlPlaneGroupName),
				verify:  expectRecreatedOnce("delete-cp-group", upgrade.ControlPlaneGroupName),
			})
		})

		It("for the workers while one is mid-batch, and the upgrade finishes only once it is recreated and done", func() {
			runMembershipScenario(membershipScenario{
				name: "delete-w-group", cps: []string{"dwg-cp1"}, ws: []string{"dwg-w1", "dwg-w2"},
				trigger: deleteGroupWhen("dwg-w1", "delete-w-group", "workers"),
				verify:  expectRecreatedOnce("delete-w-group", "workers"),
			})
		})
	})
})

// deleteGroupWhen returns a trigger that deletes the NodeGroupUpgrade of
// group once waitFor has been dispatched but not yet upgraded.
func deleteGroupWhen(waitFor, parent, group string) func(Gomega, *upgradeSim, versions) bool {
	return func(g Gomega, sim *upgradeSim, _ versions) bool {
		if !sim.awaitingUpgrade(g, waitFor) {
			return false
		}
		child := &upgradev1alpha1.NodeGroupUpgrade{Name: childName(parent, group)}
		// Recreating the group runs preflight on its nodes, which takes
		// a while on real nodes; the group is missing all that time.
		holdFakePreflight(3 * time.Second)
		g.Expect(k8sClient.Delete(ctx, child)).To(Succeed())
		sim.frozenUntil = time.Now().Add(5 * time.Second)
		return true
	}
}

// expectRecreatedOnce checks that group's NodeGroupUpgrade exists again, and
// that the upgrade lists the group once and says it was recreated rather
// than that it newly appeared.
func expectRecreatedOnce(parent, group string) func(*upgradeSim, versions) {
	return func(_ *upgradeSim, _ versions) {
		var ku upgradev1alpha1.KubernetesUpgrade
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: parent, Namespace: "default"}, &ku)).To(Succeed())
		count := 0
		for _, d := range ku.Status.DiscoveredGroups {
			if d.Name == group {
				count++
			}
		}
		Expect(count).To(Equal(1), "discoveredGroups: %+v", ku.Status.DiscoveredGroups)
		Expect(meta.FindStatusCondition(ku.Status.Conditions, groupRecreatingConditionType)).To(BeNil(),
			"the recreating marker was left behind")

		var child upgradev1alpha1.NodeGroupUpgrade
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: childName(parent, group), Namespace: "default"},
			&child)).To(Succeed())
		Expect(child.Status.Phase).To(Equal(upgradev1alpha1.NGComplete))

		// Events are written asynchronously.
		Eventually(func(g Gomega) {
			var events corev1.EventList
			g.Expect(k8sClient.List(ctx, &events, client.InNamespace("default"))).To(Succeed())
			var reasons []string
			for _, e := range events.Items {
				if e.InvolvedObject.Name == parent {
					reasons = append(reasons, e.Reason)
				}
			}
			g.Expect(reasons).To(ContainElement("GroupRecreated"))
			g.Expect(reasons).NotTo(ContainElement("GroupDiscovered"))
		}, 10*time.Second, 250*time.Millisecond).Should(Succeed())
	}
}

// serverMinor returns the envtest API server's major and minor version,
// and its full version.
func serverMinor() (uint64, uint64, string) {
	discoveryClient, err := discovery.NewDiscoveryClientForConfig(cfg)
	Expect(err).NotTo(HaveOccurred())
	serverVersion, err := discoveryClient.ServerVersion()
	Expect(err).NotTo(HaveOccurred())
	v, err := k8sutil.ParseVersion(serverVersion.GitVersion)
	Expect(err).NotTo(HaveOccurred())
	return v.Major(), v.Minor(), serverVersion.GitVersion
}

// TestCRDs_ListWithTheirState: kubectl get shows each upgrade's phase and
// versions, and each group's role, phase and progress, and takes the
// short names ku and ngu. Every column's JSONPath is evaluated the way the
// API server does against an object with each field set, so a path that
// names no field, or the wrong one, fails here.
func TestCRDs_ListWithTheirState(t *testing.T) {
	type column struct {
		Name     string `json:"name"`
		JSONPath string `json:"jsonPath"`
		Priority int32  `json:"priority"`
	}
	type crd struct {
		Spec struct {
			Names struct {
				ShortNames []string `json:"shortNames"`
			} `json:"names"`
			Versions []struct {
				Columns []column `json:"additionalPrinterColumns"`
			} `json:"versions"`
		} `json:"spec"`
	}
	created := metav1.NewTime(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	cases := []struct {
		file      string
		shortName string
		obj       any
		want      map[string]string
		wide      []string
	}{
		{
			file:      "upgrade.ningendo7.github.io_kubernetesupgrades.yaml",
			shortName: "ku",
			obj: &upgradev1alpha1.KubernetesUpgrade{
				CreationTimestamp: created,
				Spec:              upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.38.0"},
				Status: upgradev1alpha1.KubernetesUpgradeStatus{
					Phase: upgradev1alpha1.PhaseWorkersUpgrade, StartingVersion: "v1.36.4", Message: "Upgrading workers",
				},
			},
			want: map[string]string{
				"Phase": "WorkersUpgrade", "From": "v1.36.4", "Target": "v1.38.0",
				"Age": "2026-12-01T09:00:00Z", "Message": "Upgrading workers",
			},
			wide: []string{"Message"},
		},
		{
			file:      "upgrade.ningendo7.github.io_nodegroupupgrades.yaml",
			shortName: "ngu",
			obj: &upgradev1alpha1.NodeGroupUpgrade{
				CreationTimestamp: created,
				Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
					Role: upgradev1alpha1.RoleControlPlane, TargetVersion: "v1.37.4", Provider: upgradev1alpha1.ProviderKubeadm,
				},
				Status: upgradev1alpha1.NodeGroupUpgradeStatus{
					Phase: upgradev1alpha1.NGUpgrading, Stage: upgradev1alpha1.StageKubelet,
					UpgradedNodes: 2, TotalNodes: 3, Message: "Upgrading cp-3",
				},
			},
			want: map[string]string{
				"Role": "ControlPlane", "Phase": "Upgrading", "Target": "v1.37.4", "Upgraded": "2", "Nodes": "3",
				"Age": "2026-12-01T09:00:00Z", "Provider": "Kubeadm", "Stage": "Kubelet", "Message": "Upgrading cp-3",
			},
			wide: []string{"Provider", "Stage", "Message"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.shortName, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("..", "..", "config", "crd", "bases", tc.file))
			if err != nil {
				t.Fatal(err)
			}
			var def crd
			if err := yaml.Unmarshal(raw, &def); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(def.Spec.Names.ShortNames, []string{tc.shortName}) {
				t.Errorf("short names %v, want [%s]", def.Spec.Names.ShortNames, tc.shortName)
			}
			objJSON, err := json.Marshal(tc.obj)
			if err != nil {
				t.Fatal(err)
			}
			var data any
			if err := json.Unmarshal(objJSON, &data); err != nil {
				t.Fatal(err)
			}
			got := map[string]string{}
			for _, version := range def.Spec.Versions {
				for _, col := range version.Columns {
					jp := jsonpath.New(col.Name)
					if err := jp.Parse("{" + col.JSONPath + "}"); err != nil {
						t.Fatalf("column %s: %v", col.Name, err)
					}
					var out bytes.Buffer
					if err := jp.Execute(&out, data); err != nil {
						t.Errorf("column %s (%s): %v", col.Name, col.JSONPath, err)
					}
					got[col.Name] = out.String()
					if wide := slices.Contains(tc.wide, col.Name); wide != (col.Priority > 0) {
						t.Errorf("column %s has priority %d; want it shown only with -o wide: %v", col.Name, col.Priority, wide)
					}
				}
			}
			if !maps.Equal(got, tc.want) {
				t.Errorf("columns %v, want %v", got, tc.want)
			}
		})
	}
}
