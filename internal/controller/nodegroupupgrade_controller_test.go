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
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
)

var _ = Describe("NodeGroupUpgrade Controller", func() {
	Context("When a group has one node that is already healthy at the target version", func() {
		const (
			nodeName  = "envtest-worker-1"
			groupName = "test-group"
			toVersion = "v1.30.0"
		)

		ctx := context.Background()

		It("completes without cordoning, draining or upgrading the node", func() {
			By("creating a synthetic Node already reporting the target version")
			node := &corev1.Node{
				Name: nodeName,
			}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())

			node.Status = corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{
					{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				},
				NodeInfo: corev1.NodeSystemInfo{KubeletVersion: toVersion},
			}
			Expect(k8sClient.Status().Update(ctx, node)).To(Succeed())

			DeferCleanup(func() {
				Expect(k8sClient.Delete(ctx, node)).To(Succeed())
			})

			By("creating a NodeGroupUpgrade for that node, owned by a KubernetesUpgrade")
			parent := createInertParent(ctx, "healthy-at-target")
			group := &upgradev1alpha1.NodeGroupUpgrade{
				Name: groupName,
				Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
					TargetVersion: toVersion,
					Role:          upgradev1alpha1.RoleWorker,
					Provider:      upgradev1alpha1.ProviderKubeadm,
					Strategy:      upgradev1alpha1.StrategyInPlace,
					Nodes:         []string{nodeName},
				},
			}
			setParent(group, parent)
			Expect(k8sClient.Create(ctx, group)).To(Succeed())

			DeferCleanup(func() {
				Expect(k8sClient.Delete(ctx, group)).To(Succeed())
			})

			key := types.NamespacedName{Name: groupName}

			By("waiting for the group to reach Complete")
			Eventually(func() upgradev1alpha1.NodeGroupUpgradePhase {
				var got upgradev1alpha1.NodeGroupUpgrade
				if err := k8sClient.Get(ctx, key, &got); err != nil {
					return ""
				}
				return got.Status.Phase
			}, 30*time.Second, 250*time.Millisecond).Should(Equal(upgradev1alpha1.NGComplete))

			var final upgradev1alpha1.NodeGroupUpgrade
			Expect(k8sClient.Get(ctx, key, &final)).To(Succeed())
			Expect(final.Status.UpgradedNodes).To(Equal(int32(0)))
			Expect(final.Status.NodeProgress).To(HaveLen(1))
			Expect(final.Status.NodeProgress[0].Phase).To(Equal(progressAlreadyAtTarget))
			Expect(final.Status.NodeProgress[0].CompletedAt).NotTo(BeNil())

			By("confirming the node was never cordoned")
			var finalNode corev1.Node
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &finalNode)).To(Succeed())
			Expect(finalNode.Spec.Unschedulable).To(BeFalse())
			Expect(finalNode.Annotations).NotTo(HaveKey(k8sutil.CordonedByAnnotation))
		})
	})

	// Picking a batch would otherwise fail on every pass, with nothing in
	// the group's status to say why.
	Context("When a group's maxUnavailable is malformed", func() {
		It("fails the group with the reason before touching any node", func() {
			ctx := context.Background()
			node := &corev1.Node{Name: "envtest-bad-max-unavailable"}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())
			DeferCleanup(func() { Expect(k8sClient.Delete(ctx, node)).To(Succeed()) })

			bad := intstr.FromString("half")
			group := &upgradev1alpha1.NodeGroupUpgrade{
				Name: "bad-max-unavailable",
				Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
					TargetVersion:  "v1.30.0",
					Role:           upgradev1alpha1.RoleWorker,
					Provider:       upgradev1alpha1.ProviderKubeadm,
					Strategy:       upgradev1alpha1.StrategyInPlace,
					Nodes:          []string{node.Name},
					MaxUnavailable: &bad,
				},
			}
			setParent(group, createInertParent(ctx, "bad-max-unavailable"))
			Expect(k8sClient.Create(ctx, group)).To(Succeed())
			DeferCleanup(func() { Expect(k8sClient.Delete(ctx, group)).To(Succeed()) })

			Eventually(func(g Gomega) {
				var got upgradev1alpha1.NodeGroupUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(group), &got)).To(Succeed())
				g.Expect(got.Status.Phase).To(Equal(upgradev1alpha1.NGFailed))
				g.Expect(got.Status.Message).To(ContainSubstring(`maxUnavailable "half"`))
			}, 30*time.Second, 250*time.Millisecond).Should(Succeed())
			var n corev1.Node
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(node), &n)).To(Succeed())
			Expect(n.Spec.Unschedulable).To(BeFalse())
		})
	})

	// A group no longer held runs on its own, so pausing the upgrade must
	// stop it as well, and resuming must wake it, since a paused group does
	// not requeue.
	Context("When the group's KubernetesUpgrade is paused", func() {
		It("does nothing until the upgrade is resumed", func() {
			ctx := context.Background()
			const toVersion = "v1.30.0"
			node := &corev1.Node{Name: "envtest-parent-paused"}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())
			node.Status = corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				NodeInfo:   corev1.NodeSystemInfo{KubeletVersion: toVersion},
			}
			Expect(k8sClient.Status().Update(ctx, node)).To(Succeed())
			DeferCleanup(func() { Expect(k8sClient.Delete(ctx, node)).To(Succeed()) })

			// A downgrade, so that once resumed the upgrade fails at discovery
			// and touches nothing this test watches.
			parent := &upgradev1alpha1.KubernetesUpgrade{
				Name: "parent-paused",
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.20.0", Paused: true},
			}
			Expect(k8sClient.Create(ctx, parent)).To(Succeed())
			DeferCleanup(func() { Expect(k8sClient.Delete(ctx, parent)).To(Succeed()) })

			group := &upgradev1alpha1.NodeGroupUpgrade{
				Name: "parent-paused-workers",
				Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
					TargetVersion: toVersion,
					Role:          upgradev1alpha1.RoleWorker,
					Provider:      upgradev1alpha1.ProviderKubeadm,
					Strategy:      upgradev1alpha1.StrategyInPlace,
					Nodes:         []string{node.Name},
				},
			}
			setParent(group, parent)
			Expect(k8sClient.Create(ctx, group)).To(Succeed())
			DeferCleanup(func() { Expect(k8sClient.Delete(ctx, group)).To(Succeed()) })

			Eventually(func(g Gomega) {
				var got upgradev1alpha1.NodeGroupUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(group), &got)).To(Succeed())
				cond := meta.FindStatusCondition(got.Status.Conditions, pausedConditionType)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(cond.Reason).To(Equal("UpgradePaused"))
				g.Expect(cond.Message).To(ContainSubstring("parent-paused"))
			}, 30*time.Second, 250*time.Millisecond).Should(Succeed())
			Consistently(func() upgradev1alpha1.NodeGroupUpgradePhase {
				var got upgradev1alpha1.NodeGroupUpgrade
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(group), &got)).To(Succeed())
				return got.Status.Phase
			}, 3*time.Second, 250*time.Millisecond).Should(BeEmpty())

			Eventually(func() error {
				var got upgradev1alpha1.KubernetesUpgrade
				if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(parent), &got); err != nil {
					return err
				}
				got.Spec.Paused = false
				return k8sClient.Update(ctx, &got)
			}, 10*time.Second, 250*time.Millisecond).Should(Succeed())

			Eventually(func(g Gomega) {
				var got upgradev1alpha1.NodeGroupUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(group), &got)).To(Succeed())
				g.Expect(got.Status.Phase).To(Equal(upgradev1alpha1.NGComplete))
				g.Expect(meta.IsStatusConditionTrue(got.Status.Conditions, pausedConditionType)).To(BeFalse())
			}, 30*time.Second, 250*time.Millisecond).Should(Succeed())
		})
	})

	// A group made by hand would skip the KubernetesUpgrade's preflight,
	// lease, ordering and version-skew checks.
	Context("When no KubernetesUpgrade owns the group", func() {
		It("says so and leaves the group's nodes alone", func() {
			ctx := context.Background()
			node := &corev1.Node{Name: "envtest-hand-made-group"}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())
			node.Status = corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				NodeInfo:   corev1.NodeSystemInfo{KubeletVersion: "v1.29.0"},
			}
			Expect(k8sClient.Status().Update(ctx, node)).To(Succeed())
			DeferCleanup(func() { Expect(k8sClient.Delete(ctx, node)).To(Succeed()) })

			group := &upgradev1alpha1.NodeGroupUpgrade{
				Name: "hand-made",
				Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
					TargetVersion: "v1.30.0",
					Role:          upgradev1alpha1.RoleWorker,
					Provider:      upgradev1alpha1.ProviderKubeadm,
					Strategy:      upgradev1alpha1.StrategyInPlace,
					Nodes:         []string{node.Name},
				},
			}
			Expect(k8sClient.Create(ctx, group)).To(Succeed())
			DeferCleanup(func() { Expect(k8sClient.Delete(ctx, group)).To(Succeed()) })

			Eventually(func(g Gomega) {
				var got upgradev1alpha1.NodeGroupUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(group), &got)).To(Succeed())
				cond := meta.FindStatusCondition(got.Status.Conditions, orphanedConditionType)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(cond.Message).To(ContainSubstring("No KubernetesUpgrade owns this group"))
			}, 30*time.Second, 250*time.Millisecond).Should(Succeed())
			Consistently(func(g Gomega) {
				var got upgradev1alpha1.NodeGroupUpgrade
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(group), &got)).To(Succeed())
				g.Expect(got.Status.Phase).To(BeEmpty())
				var n corev1.Node
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(node), &n)).To(Succeed())
				g.Expect(n.Spec.Unschedulable).To(BeFalse())
			}, 3*time.Second, 250*time.Millisecond).Should(Succeed())
		})
	})
})

// createInertParent creates a KubernetesUpgrade to own a group under test.
// Its target is a downgrade, so the upgrade fails at discovery and leaves
// alone the group and nodes the test drives.
func createInertParent(ctx context.Context, name string) *upgradev1alpha1.KubernetesUpgrade {
	parent := &upgradev1alpha1.KubernetesUpgrade{
		Name: "parent-of-" + name,
		Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.20.0"},
	}
	Expect(k8sClient.Create(ctx, parent)).To(Succeed())
	DeferCleanup(func() { Expect(k8sClient.Delete(ctx, parent)).To(Succeed()) })
	return parent
}
