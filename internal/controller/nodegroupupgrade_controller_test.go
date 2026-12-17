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
	"k8s.io/utils/ptr"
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

	// Worker groups upgrade in parallel, so a long pass of one group, such
	// as a drain of many pods, must not hold up another's.
	Context("When two groups are under way at once", func() {
		It("reconciles them at the same time", func() {
			ctx := context.Background()
			for _, name := range []string{overlapGroupPrefix + "a", overlapGroupPrefix + "b"} {
				node := &corev1.Node{Name: name + "-node"}
				Expect(k8sClient.Create(ctx, node)).To(Succeed())
				DeferCleanup(func() { Expect(k8sClient.Delete(ctx, node)).To(Succeed()) })
				node.Status = corev1.NodeStatus{
					Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
					NodeInfo:   corev1.NodeSystemInfo{KubeletVersion: "v1.30.0"},
				}
				Expect(k8sClient.Status().Update(ctx, node)).To(Succeed())

				group := &upgradev1alpha1.NodeGroupUpgrade{
					Name: name,
					Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
						TargetVersion: "v1.30.0",
						Role:          upgradev1alpha1.RoleWorker,
						Provider:      upgradev1alpha1.ProviderKubeadm,
						Strategy:      upgradev1alpha1.StrategyInPlace,
						Nodes:         []string{node.Name},
					},
				}
				setParent(group, createInertParent(ctx, name))
				Expect(k8sClient.Create(ctx, group)).To(Succeed())
				DeferCleanup(func() { Expect(k8sClient.Delete(ctx, group)).To(Succeed()) })
			}

			for _, name := range []string{overlapGroupPrefix + "a", overlapGroupPrefix + "b"} {
				Eventually(func() upgradev1alpha1.NodeGroupUpgradePhase {
					var got upgradev1alpha1.NodeGroupUpgrade
					if err := k8sClient.Get(ctx, types.NamespacedName{Name: name}, &got); err != nil {
						return ""
					}
					return got.Status.Phase
				}, time.Minute, 250*time.Millisecond).Should(Equal(upgradev1alpha1.NGComplete))
			}
			Expect(groupOverlap.most.Load()).To(BeNumerically("==", 2),
				"the two groups' passes never ran at the same time")
		})
	})

	// Picking a batch would otherwise fail on every pass, and a running
	// group takes edits to its settings, so a malformed value is refused
	// when it is written.
	Context("When a group's maxUnavailable is malformed", func() {
		It("is refused by the API", func() {
			ctx := context.Background()
			bad := intstr.FromString("half")
			group := &upgradev1alpha1.NodeGroupUpgrade{
				Name: "bad-max-unavailable",
				Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
					TargetVersion:  "v1.30.0",
					Role:           upgradev1alpha1.RoleWorker,
					Provider:       upgradev1alpha1.ProviderKubeadm,
					Strategy:       upgradev1alpha1.StrategyInPlace,
					Nodes:          []string{"envtest-bad-max-unavailable"},
					MaxUnavailable: &bad,
				},
			}
			setParent(group, createInertParent(ctx, "bad-max-unavailable"))
			err := k8sClient.Create(ctx, group)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("maxUnavailable must be a count of 0 or more"))
		})
	})

	// A batch of no nodes, a drain timeout of nothing, a negative grace
	// period, or forcing a drain almost as soon as a PodDisruptionBudget
	// blocks it, would each do something other than what it reads as.
	Context("When a group's drain or batch settings defeat their purpose", func() {
		It("is refused by the API", func() {
			ctx := context.Background()
			parent := createInertParent(ctx, "bad-drain")
			group := func(name string, batchSize *int32, drain upgradev1alpha1.DrainPolicy) *upgradev1alpha1.NodeGroupUpgrade {
				g := &upgradev1alpha1.NodeGroupUpgrade{
					Name: name,
					Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
						TargetVersion: "v1.30.0",
						Role:          upgradev1alpha1.RoleWorker,
						Provider:      upgradev1alpha1.ProviderKubeadm,
						Strategy:      upgradev1alpha1.StrategyInPlace,
						Nodes:         []string{"envtest-" + name},
						BatchSize:     batchSize,
						Drain:         drain,
					},
				}
				setParent(g, parent)
				return g
			}
			for want, g := range map[string]*upgradev1alpha1.NodeGroupUpgrade{
				"spec.batchSize in body should be greater than or equal to 1": group("no-batch", ptr.To(int32(0)),
					upgradev1alpha1.DrainPolicy{}),
				"spec.drain.timeoutSeconds in body should be greater than or equal to 1": group("no-drain-wait", nil,
					upgradev1alpha1.DrainPolicy{TimeoutSeconds: ptr.To(int32(0))}),
				"spec.drain.gracePeriodSeconds in body should be greater than or equal to 0": group("negative-grace", nil,
					upgradev1alpha1.DrainPolicy{GracePeriodSeconds: ptr.To(int32(-1))}),
				"timeoutSeconds must be at least 60 when force is true": group("short-forced-drain", nil,
					upgradev1alpha1.DrainPolicy{Force: true, TimeoutSeconds: ptr.To(int32(59))}),
			} {
				err := k8sClient.Create(ctx, g)
				Expect(err).To(HaveOccurred(), g.Name)
				Expect(err.Error()).To(ContainSubstring(want), g.Name)
			}
			for _, g := range []*upgradev1alpha1.NodeGroupUpgrade{
				group("forced-after-a-minute", ptr.To(int32(1)),
					upgradev1alpha1.DrainPolicy{Force: true, TimeoutSeconds: ptr.To(int32(60)), GracePeriodSeconds: ptr.To(int32(0))}),
				group("short-wait-not-forced", nil, upgradev1alpha1.DrainPolicy{TimeoutSeconds: ptr.To(int32(30))}),
			} {
				Expect(k8sClient.Create(ctx, g)).To(Succeed(), g.Name)
				Expect(k8sClient.Delete(ctx, g)).To(Succeed())
			}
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
