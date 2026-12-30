//go:build e2e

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

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
	"github.com/Ningendo7/kubernetes-upgrade-operator/test/utils"
)

// namespace where the project is deployed in
const namespace = "kubernetes-upgrade-operator-system"

// executorNamespace is where the operator runs its executor Jobs.
const executorNamespace = "kubernetes-upgrade-operator-executor"

// managerDeployment is the name of the controller-manager Deployment.
const managerDeployment = "kubernetes-upgrade-operator-controller-manager"

// serviceAccountName created for the project
const serviceAccountName = "kubernetes-upgrade-operator-controller-manager"

// metricsServiceName is the name of the metrics service of the project
const metricsServiceName = "kubernetes-upgrade-operator-controller-manager-metrics-service"

// metricsRoleBindingName is the name of the RBAC that will be created to allow get the metrics data
const metricsRoleBindingName = "kubernetes-upgrade-operator-metrics-binding"

var _ = Describe("Manager", Ordered, func() {
	var controllerPodName string

	// Before running the tests, set up the environment by creating the namespace,
	// enforce the restricted security policy to the namespace, installing CRDs,
	// and deploying the controller.
	BeforeAll(func() {
		By("creating manager namespace")
		cmd := exec.Command("kubectl", "create", "ns", namespace)
		_, err := utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to create namespace")

		By("labeling the namespace to enforce the restricted security policy")
		cmd = exec.Command("kubectl", "label", "--overwrite", "ns", namespace,
			"pod-security.kubernetes.io/enforce=restricted")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to label namespace with restricted policy")

		By("installing CRDs")
		cmd = exec.Command("make", "install")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to install CRDs")

		// Not make deploy, which writes the image into
		// config/manager/kustomization.yaml: running the suite must leave
		// the working tree as it was.
		By("deploying the controller-manager and the executor namespace")
		for _, dir := range []string{"config/executor", "config/default"} {
			cmd = exec.Command("sh", "-c", "bin/kustomize build "+dir+" | kubectl apply -f -")
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to apply %s", dir)
		}
		cmd = exec.Command("kubectl", "-n", namespace, "set", "image", "deployment/"+managerDeployment,
			"manager="+managerImage)
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred())
		cmd = exec.Command("kubectl", "-n", namespace, "set", "env", "deployment/"+managerDeployment,
			"EXECUTOR_IMAGE="+executorImage)
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred())
		cmd = exec.Command("kubectl", "-n", namespace, "rollout", "status", "deployment/"+managerDeployment,
			"--timeout=3m")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "The controller-manager did not become ready")
	})

	// After all tests have been executed, clean up by undeploying the controller, uninstalling CRDs,
	// and deleting the namespace.
	AfterAll(func() {
		By("cleaning up the curl pod for metrics")
		cmd := exec.Command("kubectl", "delete", "pod", "curl-metrics", "-n", namespace)
		_, _ = utils.Run(cmd)

		// Upgrades and their node groups carry finalizers only the running
		// operator removes. Deleting the CRDs waits for every object of
		// their kind to go, so with the operator already gone it would
		// wait forever.
		By("deleting every upgrade while the operator can still finalize it")
		cmd = exec.Command("kubectl", "delete", "kubernetesupgrades,nodegroupupgrades",
			"--all", "--all-namespaces", "--timeout=2m")
		_, _ = utils.Run(cmd)

		By("undeploying the controller-manager")
		cmd = exec.Command("make", "undeploy")
		_, _ = utils.Run(cmd)

		By("uninstalling CRDs")
		cmd = exec.Command("make", "uninstall")
		_, _ = utils.Run(cmd)

		By("removing manager namespace")
		cmd = exec.Command("kubectl", "delete", "ns", namespace)
		_, _ = utils.Run(cmd)
	})

	// After each test, check for failures and collect logs, events,
	// and pod descriptions for debugging.
	AfterEach(func() {
		specReport := CurrentSpecReport()
		if specReport.Failed() {
			// By label, not the pod name seen earlier: the upgrade spec
			// replaces the pods, the kubelet upgrade restarts them, and
			// either replica can hold the lease.
			By("Fetching controller manager pod logs")
			cmd := exec.Command("kubectl", "logs", "-l", "control-plane=controller-manager", "-n", namespace,
				"--prefix", "--tail=500")
			controllerLogs, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Controller logs:\n %s", controllerLogs)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Controller logs: %s", err)
			}

			By("Fetching Kubernetes events")
			cmd = exec.Command("kubectl", "get", "events", "-n", namespace, "--sort-by=.lastTimestamp")
			eventsOutput, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Kubernetes events:\n%s", eventsOutput)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Kubernetes events: %s", err)
			}

			// What an upgrade that failed or stopped says about why, and
			// the log of each executor Job: the operator keeps a failed
			// Job, and its log is where a node's own error is.
			By("Fetching the upgrades' status and the executor Jobs' logs")
			for _, args := range [][]string{
				{"get", "kubernetesupgrades,nodegroupupgrades", "-o", "yaml"},
				{"-n", executorNamespace, "get", "jobs,pods", "-o", "wide"},
				{"-n", executorNamespace, "logs", "-l", "batch.kubernetes.io/job-name", "--all-containers",
					"--prefix", "--tail=100", "--max-log-requests=20"},
			} {
				out, err := utils.Run(exec.Command("kubectl", args...))
				_, _ = fmt.Fprintf(GinkgoWriter, "kubectl %s:\n%s\n", strings.Join(args, " "), out)
				if err != nil {
					_, _ = fmt.Fprintf(GinkgoWriter, "Failed to run it: %s\n", err)
				}
			}

			By("Fetching curl-metrics logs")
			cmd = exec.Command("kubectl", "logs", "curl-metrics", "-n", namespace)
			metricsOutput, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Metrics logs:\n %s", metricsOutput)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get curl-metrics logs: %s", err)
			}

			By("Fetching controller manager pod description")
			cmd = exec.Command("kubectl", "describe", "pod", controllerPodName, "-n", namespace)
			podDescription, err := utils.Run(cmd)
			if err == nil {
				fmt.Println("Pod description:\n", podDescription)
			} else {
				fmt.Println("Failed to describe controller pod")
			}
		}
	})

	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(time.Second)

	Context("Manager", func() {
		It("should run successfully", func() {
			By("validating that the controller-manager pod is running as expected")
			verifyControllerUp := func(g Gomega) {
				By("getting the name of the controller-manager pod")
				cmd := exec.Command("kubectl", "get",
					"pods", "-l", "control-plane=controller-manager",
					"-o", "go-template={{ range .items }}"+
						"{{ if not .metadata.deletionTimestamp }}"+
						"{{ .metadata.name }}"+
						"{{ \"\\n\" }}{{ end }}{{ end }}",
					"-n", namespace,
				)

				podOutput, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred(), "Failed to retrieve controller-manager pod information")
				podNames := utils.GetNonEmptyLines(podOutput)
				replicas, err := kubectl("-n", namespace, "get", "deployment", managerDeployment,
					"-o", "jsonpath={.spec.replicas}")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(fmt.Sprint(len(podNames))).To(Equal(replicas), "expected one pod per replica")
				// Any of them serves metrics: only the reconcilers wait for the lease.
				controllerPodName = podNames[0]
				g.Expect(controllerPodName).To(ContainSubstring("controller-manager"))

				By("validating the pods' status")
				for _, name := range podNames {
					cmd = exec.Command("kubectl", "get",
						"pods", name, "-o", "jsonpath={.status.phase}",
						"-n", namespace,
					)
					output, err := utils.Run(cmd)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(output).To(Equal("Running"), "Incorrect controller-manager pod status")
				}
			}
			Eventually(verifyControllerUp).Should(Succeed())

			By("checking the leader holds the lease in kube-system, under its install's namespace")
			Eventually(func(g Gomega) {
				holder, err := kubectl("-n", "kube-system", "get", "lease", "e6f48364.ningendo7.github.io",
					"-o", "jsonpath={.spec.holderIdentity}")
				g.Expect(err).NotTo(HaveOccurred())
				pod, ok := strings.CutPrefix(holder, namespace+"/")
				g.Expect(ok).To(BeTrue(), "holder %q does not name the namespace %s", holder, namespace)
				pod, _, _ = strings.Cut(pod, "_")
				_, err = kubectl("-n", namespace, "get", "pod", pod)
				g.Expect(err).NotTo(HaveOccurred(), "holder %q is not a manager pod", holder)
			}).Should(Succeed())

			By("checking the PodDisruptionBudget covers every replica and lets a drain take one")
			Eventually(func(g Gomega) {
				replicas, err := kubectl("-n", namespace, "get", "deployment", managerDeployment,
					"-o", "jsonpath={.spec.replicas}")
				g.Expect(err).NotTo(HaveOccurred())
				budget, err := kubectl("-n", namespace, "get", "poddisruptionbudget", managerDeployment,
					"-o", "jsonpath={.status.expectedPods} {.status.disruptionsAllowed}")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(budget).To(Equal(replicas + " 1"))
			}).Should(Succeed())
		})

		It("should ensure the metrics endpoint is serving metrics", func() {
			By("creating a ClusterRoleBinding for the service account to allow access to metrics")
			cmd := exec.Command("kubectl", "create", "clusterrolebinding", metricsRoleBindingName,
				"--clusterrole=kubernetes-upgrade-operator-metrics-reader",
				fmt.Sprintf("--serviceaccount=%s:%s", namespace, serviceAccountName),
			)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to create ClusterRoleBinding")

			By("validating that the metrics service is available")
			cmd = exec.Command("kubectl", "get", "service", metricsServiceName, "-n", namespace)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Metrics service should exist")

			By("getting the service account token")
			token, err := serviceAccountToken()
			Expect(err).NotTo(HaveOccurred())
			Expect(token).NotTo(BeEmpty())

			By("ensuring the controller pod is ready")
			verifyControllerPodReady := func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pod", controllerPodName, "-n", namespace,
					"-o", "jsonpath={.status.conditions[?(@.type=='Ready')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("True"), "Controller pod not ready")
			}
			Eventually(verifyControllerPodReady, 3*time.Minute, time.Second).Should(Succeed())

			By("verifying that the controller manager is serving the metrics server")
			verifyMetricsServerStarted := func(g Gomega) {
				cmd := exec.Command("kubectl", "logs", controllerPodName, "-n", namespace)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("Serving metrics server"),
					"Metrics server not yet started")
			}
			Eventually(verifyMetricsServerStarted, 3*time.Minute, time.Second).Should(Succeed())

			// +kubebuilder:scaffold:e2e-metrics-webhooks-readiness

			By("creating the curl-metrics pod to access the metrics endpoint")
			curlLoop := fmt.Sprintf("for i in $(seq 1 30); do curl -v -k -H 'Authorization: Bearer %s' "+
				"https://%s.%s.svc.cluster.local:8443/metrics && exit 0 || sleep 2; done; exit 1",
				token, metricsServiceName, namespace)
			cmd = exec.Command("kubectl", "run", "curl-metrics", "--restart=Never",
				"--namespace", namespace,
				"--image=curlimages/curl:latest",
				"--overrides",
				fmt.Sprintf(`{
					"spec": {
						"containers": [{
							"name": "curl",
							"image": "curlimages/curl:latest",
							"command": ["/bin/sh", "-c"],
							"args": [%q],
							"securityContext": {
								"readOnlyRootFilesystem": true,
								"allowPrivilegeEscalation": false,
								"capabilities": {
									"drop": ["ALL"]
								},
								"runAsNonRoot": true,
								"runAsUser": 1000,
								"seccompProfile": {
									"type": "RuntimeDefault"
								}
							}
						}],
						"serviceAccountName": "%s"
					}
				}`, curlLoop, serviceAccountName))
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to create curl-metrics pod")

			By("waiting for the curl-metrics pod to complete.")
			verifyCurlUp := func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pods", "curl-metrics",
					"-o", "jsonpath={.status.phase}",
					"-n", namespace)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("Succeeded"), "curl pod in wrong status")
			}
			Eventually(verifyCurlUp, 5*time.Minute).Should(Succeed())

			By("getting the metrics by checking curl-metrics logs")
			verifyMetricsAvailable := func(g Gomega) {
				metricsOutput, err := getMetricsOutput()
				g.Expect(err).NotTo(HaveOccurred(), "Failed to retrieve logs from curl pod")
				g.Expect(metricsOutput).NotTo(BeEmpty())
				g.Expect(metricsOutput).To(ContainSubstring("< HTTP/1.1 200 OK"))
			}
			Eventually(verifyMetricsAvailable, 2*time.Minute).Should(Succeed())
		})

		// +kubebuilder:scaffold:e2e-webhooks-checks

		It("should discover node groups end-to-end without touching the real kind node", func() {
			// This deliberately never lets the KubernetesUpgrade progress
			// past Prechecks: kind's real node is the only node in the
			// cluster (including the one running this very test's pods),
			// so letting a real Draining/Upgrading phase cordon or evict
			// anything on it would risk breaking the rest of the e2e
			// suite. Instead, spec.scope.nodeSelector restricts discovery
			// to synthetic Node objects that carry a unique test label -
			// the real kind node is never selected, and the synthetic
			// nodes never report Ready (nothing runs a real kubelet for
			// them), so Prechecks' node-health gate holds indefinitely.
			// That still exercises discovery/classification, child
			// creation, and RBAC/CRD schema for real, against a real
			// deployed operator and apiserver.
			const testName = "e2e-discovery-test"
			const scopeLabelKey = "upgrade.ningendo7.github.io/e2e-test"

			By("determining the cluster's current Kubernetes version")
			cmd := exec.Command("kubectl", "get", "--raw", "/version")
			versionOutput, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			var versionInfo struct {
				GitVersion string `json:"gitVersion"`
			}
			Expect(json.Unmarshal([]byte(versionOutput), &versionInfo)).To(Succeed())

			current, err := k8sutil.ParseVersion(versionInfo.GitVersion)
			Expect(err).NotTo(HaveOccurred())
			// A patch release, not the next minor: the scope leaves the kind
			// control plane out, and workers must never be taken to a newer
			// minor than a control plane the upgrade does not include.
			targetVersion := fmt.Sprintf("v%d.%d.%d", current.Major(), current.Minor(), current.Patch()+1)

			By("creating synthetic Nodes scoped out of the real kind node")
			eksNodeManifest := fmt.Sprintf(`
apiVersion: v1
kind: Node
metadata:
  name: e2e-fake-eks-worker
  labels:
    %s: "true"
    eks.amazonaws.com/nodegroup: ng-1
spec:
  providerID: aws:///us-east-1a/i-0e2efakeinstance01
`, scopeLabelKey)
			kubeadmNodeManifest := fmt.Sprintf(`
apiVersion: v1
kind: Node
metadata:
  name: e2e-fake-kubeadm-worker
  labels:
    %s: "true"
`, scopeLabelKey)

			// A Windows worker, which the executor's Linux Jobs cannot run
			// on: discovery leaves it out and counts it in status.
			windowsNodeManifest := fmt.Sprintf(`
apiVersion: v1
kind: Node
metadata:
  name: e2e-fake-windows-worker
  labels:
    %s: "true"
    kubernetes.io/os: windows
`, scopeLabelKey)

			for _, manifest := range []string{eksNodeManifest, kubeadmNodeManifest, windowsNodeManifest} {
				cmd := exec.Command("kubectl", "apply", "-f", "-")
				cmd.Stdin = strings.NewReader(manifest)
				_, err := utils.Run(cmd)
				Expect(err).NotTo(HaveOccurred())
			}
			// Discovery plans each group from its members' kubelet versions,
			// which a real kubelet reports in status. Report the cluster's
			// version, but no Ready condition, so the gate described above
			// still holds.
			kubeletStatus := fmt.Sprintf(`{"status":{"nodeInfo":{"kubeletVersion":%q}}}`, versionInfo.GitVersion)
			for _, name := range []string{"e2e-fake-eks-worker", "e2e-fake-kubeadm-worker", "e2e-fake-windows-worker"} {
				cmd := exec.Command("kubectl", "patch", "node", name, "--subresource=status",
					"--type=merge", "-p", kubeletStatus)
				_, err := utils.Run(cmd)
				Expect(err).NotTo(HaveOccurred())
			}
			DeferCleanup(func() {
				_, _ = utils.Run(exec.Command("kubectl", "delete", "node",
					"e2e-fake-eks-worker", "e2e-fake-kubeadm-worker", "e2e-fake-windows-worker", "--ignore-not-found"))
			})

			upgradeManifest := func(name, overrides string) string {
				return fmt.Sprintf(`
apiVersion: upgrade.ningendo7.github.io/v1alpha1
kind: KubernetesUpgrade
metadata:
  name: %s
spec:
  targetVersion: %q
  scope:
    nodeSelector:
      matchLabels:
        %s: "true"
%s`, name, targetVersion, scopeLabelKey, overrides)
			}
			children := func(name string) []string {
				out, err := kubectl("get", "nodegroupupgrade",
					"-l", "upgrade.ningendo7.github.io/kubernetesupgrade="+name,
					"-o", "jsonpath={.items[*].metadata.name}")
				Expect(err).NotTo(HaveOccurred())
				return strings.Fields(out)
			}

			// The operator has no adapter for EKS managed node groups yet,
			// so an upgrade that includes one fails at discovery, naming the
			// group and the provider it was classified as, before it plans
			// anything.
			By("refusing an upgrade that includes a node group no adapter can upgrade")
			Expect(kubectlApply(upgradeManifest(testName, ""))).To(Succeed())
			DeferCleanup(func() {
				_, _ = kubectl("delete", "kubernetesupgrade", testName, "--ignore-not-found")
			})
			Eventually(func(g Gomega) {
				g.Expect(upgradeField(g, testName, "{.status.phase}")).To(Equal("Failed"))
				msg := upgradeField(g, testName, "{.status.message}")
				g.Expect(msg).To(ContainSubstring(`node group "eks-ng-1" is AWSEKSManagedNodeGroup`))
				g.Expect(msg).To(ContainSubstring("cannot upgrade yet"))
			}, 2*time.Minute, 2*time.Second).Should(Succeed())
			Expect(children(testName)).To(BeEmpty())
			// A failed upgrade holds the lease until it is deleted.
			_, err = kubectl("delete", "kubernetesupgrade", testName, "--timeout=2m")
			Expect(err).NotTo(HaveOccurred())

			By("discovering the rest once that group is skipped")
			skipName := testName + "-skip"
			Expect(kubectlApply(upgradeManifest(skipName,
				"  groupOverrides:\n    - {groupName: eks-ng-1, skip: true}\n"))).To(Succeed())
			DeferCleanup(func() {
				_, _ = kubectl("delete", "kubernetesupgrade", skipName, "--ignore-not-found")
			})
			type discoveredGroup struct {
				Name      string `json:"name"`
				Provider  string `json:"provider"`
				Role      string `json:"role"`
				Strategy  string `json:"strategy"`
				NodeCount int    `json:"nodeCount"`
			}
			var groups []discoveredGroup
			Eventually(func(g Gomega) {
				output := upgradeField(g, skipName, "{.status.discoveredGroups}")
				g.Expect(output).NotTo(BeEmpty())
				g.Expect(json.Unmarshal([]byte(output), &groups)).To(Succeed())
				g.Expect(groups).To(HaveLen(1))
			}, 2*time.Minute, 2*time.Second).Should(Succeed())
			Expect(groups[0].Name).To(Equal("workers"))
			Expect(groups[0].Provider).To(Equal("Kubeadm"))
			Expect(groups[0].Strategy).To(Equal("InPlace"))
			Expect(groups[0].NodeCount).To(Equal(1), "the Windows worker is in the workers group")
			Expect(upgradeField(Default, skipName, "{.status.excludedNodes}")).To(MatchJSON(
				`[{"reason":"NotLinux","nodeCount":1,"nodes":["e2e-fake-windows-worker"]}]`))
			Expect(children(skipName)).To(HaveLen(1))

			By("confirming the upgrade never leaves Prechecks, since the synthetic nodes never report Ready")
			Consistently(func(g Gomega) {
				g.Expect(upgradeField(g, skipName, "{.status.phase}")).To(BeElementOf("Discovering", "Prechecks"))
			}, 15*time.Second, 3*time.Second).Should(Succeed())

			By("confirming the upgrade says which node it waits for")
			Eventually(func(g Gomega) {
				g.Expect(upgradeField(g, skipName, `{.status.conditions[?(@.type=="Waiting")].message}`)).
					To(ContainSubstring("e2e-fake-kubeadm-worker"))
			}, time.Minute, 3*time.Second).Should(Succeed())
		})

		It("should reject an invalid or changed target version at the API", func() {
			err := kubectlApply(`
apiVersion: upgrade.ningendo7.github.io/v1alpha1
kind: KubernetesUpgrade
metadata: {name: e2e-invalid}
spec: {targetVersion: "latest"}
`)
			Expect(err).To(HaveOccurred(), "a target that is not a version must be rejected")

			Expect(kubectlApply(`
apiVersion: upgrade.ningendo7.github.io/v1alpha1
kind: KubernetesUpgrade
metadata: {name: e2e-immutable}
spec: {targetVersion: "v1.0.0", paused: true}
`)).To(Succeed())
			DeferCleanup(func() {
				_, _ = kubectl("delete", "kubernetesupgrade", "e2e-immutable", "--ignore-not-found")
			})
			_, err = kubectl("patch", "kubernetesupgrade", "e2e-immutable",
				"--type=merge", "-p", `{"spec":{"targetVersion":"v1.0.1"}}`)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("targetVersion is immutable"))
		})

		// The executor namespace runs privileged pods, so its admission
		// policies (config/executor/admission_policy.yaml) let only the
		// operator create Jobs there, with the manager's EXECUTOR_IMAGE,
		// and no one create a pod there directly or exec into one.
		It("should admit only the operator's executor Jobs to the executor namespace", func() {
			job := func(name, image string) string {
				return fmt.Sprintf(`
apiVersion: batch/v1
kind: Job
metadata: {name: %s, namespace: %s}
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      serviceAccountName: kubernetes-upgrade-operator-executor
      automountServiceAccountToken: false
      containers: [{name: c, image: %q, command: [sleep, "300"]}]
`, name, executorNamespace, image)
			}
			create := func(manifest string, args ...string) error {
				cmd := exec.CommandContext(context.Background(), "kubectl",
					append([]string{"create", "-f", "-"}, args...)...)
				cmd.Stdin = strings.NewReader(manifest)
				_, err := utils.Run(cmd)
				return err
			}
			operator := "--as=system:serviceaccount:" + namespace + ":" + serviceAccountName

			err := create(job("kuo-e2e-admin", executorImage))
			Expect(err).To(HaveOccurred(), "a Job not created by the operator must be refused")
			Expect(err.Error()).To(ContainSubstring("creates Jobs in the executor namespace"))

			err = create(job("kuo-e2e-image", "debian:12-slim"), operator)
			Expect(err).To(HaveOccurred(), "a Job with another image must be refused")
			Expect(err.Error()).To(ContainSubstring(executorImage))

			Expect(create(job("kuo-e2e-policy", executorImage), operator)).To(Succeed())
			DeferCleanup(func() {
				_, _ = kubectl("-n", executorNamespace, "delete", "job", "kuo-e2e-policy", "--ignore-not-found")
			})
			_, err = kubectl("-n", executorNamespace, "wait", "--for=condition=Ready", "pod",
				"-l", "job-name=kuo-e2e-policy", "--timeout=2m")
			Expect(err).NotTo(HaveOccurred(), "the Job controller must create the operator's Job's pod")

			_, err = kubectl("-n", executorNamespace, "exec", "job/kuo-e2e-policy", "--", "true")
			Expect(err).To(HaveOccurred(), "exec into an executor pod must be refused")
			Expect(err.Error()).To(ContainSubstring("pods/exec"))

			_, err = kubectl("-n", executorNamespace, "run", "e2e-direct", "--image="+executorImage,
				"--restart=Never", "--", "true")
			Expect(err).To(HaveOccurred(), "a pod not created by the Job controller must be refused")
			Expect(err.Error()).To(ContainSubstring("only the Job controller creates pods"))
		})

		// This spec changes the cluster for real: every node goes to the
		// target version through the operator's own executor Jobs. It runs
		// last, and along the way checks what only a real cluster can show:
		// a PodDisruptionBudget holding a drain without being overridden
		// until an edit to the running upgrade forces it, settings that
		// cannot change mid-upgrade refused, a second upgrade queued behind
		// the first, the operator resuming after its pod is replaced
		// mid-upgrade, and the control plane upgraded in stages with etcd
		// healthy at the end. It runs against
		// one control-plane node (make test-e2e) and three (make
		// test-e2e-ha).
		It("should upgrade every node in place to the target version", func() {
			const (
				upgradeName = "e2e-upgrade"
				queuedName  = "e2e-upgrade-queued"
				workloadNS  = "e2e-workload"
			)
			target := e2eTargetVersion()

			By("checking every node starts below the target")
			versions, err := kubectl("get", "nodes", "-o", "jsonpath={.items[*].status.nodeInfo.kubeletVersion}")
			Expect(err).NotTo(HaveOccurred())
			Expect(strings.Fields(versions)).NotTo(BeEmpty())
			for v := range strings.FieldsSeq(versions) {
				cmp, err := k8sutil.CompareVersions(v, target)
				Expect(err).NotTo(HaveOccurred())
				Expect(cmp).To(BeNumerically("<", 0),
					"node at %s is not below %s; recreate the e2e cluster", v, target)
			}

			// Kind installs the kubelet, kubeadm and kubectl as plain
			// binaries, which the control-plane nodes keep; the workers get
			// them from their Debian packages, so the upgrade replaces each
			// both ways.
			By("installing each worker's kubelet, kubeadm and kubectl from the Kubernetes Debian packages")
			workerOut, err := kubectl("get", "nodes", "-l", "!node-role.kubernetes.io/control-plane",
				"-o", "jsonpath={.items[*].metadata.name}")
			Expect(err).NotTo(HaveOccurred())
			workerNodes := strings.Fields(workerOut)
			Expect(workerNodes).NotTo(BeEmpty())
			projectDir, err := utils.GetProjectDir()
			Expect(err).NotTo(HaveOccurred())
			repoKey, err := os.ReadFile(filepath.Join(projectDir, "hack", "pkgs.k8s.io-release-key.asc"))
			Expect(err).NotTo(HaveOccurred())
			for _, node := range workerNodes {
				install := exec.CommandContext(context.Background(), containerTool(), "exec", "-i", node,
					"sh", "-c", installKubeTools)
				install.Stdin = bytes.NewReader(repoKey)
				out, err := install.CombinedOutput()
				Expect(err).NotTo(HaveOccurred(), string(out))
				_, err = kubectl("wait", "--for=condition=Ready", "node/"+node, "--timeout=3m")
				Expect(err).NotTo(HaveOccurred())
			}
			readySince := map[string]string{}
			for _, node := range workerNodes {
				readySince[node] = nodeReadySince(Default, node)
			}

			behindHAProxy := os.Getenv("E2E_LOAD_BALANCER") == "haproxy"
			if behindHAProxy {
				By("checking the API servers are behind HAProxy")
				out, err := exec.CommandContext(context.Background(), containerTool(), "inspect", "-f",
					"{{.Config.Image}}", os.Getenv("KIND_CLUSTER")+"-external-load-balancer").CombinedOutput()
				Expect(err).NotTo(HaveOccurred(), string(out))
				Expect(strings.TrimSpace(string(out))).To(Equal(os.Getenv("E2E_HAPROXY_IMAGE")))
			}

			wantProvider := "Generic"
			if override := os.Getenv("E2E_PROVIDER_OVERRIDE"); override != "" {
				By("annotating every node to be upgraded by the " + override + " provider")
				_, err = kubectl("annotate", "nodes", "--all", "--overwrite",
					upgrade.ProviderOverrideAnnotation+"="+override)
				Expect(err).NotTo(HaveOccurred())
				DeferCleanup(func() { _, _ = kubectl("annotate", "nodes", "--all", upgrade.ProviderOverrideAnnotation+"-") })
				wantProvider = override
			}

			By("running a workload on the worker whose PodDisruptionBudget allows no eviction")
			_, err = kubectl("create", "namespace", workloadNS)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { _, _ = kubectl("delete", "namespace", workloadNS, "--wait=false") })
			Expect(kubectlApply(fmt.Sprintf(`
apiVersion: apps/v1
kind: Deployment
metadata: {name: web, namespace: %[1]s}
spec:
  replicas: 2
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      affinity:
        nodeAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            nodeSelectorTerms:
              - matchExpressions:
                  - {key: node-role.kubernetes.io/control-plane, operator: DoesNotExist}
      containers:
        - name: web
          image: registry.k8s.io/pause:3.10
          securityContext:
            allowPrivilegeEscalation: false
            runAsNonRoot: true
            runAsUser: 65535
            capabilities: {drop: [ALL]}
            seccompProfile: {type: RuntimeDefault}
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata: {name: web, namespace: %[1]s}
spec:
  minAvailable: 2
  selector: {matchLabels: {app: web}}
`, workloadNS))).To(Succeed())
			_, err = kubectl("-n", workloadNS, "rollout", "status", "deployment/web", "--timeout=3m")
			Expect(err).NotTo(HaveOccurred())

			By("creating the upgrade")
			Expect(kubectlApply(fmt.Sprintf(`
apiVersion: upgrade.ningendo7.github.io/v1alpha1
kind: KubernetesUpgrade
metadata: {name: %s}
spec:
  targetVersion: %q
  defaults: {drainTimeoutSeconds: 60}
`, upgradeName, target))).To(Succeed())
			DeferCleanup(func() {
				_, _ = kubectl("delete", "kubernetesupgrade", upgradeName, queuedName,
					"--ignore-not-found", "--timeout=2m")
			})
			stopWatch := make(chan struct{})
			var stopOnce sync.Once
			stopWatching := func() { stopOnce.Do(func() { close(stopWatch) }) }
			DeferCleanup(stopWatching)
			watched := watchControlPlane(target, stopWatch)

			By("checking every node passed preflight before any node changed")
			Eventually(func(g Gomega) {
				g.Expect(upgradeField(g, upgradeName, `{.status.conditions[?(@.type=="Preflight")].reason}`)).
					To(Equal("Passed"))
			}, 5*time.Minute, 2*time.Second).Should(Succeed())
			providers := strings.Fields(upgradeField(Default, upgradeName, "{.status.discoveredGroups[*].provider}"))
			Expect(providers).NotTo(BeEmpty())
			Expect(providers).To(HaveEach(wantProvider))

			By("creating a second upgrade, which waits for the first")
			Expect(kubectlApply(fmt.Sprintf(`
apiVersion: upgrade.ningendo7.github.io/v1alpha1
kind: KubernetesUpgrade
metadata: {name: %s}
spec: {targetVersion: %q}
`, queuedName, target))).To(Succeed())
			Eventually(func(g Gomega) {
				g.Expect(upgradeField(g, queuedName, "{.status.phase}")).To(Equal("Pending"))
				g.Expect(upgradeField(g, queuedName, `{.status.conditions[?(@.type=="Waiting")].status}`)).
					To(Equal("True"))
			}, time.Minute, 2*time.Second).Should(Succeed())
			holder, err := kubectl("-n", "kube-system", "get", "lease", "kubernetes-upgrade-operator-active-upgrade",
				"-o", "jsonpath={.spec.holderIdentity}")
			Expect(err).NotTo(HaveOccurred())
			uid, err := kubectl("get", "kubernetesupgrade", upgradeName, "-o", "jsonpath={.metadata.uid}")
			Expect(err).NotTo(HaveOccurred())
			Expect(holder).To(Equal(upgradeName+"/"+uid), "the upgrade lease in kube-system is not the running upgrade's")

			// The replacement pod must have somewhere to run: during the
			// control-plane upgrade the worker is still schedulable.
			By("replacing the operator's pod while the control plane is being upgraded")
			Eventually(func(g Gomega) {
				g.Expect(upgradeField(g, upgradeName, "{.status.phase}")).To(Equal("ControlPlaneUpgrade"))
			}, 5*time.Minute, 2*time.Second).Should(Succeed())
			_, err = kubectl("-n", namespace, "delete", "pod", "-l", "control-plane=controller-manager", "--wait=false")
			Expect(err).NotTo(HaveOccurred())

			By("checking etcd was saved on every control-plane node before the control plane changed")
			Expect(upgradeField(Default, upgradeName, `{.status.conditions[?(@.type=="EtcdSnapshot")].reason}`)).
				To(Equal("Taken"), upgradeField(Default, upgradeName, `{.status.conditions[?(@.type=="EtcdSnapshot")].message}`))
			cpNames, err := kubectl("get", "nodes", "-l", "node-role.kubernetes.io/control-plane",
				"-o", "jsonpath={.items[*].metadata.name}")
			Expect(err).NotTo(HaveOccurred())
			saved := utils.GetNonEmptyLines(upgradeField(Default, upgradeName,
				`{range .status.etcdSnapshots[*]}{.node} {.path} {.sizeBytes}{"\n"}{end}`))
			Expect(saved).To(HaveLen(len(strings.Fields(cpNames))), "one snapshot per control-plane node")
			for _, line := range saved {
				fields := strings.Fields(line)
				Expect(fields).To(HaveLen(3), line)
				Expect(strings.Fields(cpNames)).To(ContainElement(fields[0]))
				Expect(fields[1]).To(HaveSuffix("-" + target + ".db"))
				// Kind's nodes are containers named after them.
				out, err := exec.CommandContext(context.Background(), containerTool(), "exec", fields[0],
					"stat", "-c", "%a %U %s", fields[1], path.Dir(fields[1])).CombinedOutput()
				Expect(err).NotTo(HaveOccurred(), string(out))
				modes := utils.GetNonEmptyLines(string(out))
				Expect(modes).To(HaveLen(2), string(out))
				Expect(modes[0]).To(HavePrefix("600 root "), "the snapshot must be readable by root only")
				Expect(strings.Fields(modes[0])[2]).NotTo(Equal("0"))
				Expect(modes[1]).To(HavePrefix("700 root "), "the snapshot directory must be open to root only")
			}

			// The worker drains only after the whole control plane is
			// upgraded, which on three nodes takes about 15 minutes on a
			// fast machine.
			By("waiting for the worker's drain to report the PodDisruptionBudget, without evicting through it")
			Eventually(func(g Gomega) {
				g.Expect(upgradeField(g, upgradeName, `{.status.conditions[?(@.type=="DrainStuck")].status}`)).
					To(Equal("True"))
				g.Expect(upgradeField(g, upgradeName, `{.status.conditions[?(@.type=="DrainStuck")].message}`)).
					To(ContainSubstring("web-"))
			}, 40*time.Minute, 5*time.Second).Should(Succeed())
			running, err := kubectl("-n", workloadNS, "get", "pods", "-l", "app=web",
				"--field-selector=status.phase=Running", "-o", "name")
			Expect(err).NotTo(HaveOccurred())
			Expect(strings.Fields(running)).To(HaveLen(2), "a pod protected by the budget was evicted")

			// operating.md promises that behind a load balancer set up as it
			// says, no worker goes NotReady while the control-plane nodes'
			// etcd and API servers restart one after another.
			if behindHAProxy {
				By("checking no worker went NotReady while the control plane was upgraded")
				for _, node := range workerNodes {
					Expect(nodeReadySince(Default, node)).To(Equal(readySince[node]),
						"%s's Ready condition changed during the control-plane upgrade", node)
				}
			}

			workers := upgradeField(Default, upgradeName,
				`{.status.discoveredGroups[?(@.role=="Worker")].name}`)
			Expect(workers).NotTo(BeEmpty())
			workersChild := upgradeField(Default, upgradeName,
				`{.status.discoveredGroups[?(@.role=="Worker")].childRefName}`)

			By("refusing edits that would change how the started upgrade upgrades its groups")
			for _, patch := range []string{
				fmt.Sprintf(`{"spec":{"groupOverrides":[{"groupName":%q,"strategy":"InPlace"}]}}`, workers),
				fmt.Sprintf(`{"spec":{"groupOverrides":[{"groupName":%q,"skip":true}]}}`, workers),
				`{"spec":{"safety":{"skipEtcdSnapshot":true}}}`,
			} {
				_, err = kubectl("patch", "kubernetesupgrade", upgradeName, "--type=merge", "-p", patch)
				Expect(err).To(HaveOccurred(), patch)
				Expect(err.Error()).To(ContainSubstring("cannot change once the upgrade has started"), patch)
			}

			By("refusing to force a drain after too short a wait")
			_, err = kubectl("patch", "kubernetesupgrade", upgradeName, "--type=merge", "-p",
				`{"spec":{"defaults":{"forceDrainAfterTimeout":true,"drainTimeoutSeconds":30}}}`)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(
				"drainTimeoutSeconds must be at least 60 when forceDrainAfterTimeout is true"))

			By("forcing the stuck drain by editing the running upgrade")
			_, err = kubectl("patch", "kubernetesupgrade", upgradeName, "--type=merge", "-p",
				`{"spec":{"defaults":{"forceDrainAfterTimeout":true}}}`)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				force, err := kubectl("get", "nodegroupupgrade", workersChild, "-o", "jsonpath={.spec.drain.force}")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(force).To(Equal("true"))
			}, time.Minute, 2*time.Second).Should(Succeed())

			By("waiting for the upgrade to complete")
			Eventually(func(g Gomega) {
				phase := upgradeField(g, upgradeName, "{.status.phase}")
				g.Expect(phase).NotTo(Equal("Failed"), upgradeField(g, upgradeName, "{.status.message}"))
				g.Expect(phase).To(Equal("Complete"))
			}, 20*time.Minute, 5*time.Second).Should(Succeed())

			By("checking every node runs the target version, Ready and schedulable")
			nodes, err := kubectl("get", "nodes", "-o",
				`jsonpath={range .items[*]}{.metadata.name}={.status.nodeInfo.kubeletVersion},`+
					`{.spec.unschedulable},{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}`)
			Expect(err).NotTo(HaveOccurred())
			for _, line := range utils.GetNonEmptyLines(nodes) {
				Expect(line).To(HaveSuffix("="+target+",,True"), "node not upgraded, Ready and schedulable: %s", line)
			}
			By("checking the workers' tools were upgraded through their packages, still held, and the control plane's in place")
			for _, node := range workerNodes {
				for _, pkg := range []string{"kubelet", "kubeadm", "kubectl"} {
					out, err := exec.CommandContext(context.Background(), containerTool(), "exec", node,
						"dpkg-query", "-W", "-f", "${Version} ${Status}", pkg).CombinedOutput()
					Expect(err).NotTo(HaveOccurred(), string(out))
					Expect(string(out)).To(HavePrefix(strings.TrimPrefix(target, "v")+"-"), "%s on %s", pkg, node)
					Expect(string(out)).To(HaveSuffix(" hold ok installed"), "%s on %s", pkg, node)
				}
			}
			for node := range strings.FieldsSeq(cpNames) {
				out, err := exec.CommandContext(context.Background(), containerTool(), "exec", node,
					"dpkg", "-S", "/usr/bin/kubelet").CombinedOutput()
				Expect(err).To(HaveOccurred(), "%s's kubelet belongs to a package: %s", node, out)
				out, err = exec.CommandContext(context.Background(), containerTool(), "exec", node,
					"kubectl", "version", "--client").CombinedOutput()
				Expect(err).NotTo(HaveOccurred(), string(out))
				Expect(string(out)).To(ContainSubstring("Client Version: "+target+"\n"), node)
				out, err = exec.CommandContext(context.Background(), containerTool(), "exec", node,
					"kubeadm", "version", "-o", "short").CombinedOutput()
				Expect(err).NotTo(HaveOccurred(), string(out))
				Expect(strings.TrimSpace(string(out))).To(Equal(target), node)
			}
			serverVersion, err := kubectl("get", "--raw", "/version")
			Expect(err).NotTo(HaveOccurred())
			Expect(serverVersion).To(ContainSubstring(`"gitVersion": "` + target + `"`))

			By("checking the control plane was upgraded in stages, one node out of service at a time")
			stopWatching()
			seen := <-watched
			Expect(seen.violations).To(BeEmpty())
			Expect(seen.sawComponentsAhead).To(BeTrue(),
				"never saw every API server at the target while a control-plane kubelet was still below it")

			By("checking every control-plane node runs the target components")
			cpOut, err := kubectl("get", "nodes", "-l", "node-role.kubernetes.io/control-plane",
				"-o", "jsonpath={.items[*].metadata.name}")
			Expect(err).NotTo(HaveOccurred())
			controlPlane := strings.Fields(cpOut)
			Expect(controlPlane).NotTo(BeEmpty())
			for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
				images, err := kubectl("-n", "kube-system", "get", "pods", "-l", "component="+component, "-o",
					`jsonpath={range .items[*]}{.spec.nodeName}={.spec.containers[0].image}{"\n"}{end}`)
				Expect(err).NotTo(HaveOccurred())
				lines := utils.GetNonEmptyLines(images)
				Expect(lines).To(HaveLen(len(controlPlane)), "one %s per control-plane node", component)
				for _, line := range lines {
					Expect(line).To(HaveSuffix(":"+target), "%s not at the target: %s", component, line)
				}
			}

			By("checking every etcd member is healthy")
			health, err := kubectl("-n", "kube-system", "exec", "etcd-"+controlPlane[0], "--", "etcdctl",
				"--endpoints=https://127.0.0.1:2379",
				"--cacert=/etc/kubernetes/pki/etcd/ca.crt",
				"--cert=/etc/kubernetes/pki/etcd/healthcheck-client.crt",
				"--key=/etc/kubernetes/pki/etcd/healthcheck-client.key",
				"endpoint", "health", "--cluster")
			Expect(err).NotTo(HaveOccurred())
			Expect(strings.Count(health, "is healthy")).To(Equal(len(controlPlane)), health)

			By("checking the upgrade cleared its drain condition and recorded its completion")
			Expect(upgradeField(Default, upgradeName, `{.status.conditions[?(@.type=="DrainStuck")].status}`)).
				NotTo(Equal("True"))
			events, err := kubectl("get", "events",
				"--field-selector=involvedObject.name="+upgradeName, "-o", "jsonpath={.items[*].reason}")
			Expect(err).NotTo(HaveOccurred())
			Expect(strings.Fields(events)).To(ContainElements("PreflightPassed", "EtcdSnapshotTaken", "DrainBlocked",
				"GroupSettingsUpdated", "UpgradeCompleted"))

			By("checking the workload came back")
			_, err = kubectl("-n", workloadNS, "rollout", "status", "deployment/web", "--timeout=3m")
			Expect(err).NotTo(HaveOccurred())

			By("checking the queued upgrade ran once the first released the lease")
			Eventually(func(g Gomega) {
				g.Expect(upgradeField(g, queuedName, "{.status.phase}")).To(Equal("Complete"))
				g.Expect(upgradeField(g, queuedName, "{.status.message}")).To(ContainSubstring("already at the target"))
			}, 2*time.Minute, 2*time.Second).Should(Succeed())
		})
	})
})

// serviceAccountToken returns a token for the specified service account in the given namespace.
// It uses the Kubernetes TokenRequest API to generate a token by directly sending a request
// and parsing the resulting token from the API response.
func serviceAccountToken() (string, error) {
	const tokenRequestRawString = `{
		"apiVersion": "authentication.k8s.io/v1",
		"kind": "TokenRequest"
	}`

	By("creating temporary file to store the token request")
	secretName := fmt.Sprintf("%s-token-request", serviceAccountName)
	tokenRequestFile := filepath.Join("/tmp", secretName)
	err := os.WriteFile(tokenRequestFile, []byte(tokenRequestRawString), os.FileMode(0o644))
	if err != nil {
		return "", err
	}

	var out string
	verifyTokenCreation := func(g Gomega) {
		By("executing kubectl command to create the token")
		cmd := exec.CommandContext(context.Background(), "kubectl", "create", "--raw", fmt.Sprintf(
			"/api/v1/namespaces/%s/serviceaccounts/%s/token",
			namespace,
			serviceAccountName,
		), "-f", tokenRequestFile)

		output, err := cmd.CombinedOutput()
		g.Expect(err).NotTo(HaveOccurred())

		By("parsing the JSON output to extract the token")
		var token tokenRequest
		err = json.Unmarshal(output, &token)
		g.Expect(err).NotTo(HaveOccurred())

		out = token.Status.Token
	}
	Eventually(verifyTokenCreation).Should(Succeed())

	return out, err
}

// getMetricsOutput retrieves and returns the logs from the curl pod used to access the metrics endpoint.
func getMetricsOutput() (string, error) {
	By("getting the curl-metrics logs")
	cmd := exec.CommandContext(context.Background(), "kubectl", "logs", "curl-metrics", "-n", namespace)
	return utils.Run(cmd)
}

// tokenRequest is a simplified representation of the Kubernetes TokenRequest API response,
// containing only the token field that we need to extract.
type tokenRequest struct {
	Status struct {
		Token string `json:"token"`
	} `json:"status"`
}

// kubectl runs kubectl with args and returns its trimmed output.
func kubectl(args ...string) (string, error) {
	out, err := utils.Run(exec.CommandContext(context.Background(), "kubectl", args...))
	return strings.TrimSpace(out), err
}

// kubectlApply applies a manifest given inline.
func kubectlApply(manifest string) error {
	cmd := exec.CommandContext(context.Background(), "kubectl", "apply", "-f", "-")
	cmd.Stdin = strings.NewReader(manifest)
	_, err := utils.Run(cmd)
	return err
}

// installKubeTools, run on a Kind node, installs the kubelet, kubeadm and
// kubectl packages of the version the node runs as the kubeadm installation
// docs do on a Debian host: from the signed pkgs.k8s.io repository, held. The
// node's own /etc/default/kubelet is kept, as an admin's edited one would
// be, and the kubelet restarted onto the packaged binary. The signing key
// is read from stdin, the repository's copy in hack/: the copy the
// repositories of some older minors serve has expired, and apt refuses
// their signatures with it, while hack/ holds the same key renewed.
const installKubeTools = `set -eu
v="$(kubelet --version | sed 's/^Kubernetes v//')"
minor="v$(echo "${v}" | cut -d. -f1,2)"
mkdir -p /etc/apt/keyrings
cat > /etc/apt/keyrings/kubernetes-apt-keyring.asc
echo "deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.asc] https://pkgs.k8s.io/core:/stable:/${minor}/deb/ /" \
  > /etc/apt/sources.list.d/kubernetes.list
export DEBIAN_FRONTEND=noninteractive
apt-get -qq update
apt-get -qq install -y --no-install-recommends -o Dpkg::Options::=--force-confold \
  "kubelet=${v}-*" "kubeadm=${v}-*" "kubectl=${v}-*"
apt-mark hold kubelet kubeadm kubectl
systemctl restart kubelet
dpkg -S "$(readlink -f /usr/bin/kubelet)"
`

// nodeReadySince returns the status of node's Ready condition and when it
// last changed.
func nodeReadySince(g Gomega, node string) string {
	out, err := kubectl("get", "node", node, "-o", `jsonpath={.status.conditions[?(@.type=="Ready")].status} `+
		`{.status.conditions[?(@.type=="Ready")].lastTransitionTime}`)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(out).To(HavePrefix("True "), node)
	return out
}

// upgradeField reads a jsonpath of the KubernetesUpgrade name.
func upgradeField(g Gomega, name, jsonpath string) string {
	out, err := kubectl("get", "kubernetesupgrade", name, "-o", "jsonpath="+jsonpath)
	g.Expect(err).NotTo(HaveOccurred())
	return out
}

// controlPlaneWatch is what watchControlPlane saw.
type controlPlaneWatch struct {
	violations         []string
	sawComponentsAhead bool
}

// containerTool runs the containers Kind's nodes are, as the Makefile's
// CONTAINER_TOOL does.
func containerTool() string {
	if tool := os.Getenv("CONTAINER_TOOL"); tool != "" {
		return tool
	}
	return "docker"
}

// watchControlPlane samples the control-plane nodes every two seconds until
// stop is closed, then reports on the returned channel. A staged upgrade
// promises that no control-plane kubelet runs the target while some API
// server does not, since a kubelet must never be newer than an API server
// it can reach, and that at most one control-plane node is out of service
// at a time, which is what keeps etcd's quorum. It also records whether it
// saw the moment between the stages, every API server at the target and a
// kubelet still below it, so that it cannot pass by never looking at the
// right time. A read that fails is skipped, since API servers restart
// during the upgrade, and kubectl is run directly so that thousands of
// samples stay out of the test log.
func watchControlPlane(target string, stop <-chan struct{}) <-chan controlPlaneWatch {
	result := make(chan controlPlaneWatch, 1)
	go func() {
		defer GinkgoRecover()
		var w controlPlaneWatch
		seen := map[string]bool{}
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				result <- w
				return
			case <-ticker.C:
			}
			nodes, err := quietKubectl("get", "nodes", "-l", "node-role.kubernetes.io/control-plane", "-o",
				`jsonpath={range .items[*]}{.metadata.name} {.status.nodeInfo.kubeletVersion} {.spec.unschedulable}{"\n"}{end}`)
			if err != nil {
				continue
			}
			apiservers, err := quietKubectl("-n", "kube-system", "get", "pods", "-l", "component=kube-apiserver", "-o",
				`jsonpath={range .items[*]}{.spec.nodeName} {.spec.containers[0].image}{"\n"}{end}`)
			if err != nil {
				continue
			}

			var total int
			var kubeletsAtTarget, kubeletsBelow, cordoned []string
			for _, line := range utils.GetNonEmptyLines(nodes) {
				f := strings.Fields(line)
				if len(f) < 2 {
					continue
				}
				total++
				if atOrPast(f[1], target) {
					kubeletsAtTarget = append(kubeletsAtTarget, f[0])
				} else {
					kubeletsBelow = append(kubeletsBelow, f[0])
				}
				if len(f) > 2 && f[2] == "true" {
					cordoned = append(cordoned, f[0])
				}
			}
			var apiserversAtTarget, apiserversBelow []string
			for _, line := range utils.GetNonEmptyLines(apiservers) {
				f := strings.Fields(line)
				if len(f) < 2 {
					continue
				}
				if atOrPast(f[1][strings.LastIndex(f[1], ":")+1:], target) {
					apiserversAtTarget = append(apiserversAtTarget, f[0])
				} else {
					apiserversBelow = append(apiserversBelow, f[0])
				}
			}

			var found []string
			if len(kubeletsAtTarget) > 0 && len(apiserversBelow) > 0 {
				found = append(found, fmt.Sprintf("kubelet on %v at the target while the API server on %v is not",
					kubeletsAtTarget, apiserversBelow))
			}
			if len(cordoned) > 1 {
				found = append(found, fmt.Sprintf("control-plane nodes %v out of service at once", cordoned))
			}
			for _, v := range found {
				if !seen[v] {
					seen[v] = true
					w.violations = append(w.violations, v)
				}
			}
			if len(apiserversAtTarget) == total && len(kubeletsBelow) > 0 {
				w.sawComponentsAhead = true
			}
		}
	}()
	return result
}

// atOrPast reports whether version is at or past target; an unparsable
// version is not.
func atOrPast(version, target string) bool {
	cmp, err := k8sutil.CompareVersions(version, target)
	return err == nil && cmp >= 0
}

// quietKubectl runs kubectl without logging the command, with a short
// request timeout so a restarting API server cannot hang the caller.
func quietKubectl(args ...string) (string, error) {
	out, err := exec.CommandContext(context.Background(), "kubectl",
		append([]string{"--request-timeout=5s"}, args...)...).Output()
	return string(out), err
}

// e2eTargetVersion is the version the real upgrade moves the cluster to.
func e2eTargetVersion() string {
	if v := os.Getenv("E2E_TARGET_VERSION"); v != "" {
		return v
	}
	return "v1.38.0"
}
