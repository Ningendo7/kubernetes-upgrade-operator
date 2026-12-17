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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider/kubeadm"
	// +kubebuilder:scaffold:imports
)

// These tests use Ginkgo (BDD-style Go testing framework). Refer to
// http://onsi.github.io/ginkgo/ to learn more about Ginkgo.

var (
	ctx       context.Context
	cancel    context.CancelFunc
	testEnv   *envtest.Environment
	cfg       *rest.Config
	k8sClient client.Client
)

func TestControllers(t *testing.T) {
	RegisterFailHandler(Fail)

	RunSpecs(t, "Controller Suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))

	ctx, cancel = context.WithCancel(context.TODO())

	var err error
	err = upgradev1alpha1.AddToScheme(scheme.Scheme)
	Expect(err).NotTo(HaveOccurred())

	// +kubebuilder:scaffold:scheme

	By("bootstrapping test environment")
	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}

	// Retrieve the first found binary directory to allow running tests from IDEs
	if getFirstFoundEnvTestBinaryDir() != "" {
		testEnv.BinaryAssetsDirectory = getFirstFoundEnvTestBinaryDir()
	}

	// cfg is defined in this file globally.
	cfg, err = testEnv.Start()
	Expect(err).NotTo(HaveOccurred())
	Expect(cfg).NotTo(BeNil())

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme.Scheme})
	Expect(err).NotTo(HaveOccurred())
	Expect(k8sClient).NotTo(BeNil())

	By("starting a real manager with both reconcilers")
	k8sManager, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme.Scheme,
		Cache:   CacheOptions(kubeadm.ExecutorNamespace),
		Client:  ClientOptions(),
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	Expect(err).NotTo(HaveOccurred())

	discoveryClient, err := discovery.NewDiscoveryClientForConfig(cfg)
	Expect(err).NotTo(HaveOccurred())

	// envtest has no real kubelets, so the real provider adapters (which
	// create Jobs meant to run on a real node) can't do anything
	// meaningful here. This registry stands in for provider.DefaultRegistry,
	// completely isolated from it, with a fake adapter registered for
	// every provider type - see fake_adapter_test.go.
	testAdapters := provider.NewRegistry()
	for _, pt := range []upgradev1alpha1.ProviderType{
		upgradev1alpha1.ProviderKubeadm,
		upgradev1alpha1.ProviderGeneric,
		upgradev1alpha1.ProviderAWSEKSManagedNodeGroup,
		upgradev1alpha1.ProviderAWSAutoScalingGroup,
		upgradev1alpha1.ProviderLinodeLKE,
	} {
		testAdapters.Register(&fakeAdapter{providerType: pt})
	}

	Expect((&KubernetesUpgradeReconciler{
		Client:          k8sManager.GetClient(),
		Scheme:          k8sManager.GetScheme(),
		DiscoveryClient: discoveryClient,
		LeaseNamespace:  "kube-system",
		Recorder:        k8sManager.GetEventRecorder("test"),
		Adapters:        testAdapters,
	}).SetupWithManager(k8sManager)).To(Succeed())

	Expect((&NodeGroupUpgradeReconciler{
		Client:         overlapGate{Client: k8sManager.GetClient()},
		Scheme:         k8sManager.GetScheme(),
		LeaseNamespace: "kube-system",
		Adapters:       testAdapters,
		// As the manager runs it, so groups are reconciled concurrently.
		MaxConcurrentReconciles: 4,
		Recorder:                k8sManager.GetEventRecorder("test"),
		RestConfig:              cfg,
	}).SetupWithManager(k8sManager)).To(Succeed())

	go func() {
		defer GinkgoRecover()
		Expect(k8sManager.Start(ctx)).To(Succeed())
	}()
})

var _ = AfterSuite(func() {
	By("tearing down the test environment")
	cancel()
	Eventually(func() error {
		return testEnv.Stop()
	}, time.Minute, time.Second).Should(Succeed())
})

// getFirstFoundEnvTestBinaryDir locates the first binary in the specified path.
// ENVTEST-based tests depend on specific binaries, usually located in paths set by
// controller-runtime. When running tests directly (e.g., via an IDE) without using
// Makefile targets, the 'BinaryAssetsDirectory' must be explicitly configured.
//
// This function streamlines the process by finding the required binaries, similar to
// setting the 'KUBEBUILDER_ASSETS' environment variable. To ensure the binaries are
// properly set up, run 'make setup-envtest' beforehand.
func getFirstFoundEnvTestBinaryDir() string {
	basePath := filepath.Join("..", "..", "bin", "k8s")
	entries, err := os.ReadDir(basePath)
	if err != nil {
		logf.Log.Error(err, "Failed to read directory", "path", basePath)
		return ""
	}
	for _, entry := range entries {
		if entry.IsDir() {
			return filepath.Join(basePath, entry.Name())
		}
	}
	return ""
}

// overlapGroupPrefix marks the groups whose reconciles overlapGate holds.
const overlapGroupPrefix = "overlap-"

// groupOverlap records how many overlap- groups were being read at once.
var groupOverlap struct {
	inFlight, most atomic.Int32
	once           sync.Once
	both           chan struct{}
}

func init() { groupOverlap.both = make(chan struct{}) }

// overlapGate holds a read of an overlap- group, which starts every
// reconcile of it, until another such read is under way too, or 3 seconds
// pass, and records the most under way at once: whether groups are
// reconciled at the same time.
type overlapGate struct {
	client.Client
}

func (c overlapGate) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*upgradev1alpha1.NodeGroupUpgrade); ok && strings.HasPrefix(key.Name, overlapGroupPrefix) {
		o := &groupOverlap
		n := o.inFlight.Add(1)
		defer o.inFlight.Add(-1)
		for m := o.most.Load(); n > m && !o.most.CompareAndSwap(m, n); m = o.most.Load() {
		}
		if n >= 2 {
			o.once.Do(func() { close(o.both) })
		}
		select {
		case <-o.both:
		case <-time.After(3 * time.Second):
		}
	}
	return c.Client.Get(ctx, key, obj, opts...)
}
