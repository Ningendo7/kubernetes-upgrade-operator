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

package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime/debug"
	"strconv"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/discovery"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/internal/controller"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	_ "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider/generic"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider/kubeadm"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

// leaderElectionID names the Lease the manager's replicas elect a leader
// with.
const leaderElectionID = "e6f48364.ningendo7.github.io"

// defaultLeaseNamespace holds both of the operator's Leases: the one its
// replicas elect a leader with, and the one that lets one upgrade run at a
// time. The operator's objects are cluster-scoped, so every install on a
// cluster acts on the same ones. With the Leases in one fixed namespace
// rather than in each install's own, a second install waits as a standby
// instead of acting alongside the first.
const defaultLeaseNamespace = "kube-system"

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(upgradev1alpha1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var pprofAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.StringVar(&pprofAddr, "pprof-bind-address", "",
		"The address the pprof endpoint binds to, for profiling (e.g. 127.0.0.1:8082). Empty disables it.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics server")
	// Upgrading a control-plane node restarts its local etcd, and that
	// node's API server hangs requests until its etcd is back. The shared
	// HTTP/2 connection stays on one API server, so when it lands on that
	// node every lease renewal hangs, whatever the deadline, and the leader
	// exits. Renewing over HTTP/1.1 with a short request timeout lets a
	// retry reach another API server, which is what keeps the leader alive;
	// longer timings alone only delay the exit.
	var leaseDuration, renewDeadline, retryPeriod, leaderElectionRequestTimeout time.Duration
	var leaderElectionHTTP1 bool
	flag.DurationVar(&leaseDuration, "leader-elect-lease-duration", 15*time.Second,
		"How long a standby waits after the leader's last renewal before taking over.")
	flag.DurationVar(&renewDeadline, "leader-elect-renew-deadline", defaultRenewDeadline,
		"How long the leader keeps retrying a renewal before it gives up leadership and exits. "+
			"Must be shorter than the lease duration.")
	flag.DurationVar(&retryPeriod, "leader-elect-retry-period", 2*time.Second,
		"How long to wait between attempts to acquire or renew the lease.")
	flag.BoolVar(&leaderElectionHTTP1, "leader-elect-http1", true,
		"Renew the lease over its own HTTP/1.1 connection with a short request timeout. A renewal that "+
			"hangs on one API server then closes its connection, and the retry opens a new one that can "+
			"reach another; over the shared HTTP/2 connection every retry returns to the same API server.")
	flag.DurationVar(&leaderElectionRequestTimeout, "leader-elect-request-timeout", 3*time.Second,
		"Timeout of each lease request when --leader-elect-http1 is set.")
	var nodeGroupConcurrency, kubeAPIBurst int
	var kubeAPIQPS float64
	var reconcileTimeout time.Duration
	flag.IntVar(&nodeGroupConcurrency, "nodegroup-concurrency", 4,
		"How many NodeGroupUpgrades are reconciled at once. Worker groups upgrade in parallel, so with one at a "+
			"time a long pass of one group, such as a drain of many pods, holds up all the others.")
	flag.Float64Var(&kubeAPIQPS, "kube-api-qps", 20,
		"Requests per second the manager may send the API server, sustained.")
	flag.IntVar(&kubeAPIBurst, "kube-api-burst", 30,
		"Requests the manager may send the API server at once, above --kube-api-qps.")
	flag.DurationVar(&reconcileTimeout, "reconcile-timeout", 2*time.Minute,
		"How long one reconcile may run before it is cut off and retried, so that a request that never returns "+
			"holds up an object only that long. At most "+controller.MaxReconcileTimeout.String()+
			": the active upgrade renews its lease on every reconcile.")
	var leaseNamespace string
	flag.StringVar(&leaseNamespace, "lease-namespace", defaultLeaseNamespace,
		"Namespace of the leader-election Lease and of the Lease that lets one upgrade run at a time. "+
			"Every install of the operator on a cluster must use the same one, so that only one of them acts.")
	var checkUninstall bool
	flag.BoolVar(&checkUninstall, "check-uninstall", false,
		"Report what removing the operator now would leave stranded, such as an upgrade or a running "+
			"executor Job, exit 1 if anything would be, and run nothing else. For the Helm chart's "+
			"pre-delete hook.")
	opts := logOptions(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(opts)))
	setExecutorNamespace()
	if checkUninstall {
		os.Exit(runUninstallCheck(ctrl.GetConfigOrDie(), kubeadm.ExecutorNamespace, os.Stdout))
	}
	if err := checkFlags(nodeGroupConcurrency, kubeAPIQPS, kubeAPIBurst, reconcileTimeout); err != nil {
		setupLog.Error(err, "Invalid flag")
		os.Exit(1)
	}
	if err := setExecutorImage(os.Getenv("EXECUTOR_IMAGE"), os.Getenv("ALLOW_LATEST_EXECUTOR_IMAGE")); err != nil {
		setupLog.Error(err, "Invalid EXECUTOR_IMAGE")
		os.Exit(1)
	}
	setMemoryLimit(os.Getenv("MEMORY_LIMIT"), os.Getenv("GOMEMLIMIT"))

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.24.1/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.24.1/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// Without a certificate, controller-runtime makes a self-signed one at
	// startup that no scraper can verify. The chart's certManager.enabled
	// mounts one issued by cert-manager and sets --metrics-cert-path; the
	// certificate watcher picks up its renewals.
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	restConfig := ctrl.GetConfigOrDie()
	restConfig.QPS = float32(kubeAPIQPS)
	restConfig.Burst = kubeAPIBurst
	leaderElectionConfig := restConfig
	if leaderElectionHTTP1 {
		leaderElectionConfig = rest.CopyConfig(restConfig)
		leaderElectionConfig.NextProtos = []string{"http/1.1"}
		// The lock's client sets Timeout to half the renew deadline, so a
		// hung request would still use up half the window. The transport
		// enforces the shorter limit instead.
		leaderElectionConfig.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return requestTimeout{next: rt, timeout: leaderElectionRequestTimeout, log: ctrl.Log.WithName("leader-election")}
		})
	}
	var leaderLock resourcelock.Interface
	if enableLeaderElection {
		var err error
		leaderLock, err = leaderElectionLock(leaderElectionConfig, leaseNamespace, os.Getenv("POD_NAMESPACE"),
			renewDeadline, ctrl.Log.WithName("leader-election"))
		if err != nil {
			setupLog.Error(err, "Failed to set up leader election")
			os.Exit(1)
		}
	}

	shutdownTimeout := gracefulShutdownTimeout
	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme:                              scheme,
		Cache:                               controller.CacheOptions(kubeadm.ExecutorNamespace),
		Client:                              controller.ClientOptions(),
		Metrics:                             metricsServerOptions,
		HealthProbeBindAddress:              probeAddr,
		PprofBindAddress:                    pprofAddr,
		LeaderElection:                      enableLeaderElection,
		LeaderElectionResourceLockInterface: leaderLock,
		LeaseDuration:                       &leaseDuration,
		RenewDeadline:                       &renewDeadline,
		RetryPeriod:                         &retryPeriod,
		// A leader that is stopped, as when a drain the upgrade itself started
		// evicts it or a rollout replaces it, gives up its lease, so a standby
		// takes over within a retry period instead of waiting out the lease.
		// The manager stops every controller, and waits for the reconciles in
		// progress, before it lets the lease go, so two leaders never act at
		// once. This is safe only because main returns as soon as the manager
		// stops: nothing may run after mgr.Start.
		LeaderElectionReleaseOnCancel: true,
		GracefulShutdownTimeout:       &shutdownTimeout,
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	discoveryClient, err := discovery.NewDiscoveryClientForConfig(mgr.GetConfig())
	if err != nil {
		setupLog.Error(err, "Failed to create discovery client")
		os.Exit(1)
	}

	// Setting up the controllers needs API discovery, so a start while no
	// API server answers fails at once and exits. That happens in a real
	// outage: the leader exits when it cannot renew its lease, and its
	// restarts then exit within a second, each doubling the kubelet's
	// restart backoff up to 5 minutes, which delays the operator's return
	// long after the API is back. Waiting here keeps those restarts few.
	probeConfig := rest.CopyConfig(mgr.GetConfig())
	probeConfig.Timeout = 5 * time.Second
	if probe, err := discovery.NewDiscoveryClientForConfig(probeConfig); err == nil {
		waitForAPIServer(func() error { _, err := probe.ServerVersion(); return err },
			apiServerWait, 2*time.Second)
	}

	err = applyExecutorSettings(os.Getenv("CONTAINERD_SOCKET_GID"), os.Getenv("ALLOW_UNPINNED_CHECKSUMS"))
	if err != nil {
		setupLog.Error(err, "Invalid executor setting")
		os.Exit(1)
	}
	for _, name := range kubeadm.ArtifactSourceSettings {
		if value := os.Getenv(name); value != "" {
			if err := kubeadm.SetArtifactSource(name, value); err != nil {
				setupLog.Error(err, "Failed to set artifact source", "setting", name)
				os.Exit(1)
			}
			setupLog.Info("Executor Jobs fetch from a configured source", "setting", name, "value", value)
		}
	}
	if value := os.Getenv("KUBEADM_IGNORE_PREFLIGHT_ERRORS"); value != "" {
		if err := kubeadm.SetIgnorePreflightErrors(value); err != nil {
			setupLog.Error(err, "Invalid KUBEADM_IGNORE_PREFLIGHT_ERRORS")
			os.Exit(1)
		}
		setupLog.Info("Ignoring kubeadm preflight checks on every node", "checks", value)
	}
	if value := os.Getenv("KUBEADM_PATCHES_DIR"); value != "" {
		if err := kubeadm.SetKubeadmPatchesDir(value); err != nil {
			setupLog.Error(err, "Invalid KUBEADM_PATCHES_DIR")
			os.Exit(1)
		}
		setupLog.Info("Passing kubeadm patches to kubeadm upgrade on every node that has them", "directory", value)
	}
	if value := os.Getenv("ETCD_SNAPSHOT_KEEP_OTHERS"); value != "" {
		if err := kubeadm.SetEtcdSnapshotKeepOthers(value); err != nil {
			setupLog.Error(err, "Invalid ETCD_SNAPSHOT_KEEP_OTHERS")
			os.Exit(1)
		}
		setupLog.Info("Keeping etcd snapshots of earlier upgrades on each control-plane node", "count", value)
	}

	if err := (&controller.KubernetesUpgradeReconciler{
		Client:           mgr.GetClient(),
		Scheme:           mgr.GetScheme(),
		DiscoveryClient:  discoveryClient,
		LeaseNamespace:   leaseNamespace,
		Adapters:         provider.DefaultRegistry,
		APIReader:        mgr.GetAPIReader(),
		RestConfig:       mgr.GetConfig(),
		Recorder:         mgr.GetEventRecorder("kubernetesupgrade-controller"),
		PostcheckHold:    controller.DefaultPostcheckHold,
		ReconcileTimeout: reconcileTimeout,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "kubernetesupgrade")
		os.Exit(1)
	}
	if err := (&controller.NodeGroupUpgradeReconciler{
		Client:                  mgr.GetClient(),
		Scheme:                  mgr.GetScheme(),
		LeaseNamespace:          leaseNamespace,
		Adapters:                provider.DefaultRegistry,
		MaxConcurrentReconciles: nodeGroupConcurrency,
		ReconcileTimeout:        reconcileTimeout,
		Recorder:                mgr.GetEventRecorder("nodegroupupgrade-controller"),
		RestConfig:              mgr.GetConfig(),
		APIReader:               mgr.GetAPIReader(),
		// Set from the downward API in config/manager/manager.yaml; empty
		// (no drain exemption) when running outside the cluster.
		SelfPod: types.NamespacedName{Namespace: os.Getenv("POD_NAMESPACE"), Name: os.Getenv("POD_NAME")},
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "nodegroupupgrade")
		os.Exit(1)
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

// setExecutorNamespace applies EXECUTOR_NAMESPACE, before anything
// reads Jobs: the manager's cache holds them only in that namespace.
func setExecutorNamespace() {
	if executorNamespace := os.Getenv("EXECUTOR_NAMESPACE"); executorNamespace != "" {
		kubeadm.SetExecutorNamespace(executorNamespace)
	}
}

// envBool reads the true-or-false setting name from value: empty is
// false, and a value strconv.ParseBool does not take is refused rather
// than read as false without a word.
func envBool(name, value string) (bool, error) {
	if value == "" {
		return false, nil
	}
	b, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s=%q is neither true nor false", name, value)
	}
	return b, nil
}

// applyExecutorSettings applies CONTAINERD_SOCKET_GID, a group ID, and
// ALLOW_UNPINNED_CHECKSUMS, refusing a value it cannot read as the other
// settings are refused: an executor started without the setting meant
// for it fails later, on a node, far from the setting that caused it.
func applyExecutorSettings(socketGID, allowUnpinned string) error {
	if socketGID != "" {
		gid, err := strconv.ParseUint(socketGID, 10, 32)
		if err != nil {
			return fmt.Errorf("CONTAINERD_SOCKET_GID=%q is not a group ID", socketGID)
		}
		kubeadm.SetContainerdSocketGID(int64(gid))
	}
	allow, err := envBool("ALLOW_UNPINNED_CHECKSUMS", allowUnpinned)
	if err != nil {
		return err
	}
	if allow {
		setupLog.Info("ALLOW_UNPINNED_CHECKSUMS=true: upgrades to versions missing from the pinned checksum table " +
			"will fall back to a fetch-alongside checksum (an integrity check, not an authenticity one)")
	}
	kubeadm.SetAllowUnpinnedChecksums(allow)
	return nil
}

// setExecutorImage applies EXECUTOR_IMAGE, which may select latest only
// when allowLatest, from ALLOW_LATEST_EXECUTOR_IMAGE, is true (see
// kubeadm.SetExecutorImage).
func setExecutorImage(image, allowLatest string) error {
	allow, err := envBool("ALLOW_LATEST_EXECUTOR_IMAGE", allowLatest)
	if err != nil {
		return err
	}
	if err := kubeadm.SetExecutorImage(image, allow); err != nil {
		return err
	}
	if allow {
		setupLog.Info("ALLOW_LATEST_EXECUTOR_IMAGE=true: executor Jobs may run an image whose tag a release moves",
			"image", image)
	}
	return nil
}

// uninstallCheckTimeout bounds the check, well within the time Helm
// gives a hook.
const uninstallCheckTimeout = time.Minute

// runUninstallCheck reports to out whether removing the operator now
// would leave anything stranded (see controller.UninstallBlockers), and
// how to remove it safely, and returns the exit code: 1 when something
// would be, or when that could not be found out.
func runUninstallCheck(cfg *rest.Config, executorNamespace string, out io.Writer) int {
	c, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: scheme})
	if err != nil {
		_, _ = fmt.Fprintf(out, "Could not check whether the operator can be removed: %v\n", err)
		return 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), uninstallCheckTimeout)
	defer cancel()
	return uninstallCheck(ctx, c, executorNamespace, out)
}

// maxBlockersShown keeps the report within what a terminated container's
// message holds, so kubectl describe shows all of it.
const maxBlockersShown = 20

func uninstallCheck(ctx context.Context, c ctrlclient.Reader, executorNamespace string, out io.Writer) int {
	blockers, err := controller.UninstallBlockers(ctx, c, executorNamespace)
	if err != nil {
		_, _ = fmt.Fprintf(out, "Could not check whether the operator can be removed: %v\n", err)
		return 1
	}
	if len(blockers) == 0 {
		_, _ = fmt.Fprintln(out, "No upgrade or executor Job would be left behind; the operator can be removed")
		return 0
	}
	_, _ = fmt.Fprintln(out, "Refused to remove the operator, which these need to finish or be cleaned up:")
	for i, b := range blockers {
		if i == maxBlockersShown {
			_, _ = fmt.Fprintf(out, "  ...and %d more\n", len(blockers)-i)
			break
		}
		_, _ = fmt.Fprintf(out, "  - %s\n", b)
	}
	_, _ = fmt.Fprintln(out, "Pause the upgrades, wait for their executor Jobs to finish, delete every KubernetesUpgrade "+
		"and wait until it is gone, then uninstall again (see \"Uninstalling\" in docs/operating.md). "+
		"helm uninstall --no-hooks, or force=true to make undeploy and make uninstall, skips this check.")
	return 1
}

// logOptions binds the --zap-* flags to fs. Logs default to JSON at info
// level, one object per line, for a log pipeline to parse. --zap-devel
// switches to console output at debug level with stack traces from
// warnings, for reading in a terminal.
func logOptions(fs *flag.FlagSet) *zap.Options {
	opts := &zap.Options{}
	opts.BindFlags(fs)
	return opts
}

// checkFlags refuses settings the manager cannot run with: no worker for
// the groups, no requests to the API server, or a reconcile that may run
// long enough to let the upgrade lease lapse.
func checkFlags(nodeGroupConcurrency int, kubeAPIQPS float64, kubeAPIBurst int, reconcileTimeout time.Duration) error {
	switch {
	case nodeGroupConcurrency < 1:
		return fmt.Errorf("--nodegroup-concurrency must be at least 1, not %d", nodeGroupConcurrency)
	case kubeAPIQPS <= 0:
		return fmt.Errorf("--kube-api-qps must be above 0, not %g", kubeAPIQPS)
	case kubeAPIBurst < 1:
		return fmt.Errorf("--kube-api-burst must be at least 1, not %d", kubeAPIBurst)
	case reconcileTimeout <= 0 || reconcileTimeout > controller.MaxReconcileTimeout:
		return fmt.Errorf("--reconcile-timeout must be above 0 and at most %s, not %s",
			controller.MaxReconcileTimeout, reconcileTimeout)
	}
	return nil
}

// setMemoryLimit gives the Go runtime a soft memory limit below the
// container's own, so the garbage collector works harder as memory nears
// it instead of the container being killed for crossing it. The headroom
// covers memory the runtime does not count, such as thread stacks the OS
// allocates. GOMEMLIMIT, if set, takes precedence; the runtime has read it
// already.
func setMemoryLimit(containerLimit, goMemLimit string) {
	if goMemLimit != "" || containerLimit == "" {
		return
	}
	limit, err := strconv.ParseInt(containerLimit, 10, 64)
	if err != nil || limit <= 0 {
		setupLog.Info("Ignoring unreadable MEMORY_LIMIT", "value", containerLimit)
		return
	}
	soft := limit / 10 * 9
	debug.SetMemoryLimit(soft)
	setupLog.Info("Set Go memory limit", "bytes", soft, "containerLimit", limit)
}

// gracefulShutdownTimeout bounds how long a stopped manager waits for the
// reconciles in progress before it gives up its leader lease. Giving it up
// can take up to the renew deadline more. The pod's grace period covers
// both: a manager killed before it lets the lease go leaves a standby
// waiting out the lease duration instead of taking over at once.
const gracefulShutdownTimeout = 30 * time.Second

// defaultRenewDeadline is the default of --leader-elect-renew-deadline.
const defaultRenewDeadline = 10 * time.Second

// apiServerWait bounds the wait for an API server at startup. It stays
// inside the liveness probe's budget (config/manager/manager.yaml: 15s
// initial delay plus three failures 20s apart), since no probe is served
// before the manager starts.
const apiServerWait = 45 * time.Second

// waitForAPIServer calls ping every interval until it succeeds or timeout
// passes, logging once while it waits. Startup then goes ahead either way:
// past the timeout it fails as before and the kubelet restarts it.
func waitForAPIServer(ping func() error, timeout, interval time.Duration) {
	deadline := time.Now().Add(timeout)
	err := ping()
	if err == nil {
		return
	}
	setupLog.Info("Waiting for the API server before starting controllers", "error", err.Error(), "upTo", timeout)
	for time.Now().Before(deadline) {
		time.Sleep(interval)
		if err = ping(); err == nil {
			setupLog.Info("API server answered")
			return
		}
	}
	setupLog.Info("API server still not answering; starting anyway", "error", err.Error())
}

// leaderElectionLock is the Lease the manager's replicas elect a leader
// with, in namespace. Its holder is named by the install's namespace as
// well as the pod, so with more than one install on a cluster the Lease
// says which one leads. Becoming and ceasing to be the leader are logged
// rather than recorded as events, which would need the right to create
// events in the Lease's namespace.
func leaderElectionLock(cfg *rest.Config, namespace, podNamespace string, renewDeadline time.Duration,
	log logr.Logger) (resourcelock.Interface, error) {
	hostname, err := os.Hostname()
	if err != nil {
		return nil, err
	}
	cfg = rest.AddUserAgent(rest.CopyConfig(cfg), "leader-election")
	// As controller-runtime sets it: a hung request may take half the
	// renew deadline, which leaves room for one retry.
	cfg.Timeout = max(renewDeadline/2, time.Second)
	client, err := coordinationv1client.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return loggedLock{
		LeaseLock: &resourcelock.LeaseLock{
			LeaseMeta:  metav1.ObjectMeta{Namespace: namespace, Name: leaderElectionID},
			Client:     client,
			LockConfig: resourcelock.ResourceLockConfig{Identity: leaderIdentity(podNamespace, hostname)},
		},
		log: log,
	}, nil
}

// leaderIdentity names a replica as controller-runtime does, by its
// hostname (the pod's name) and a UUID unique to this run, after the
// namespace it was installed in, when it has one.
func leaderIdentity(podNamespace, hostname string) string {
	id := hostname + "_" + string(uuid.NewUUID())
	if podNamespace == "" {
		return id
	}
	return podNamespace + "/" + id
}

// loggedLock logs the leadership changes a LeaseLock would record as
// events.
type loggedLock struct {
	*resourcelock.LeaseLock
	log logr.Logger
}

func (l loggedLock) RecordEvent(event string) {
	l.log.Info("Leadership changed", "event", event, "identity", l.Identity(), "lease", l.Describe())
}

// requestTimeout bounds each request sent through next. Over HTTP/1.1 a
// request cut off mid-flight also closes its connection, so the next
// attempt dials again instead of waiting on the same API server.
type requestTimeout struct {
	next    http.RoundTripper
	timeout time.Duration
	log     logr.Logger
}

func (t requestTimeout) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithTimeout(req.Context(), t.timeout)
	resp, err := t.next.RoundTrip(req.WithContext(ctx))
	if err != nil {
		// client-go logs a failed optimistic renewal only at verbosity 2
		// and then recovers on its slow path, so without this line an API
		// server that stopped answering leaves no trace in the logs.
		if errors.Is(ctx.Err(), context.DeadlineExceeded) && req.Context().Err() == nil {
			t.log.Info("Leader election request timed out, retrying on a new connection",
				"method", req.Method, "path", req.URL.Path, "timeout", t.timeout)
		}
		cancel()
		return nil, err
	}
	// The body is still being read after RoundTrip returns, so the
	// deadline is released only once it is closed.
	resp.Body = cancelOnClose{ReadCloser: resp.Body, cancel: cancel}
	return resp, nil
}

type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c cancelOnClose) Close() error {
	defer c.cancel()
	return c.ReadCloser.Close()
}
