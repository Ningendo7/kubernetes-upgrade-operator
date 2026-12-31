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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	dto "github.com/prometheus/client_model/go"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider/kubeadm"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

// The stress tests run a whole upgrade against an API server of their own,
// with the manager wired as cmd/main.go wires it and a fake adapter that
// plays each node's kubelet. They take minutes, so make test skips them:
// make test-scale and make test-chaos run one each, as the Stress workflow
// does. STRESS_TEST names the one to run; STRESS_TEST_LOG names a file for
// the manager's log, which is otherwise discarded.
func stressTest(t *testing.T, name string) {
	t.Helper()
	if os.Getenv("STRESS_TEST") != name {
		t.Skipf("set STRESS_TEST=%s to run it (make test-%s)", name, name)
	}
}

// TestUpgradeAtScale upgrades three control-plane nodes and a worker group
// of MaxGroupNodes, the largest an upgrade starts with, and holds the
// operator to budgets for what that costs: API requests per node, the
// size of the objects it writes, and how long its reconciles and the
// whole upgrade take. A change that lists in a loop or grows status by
// the node fails here long before a real cluster notices.
func TestUpgradeAtScale(t *testing.T) {
	stressTest(t, "scale")
	const workers = upgradev1alpha1.MaxGroupNodes
	env := startStressEnv(t)
	counter := &requestCounter{counts: map[string]int{}}
	cfg := rest.CopyConfig(env.cfg)
	cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper { return countingTransport{next: rt, counter: counter} })

	// Names as long as a cloud's, as each is stored in its group once in
	// spec and again in status.
	nodes := env.createNodes(t, 3, "ip-10-0-0-%d.eu-west-1.compute.internal",
		map[string]string{k8sutil.ControlPlaneLabelKey: ""}, "")
	nodes = append(nodes, env.createNodes(t, workers, "ip-10-0-%04d.eu-west-1.compute.internal", nil, "")...)
	adapter := newStressAdapter(env.direct, nil)
	stop, err := env.startManager(t, cfg, adapter, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	started := time.Now()
	ku := env.createUpgrade(t, "scale", nil, 50)
	sampler := env.sampleOutOfService(t, adapter)
	env.waitForComplete(t, ku, 30*time.Minute)
	elapsed := time.Since(started)
	sampler.stop()
	env.checkUpgraded(t, nodes)
	adapter.checkViolations(t)
	sampler.check(t)

	// What the objects weigh as stored, managedFields included.
	var groups upgradev1alpha1.NodeGroupUpgradeList
	if err := env.direct.List(t.Context(), &groups); err != nil {
		t.Fatal(err)
	}
	largest := 0
	for i := range groups.Items {
		data, err := json.Marshal(&groups.Items[i])
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("NodeGroupUpgrade %s: %d nodes, %d bytes", groups.Items[i].Name, len(groups.Items[i].Spec.Nodes), len(data))
		largest = max(largest, len(data))
	}
	var final upgradev1alpha1.KubernetesUpgrade
	if err := env.direct.Get(t.Context(), client.ObjectKeyFromObject(ku), &final); err != nil {
		t.Fatal(err)
	}
	parentData, err := json.Marshal(&final)
	if err != nil {
		t.Fatal(err)
	}

	total, writes := counter.report(t)
	slowest := slowestReconciles(t)
	nodeCount := len(nodes)
	t.Logf("%d nodes upgraded in %s: %d API requests (%.1f per node), %d writes (%.1f per node); "+
		"largest NodeGroupUpgrade %d bytes, KubernetesUpgrade %d bytes; slowest reconcile %v",
		nodeCount, elapsed.Round(time.Second), total, float64(total)/float64(nodeCount),
		writes, float64(writes)/float64(nodeCount), largest, len(parentData), slowest)

	// The budgets for requests and time are about twice what the operator
	// needs, so they catch a change in kind rather than in noise. Object
	// sizes do not vary between runs, so theirs are closer. A group's
	// object is written whole on every status write, and etcd refuses
	// anything over 1.5 MiB; operating.md states its size. The slowest
	// reconcile is a group's that drains or uncordons a batch of 50, as
	// the API rate limits pace its request for each node. A group's spec
	// is patched when its upgrade's settings or phase change, a few times
	// a hop, never for each batch or pass.
	budgets := make([]budget, 0, 6+len(slowest))
	budgets = append(budgets,
		budget{"patches of NodeGroupUpgrades", float64(counter.count("patch nodegroupupgrades")), 20},
		budget{"API requests per node", float64(total) / float64(nodeCount), 13},
		budget{"writes per node", float64(writes) / float64(nodeCount), 6},
		budget{"bytes in the largest NodeGroupUpgrade", float64(largest), 260_000},
		budget{"bytes in the KubernetesUpgrade", float64(len(parentData)), 6_000},
		budget{"minutes for the upgrade", elapsed.Minutes(), 18},
	)
	for name, upper := range slowest {
		budgets = append(budgets, budget{"seconds for the slowest " + name + " reconcile (bucket bound)", upper, 15})
	}
	for _, b := range budgets {
		if b.got > b.limit {
			t.Errorf("%s: %.1f, over the budget of %.1f", b.what, b.got, b.limit)
		}
	}
}

// budget is the most a measure of the scale test may come to.
type budget struct {
	what  string
	got   float64
	limit float64
}

// TestUpgradeUnderFaults upgrades a control plane and three worker groups
// at once while the API fails a share of the operator's requests, some of
// its writes are stored but answered with an error, and its manager is
// stopped and a new one started every few seconds, as a leader failover
// does. The upgrade must still complete, and at no point may a group have
// more nodes out of service than its batch allows, more than one
// control-plane node be out at once, or a node be uncordoned while its
// upgrade runs. STRESS_SEED replays a run; each run logs its seed.
func TestUpgradeUnderFaults(t *testing.T) {
	stressTest(t, "chaos")
	seed := uint64(time.Now().UnixNano())
	if s := os.Getenv("STRESS_SEED"); s != "" {
		var err error
		if seed, err = strconv.ParseUint(s, 10, 64); err != nil {
			t.Fatalf("STRESS_SEED: %v", err)
		}
	}
	t.Logf("seed %d (STRESS_SEED=%d replays it)", seed, seed)
	rng := &lockedRand{r: rand.New(rand.NewPCG(seed, seed))}
	faults := &faultInjector{rng: rng, failRate: 0.05, lostReplyRate: 0.02}

	env := startStressEnv(t)
	nodes := env.createNodes(t, 3, "cp-%d", map[string]string{k8sutil.ControlPlaneLabelKey: ""}, "")
	pools := []string{"pool-a", "pool-b", "pool-c"}
	for _, pool := range pools {
		nodes = append(nodes, env.createNodes(t, 12, pool+"-%d",
			map[string]string{upgrade.LinodeLKEPoolLabel: pool, upgrade.LinodeLKEClusterIDLabel: "1"}, "linode://")...)
	}
	adapter := newStressAdapter(env.direct, rng)
	overrides := make([]upgradev1alpha1.NodeGroupOverride, 0, len(pools))
	for _, pool := range pools {
		overrides = append(overrides, upgradev1alpha1.NodeGroupOverride{
			GroupName: pool, Strategy: ptr.To(upgradev1alpha1.StrategyInPlace),
		})
	}

	// Each manager runs for a few seconds; the next one takes the lease
	// the last gave up when it stopped, as a replica does in a rollout.
	var restarts int
	stopRestarts := make(chan struct{})
	restarted := make(chan struct{})
	go func() {
		defer close(restarted)
		for {
			stop, err := env.startManager(t, env.cfg, adapter, faults)
			if err != nil {
				t.Errorf("starting a manager: %v", err)
				return
			}
			select {
			case <-stopRestarts:
				stop()
				return
			case <-time.After(time.Duration(3000+rng.IntN(9000)) * time.Millisecond):
			}
			stop()
			restarts++
		}
	}()

	ku := env.createUpgrade(t, "chaos", overrides, 4)
	sampler := env.sampleOutOfService(t, adapter)
	env.waitForComplete(t, ku, 20*time.Minute)
	close(stopRestarts)
	<-restarted
	sampler.stop()

	env.checkUpgraded(t, nodes)
	adapter.checkViolations(t)
	sampler.check(t)
	failed, lost := faults.counts()
	t.Logf("completed through %d manager restarts, %d failed requests and %d writes stored but answered with an error",
		restarts, failed, lost)
	if restarts < 3 || failed == 0 || lost == 0 {
		t.Errorf("the run was too gentle to show anything: %d restarts, %d failed requests, %d lost replies",
			restarts, failed, lost)
	}
}

// stressEnv is an API server of a stress test's own, and a client of it
// that neither counts its requests nor fails them: the test's own reads,
// and the fake kubelets' writes.
type stressEnv struct {
	cfg     *rest.Config
	direct  client.Client
	version string
	target  string
}

func startStressEnv(t *testing.T) *stressEnv {
	t.Helper()
	if err := upgradev1alpha1.AddToScheme(scheme.Scheme); err != nil {
		t.Fatal(err)
	}
	logger := logr.Discard()
	if path := os.Getenv("STRESS_TEST_LOG"); path != "" {
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		logger = zap.New(zap.WriteTo(f), zap.UseDevMode(true))
	}
	logf.SetLogger(logger)

	testEnv := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
		BinaryAssetsDirectory: getFirstFoundEnvTestBinaryDir(),
	}
	cfg, err := testEnv.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = testEnv.Stop() })
	direct, err := client.New(cfg, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	server, err := dc.ServerVersion()
	if err != nil {
		t.Fatal(err)
	}
	v, err := k8sutil.ParseVersion(server.GitVersion)
	if err != nil {
		t.Fatal(err)
	}
	return &stressEnv{
		cfg: cfg, direct: direct, version: server.GitVersion,
		target: fmt.Sprintf("v%d.%d.0", v.Major(), v.Minor()+1),
	}
}

// createNodes creates n Ready nodes at the API server's version, named by
// nameFormat with the node's index, with the labels given and, when
// idPrefix is set, a providerID of idPrefix and the name.
func (e *stressEnv) createNodes(t *testing.T, n int, nameFormat string, labels map[string]string, idPrefix string) []string {
	t.Helper()
	names := make([]string, 0, n)
	for i := range n {
		node := &corev1.Node{Name: fmt.Sprintf(nameFormat, i), Labels: labels}
		if idPrefix != "" {
			node.Spec.ProviderID = idPrefix + node.Name
		}
		if err := e.direct.Create(t.Context(), node); err != nil {
			t.Fatal(err)
		}
		node.Status = corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			NodeInfo:   corev1.NodeSystemInfo{KubeletVersion: e.version, OperatingSystem: "linux"},
		}
		if err := e.direct.Status().Update(t.Context(), node); err != nil {
			t.Fatal(err)
		}
		names = append(names, node.Name)
	}
	return names
}

// startManager starts a manager as cmd/main.go does: leader election that
// gives the lease up on stop, the API rate limits, the cache and client
// options, and both controllers. faults, when set, fails the controllers'
// requests. The returned function stops it and waits until it has.
func (e *stressEnv) startManager(t *testing.T, cfg *rest.Config, adapter *stressAdapter,
	faults *faultInjector) (func(), error) {
	cfg = rest.CopyConfig(cfg)
	cfg.QPS, cfg.Burst = 20, 30
	leaseDuration, renewDeadline, retryPeriod := 15*time.Second, 10*time.Second, 2*time.Second
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                        scheme.Scheme,
		Cache:                         CacheOptions(kubeadm.ExecutorNamespace),
		Client:                        ClientOptions(),
		Metrics:                       metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress:        "0",
		LeaderElection:                true,
		LeaderElectionID:              "kubernetes-upgrade-operator-stress",
		LeaderElectionNamespace:       "kube-system",
		LeaseDuration:                 &leaseDuration,
		RenewDeadline:                 &renewDeadline,
		RetryPeriod:                   &retryPeriod,
		LeaderElectionReleaseOnCancel: true,
		// A manager started after another in this process registers the
		// same controllers again.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	if err != nil {
		return nil, err
	}
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, err
	}
	registry := provider.NewRegistry()
	for _, pt := range []upgradev1alpha1.ProviderType{upgradev1alpha1.ProviderKubeadm, upgradev1alpha1.ProviderLinodeLKE} {
		registry.Register(&stressProvider{stressAdapter: adapter, providerType: pt})
	}
	c := mgr.GetClient()
	reader := mgr.GetAPIReader()
	if faults != nil {
		c = faults.wrap(c)
		reader = faultyReader{Reader: reader, faults: faults}
	}
	if err := (&KubernetesUpgradeReconciler{
		Client: c, Scheme: mgr.GetScheme(), DiscoveryClient: dc, LeaseNamespace: "kube-system",
		Adapters: registry, APIReader: reader, RestConfig: cfg,
		Recorder: mgr.GetEventRecorder("kubernetesupgrade-controller"), ReconcileTimeout: 2 * time.Minute,
	}).SetupWithManager(mgr); err != nil {
		return nil, err
	}
	if err := (&NodeGroupUpgradeReconciler{
		Client: c, Scheme: mgr.GetScheme(), LeaseNamespace: "kube-system", Adapters: registry,
		MaxConcurrentReconciles: 4, ReconcileTimeout: 2 * time.Minute,
		Recorder: mgr.GetEventRecorder("nodegroupupgrade-controller"), RestConfig: cfg, APIReader: reader,
	}).SetupWithManager(mgr); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	return func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("manager: %v", err)
		}
	}, nil
}

// createUpgrade upgrades every node to the next minor, batch nodes at a
// time in each worker group.
func (e *stressEnv) createUpgrade(t *testing.T, name string, overrides []upgradev1alpha1.NodeGroupOverride,
	batch int32) *upgradev1alpha1.KubernetesUpgrade {
	t.Helper()
	ku := &upgradev1alpha1.KubernetesUpgrade{
		Name: name,
		Spec: upgradev1alpha1.KubernetesUpgradeSpec{
			TargetVersion: e.target,
			Defaults: &upgradev1alpha1.UpgradeDefaults{
				BatchSize:      ptr.To(batch),
				MaxUnavailable: ptr.To(intstr.FromInt32(batch)),
			},
			GroupOverrides: overrides,
		},
	}
	if err := e.direct.Create(t.Context(), ku); err != nil {
		t.Fatal(err)
	}
	return ku
}

func (e *stressEnv) waitForComplete(t *testing.T, ku *upgradev1alpha1.KubernetesUpgrade, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var got upgradev1alpha1.KubernetesUpgrade
	for time.Now().Before(deadline) {
		if err := e.direct.Get(t.Context(), client.ObjectKeyFromObject(ku), &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.Phase == upgradev1alpha1.PhaseComplete {
			return
		}
		if got.Status.Phase == upgradev1alpha1.PhaseFailed {
			t.Fatalf("the upgrade failed: %s", got.Status.Message)
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("the upgrade is still %s after %s: %s", got.Status.Phase, timeout, got.Status.Message)
}

// checkUpgraded checks every node runs the target, Ready and schedulable.
func (e *stressEnv) checkUpgraded(t *testing.T, names []string) {
	t.Helper()
	for _, name := range names {
		var node corev1.Node
		if err := e.direct.Get(t.Context(), client.ObjectKey{Name: name}, &node); err != nil {
			t.Fatal(err)
		}
		if node.Status.NodeInfo.KubeletVersion != e.target || node.Spec.Unschedulable {
			t.Errorf("node %s is at %s, unschedulable %v; want %s and schedulable",
				name, node.Status.NodeInfo.KubeletVersion, node.Spec.Unschedulable, e.target)
		}
	}
}

// outOfServiceSampler reads every node and every group several times a
// second, and records the most nodes of each group it saw cordoned at
// once. A group's batch, and one control-plane node, is the most that
// may be out of service at a time.
type outOfServiceSampler struct {
	done       chan struct{}
	stopped    chan struct{}
	mu         sync.Mutex
	most       map[string]int
	violations []string
}

func (e *stressEnv) sampleOutOfService(t *testing.T, adapter *stressAdapter) *outOfServiceSampler {
	t.Helper()
	s := &outOfServiceSampler{done: make(chan struct{}), stopped: make(chan struct{}), most: map[string]int{}}
	go func() {
		defer close(s.stopped)
		ctx := context.Background()
		for {
			select {
			case <-s.done:
				return
			case <-time.After(200 * time.Millisecond):
			}
			var groups upgradev1alpha1.NodeGroupUpgradeList
			var nodes corev1.NodeList
			read := time.Now()
			if e.direct.List(ctx, &groups) != nil || e.direct.List(ctx, &nodes) != nil {
				continue
			}
			cordoned := map[string]bool{}
			for _, n := range nodes.Items {
				if n.Spec.Unschedulable {
					cordoned[n.Name] = true
				}
			}
			s.mu.Lock()
			for _, g := range groups.Items {
				limit := int(ptr.Deref(g.Spec.BatchSize, 1))
				if g.Spec.Role == upgradev1alpha1.RoleControlPlane {
					limit = 1
				}
				var out []string
				for _, name := range g.Spec.Nodes {
					if cordoned[name] {
						out = append(out, name)
					}
				}
				s.most[g.Name] = max(s.most[g.Name], len(out))
				if len(out) > limit {
					s.violations = append(s.violations,
						fmt.Sprintf("group %s had %d nodes out of service at once, more than %d: %v", g.Name, len(out), limit, out))
				}
			}
			s.mu.Unlock()
			adapter.checkCordoned(cordoned, read)
		}
	}()
	return s
}

func (s *outOfServiceSampler) stop() { close(s.done); <-s.stopped }

func (s *outOfServiceSampler) check(t *testing.T) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	t.Logf("most nodes out of service at once, by group: %v", s.most)
	for _, v := range s.violations[:min(len(s.violations), 10)] {
		t.Error(v)
	}
}

// stressAdapter plays the kubelets of every group: a node it begins
// upgrading runs the target a moment later. It records where the
// operator breaks the rules an adapter relies on: a batch begun on a node
// that is not cordoned, a second batch begun in a group whose first has
// not finished, and a node uncordoned while its upgrade runs.
type stressAdapter struct {
	direct client.Client
	rng    *lockedRand

	mu         sync.Mutex
	running    map[string]stressRun // node -> its upgrade, until reported done
	violations []string
}

type stressRun struct {
	group       string
	begun, done time.Time
}

func newStressAdapter(direct client.Client, rng *lockedRand) *stressAdapter {
	return &stressAdapter{direct: direct, rng: rng, running: map[string]stressRun{}}
}

func (a *stressAdapter) violate(format string, args ...any) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.violations = append(a.violations, fmt.Sprintf(format, args...))
}

func (a *stressAdapter) checkViolations(t *testing.T) {
	t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, v := range a.violations[:min(len(a.violations), 10)] {
		t.Error(v)
	}
	if len(a.running) > 0 {
		t.Errorf("upgrades never reported done: %v", slices.Sorted(maps.Keys(a.running)))
	}
}

// checkCordoned records any node whose upgrade began before the nodes
// were read at read, and runs still, but which was not cordoned.
func (a *stressAdapter) checkCordoned(cordoned map[string]bool, read time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for name, run := range a.running {
		if !cordoned[name] && run.begun.Before(read) {
			a.violations = append(a.violations, fmt.Sprintf("node %s was uncordoned while its upgrade ran", name))
		}
	}
}

func (a *stressAdapter) beginBatch(ctx context.Context, uc provider.UpgradeContext, batch []corev1.Node) error {
	group := uc.Group.Name
	limit := int(ptr.Deref(uc.Group.Spec.BatchSize, 1))
	if uc.Group.Spec.Role == upgradev1alpha1.RoleControlPlane {
		limit = 1
	}
	if len(batch) > limit {
		a.violate("group %s began a batch of %d nodes, more than %d", group, len(batch), limit)
	}
	in := map[string]bool{}
	var names []string
	for _, n := range batch {
		in[n.Name] = true
		names = append(names, n.Name)
		var live corev1.Node
		if err := a.direct.Get(ctx, client.ObjectKey{Name: n.Name}, &live); err != nil {
			return err
		}
		if !live.Spec.Unschedulable {
			a.violate("group %s began upgrading node %s, which is not cordoned", group, n.Name)
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for name, run := range a.running {
		if run.group == group && !in[name] {
			a.violations = append(a.violations,
				fmt.Sprintf("group %s began a batch with %v while node %s's upgrade still ran", group, names, name))
		}
	}
	for _, n := range batch {
		a.startLocked(group, n.Name)
	}
	return nil
}

// startLocked starts node's upgrade unless it runs already, as when its
// batch is begun again after a restart.
func (a *stressAdapter) startLocked(group, node string) {
	if _, ok := a.running[node]; ok {
		return
	}
	took := 500 * time.Millisecond
	if a.rng != nil {
		took = time.Duration(500+a.rng.IntN(2500)) * time.Millisecond
	}
	now := time.Now()
	a.running[node] = stressRun{group: group, begun: now, done: now.Add(took)}
}

func (a *stressAdapter) pollBatch(ctx context.Context, uc provider.UpgradeContext,
	batch []corev1.Node) ([]provider.NodeResult, error) {
	results := make([]provider.NodeResult, 0, len(batch))
	for _, n := range batch {
		a.mu.Lock()
		run, ok := a.running[n.Name]
		a.mu.Unlock()
		var live corev1.Node
		if err := a.direct.Get(ctx, client.ObjectKey{Name: n.Name}, &live); err != nil {
			return nil, err
		}
		switch {
		case live.Status.NodeInfo.KubeletVersion == uc.TargetVersion:
		case !ok:
			// Polled without having been begun here: an executor Job that a
			// manager created just before it stopped runs all the same.
			if !live.Spec.Unschedulable {
				a.violate("group %s polled node %s, which is not cordoned", uc.Group.Name, n.Name)
			}
			a.mu.Lock()
			a.startLocked(uc.Group.Name, n.Name)
			a.mu.Unlock()
			results = append(results, provider.NodeResult{NodeName: n.Name, Phase: provider.NodePhaseInProgress})
			continue
		case time.Now().Before(run.done):
			results = append(results, provider.NodeResult{NodeName: n.Name, Phase: provider.NodePhaseInProgress})
			continue
		default:
			if !live.Spec.Unschedulable {
				a.violate("node %s finished its upgrade uncordoned", n.Name)
			}
			// A patch, so the operator's own writes to the node in between
			// do not make it conflict.
			base := live.DeepCopy()
			live.Status.NodeInfo.KubeletVersion = uc.TargetVersion
			if err := a.direct.Status().Patch(ctx, &live, client.MergeFrom(base)); err != nil {
				return nil, err
			}
		}
		a.mu.Lock()
		delete(a.running, n.Name)
		a.mu.Unlock()
		results = append(results, provider.NodeResult{NodeName: n.Name, Phase: provider.NodePhaseUpgraded})
	}
	return results, nil
}

// stressProvider is the stress adapter registered under one provider.
type stressProvider struct {
	*stressAdapter
	providerType upgradev1alpha1.ProviderType
}

func (p *stressProvider) Type() upgradev1alpha1.ProviderType { return p.providerType }
func (p *stressProvider) SupportsStrategy(s upgradev1alpha1.NodeGroupStrategy) bool {
	return s == upgradev1alpha1.StrategyInPlace
}
func (p *stressProvider) Precheck(context.Context, provider.UpgradeContext) (bool, string, error) {
	return true, "", nil
}
func (p *stressProvider) BeginBatch(ctx context.Context, uc provider.UpgradeContext, batch []corev1.Node) error {
	return p.beginBatch(ctx, uc, batch)
}
func (p *stressProvider) PollBatch(ctx context.Context, uc provider.UpgradeContext,
	batch []corev1.Node) ([]provider.NodeResult, error) {
	return p.pollBatch(ctx, uc, batch)
}
func (p *stressProvider) Verify(context.Context, provider.UpgradeContext) (bool, string, error) {
	return true, "", nil
}

// lockedRand is a seeded random source shared by goroutines.
type lockedRand struct {
	mu sync.Mutex
	r  *rand.Rand
}

func (l *lockedRand) IntN(n int) int { l.mu.Lock(); defer l.mu.Unlock(); return l.r.IntN(n) }

func (l *lockedRand) Float64() float64 { l.mu.Lock(); defer l.mu.Unlock(); return l.r.Float64() }

// faultInjector fails failRate of the requests it sees with an error an
// API server or the network gives, and stores lostReplyRate of the
// writes but answers them with a timeout, as when the reply is lost.
type faultInjector struct {
	rng           *lockedRand
	failRate      float64
	lostReplyRate float64

	mu           sync.Mutex
	failed, lost int
}

var errStressGR = schema.GroupResource{Group: "stress", Resource: "requests"}

func (f *faultInjector) fail(write bool) error {
	if f.rng.Float64() >= f.failRate {
		return nil
	}
	f.mu.Lock()
	f.failed++
	f.mu.Unlock()
	options := []error{
		apierrors.NewInternalError(errors.New("injected")),
		apierrors.NewServerTimeout(errStressGR, "injected", 1),
		apierrors.NewTooManyRequests("injected", 1),
		context.DeadlineExceeded,
		io.ErrUnexpectedEOF,
	}
	if write {
		options = append(options, apierrors.NewConflict(errStressGR, "injected", errors.New("injected")))
	}
	return options[f.rng.IntN(len(options))]
}

// write runs do unless the request fails first, and may then lose its
// reply.
func (f *faultInjector) write(do func() error) error {
	if err := f.fail(true); err != nil {
		return err
	}
	if err := do(); err != nil {
		return err
	}
	if f.rng.Float64() < f.lostReplyRate {
		f.mu.Lock()
		f.lost++
		f.mu.Unlock()
		return apierrors.NewTimeoutError("injected: the write was stored, its reply lost", 1)
	}
	return nil
}

func (f *faultInjector) counts() (failed, lost int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.failed, f.lost
}

// withoutWatch gives the manager's client the Watch method the
// interceptor asks for; the controllers never call it.
type withoutWatch struct{ client.Client }

func (withoutWatch) Watch(context.Context, client.ObjectList, ...client.ListOption) (watch.Interface, error) {
	return nil, errors.New("watch is not supported")
}

func (f *faultInjector) wrap(c client.Client) client.Client {
	return interceptor.NewClient(withoutWatch{c}, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := f.fail(false); err != nil {
				return err
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := f.fail(false); err != nil {
				return err
			}
			return c.List(ctx, list, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			return f.write(func() error { return c.Create(ctx, obj, opts...) })
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			return f.write(func() error { return c.Update(ctx, obj, opts...) })
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			return f.write(func() error { return c.Patch(ctx, obj, patch, opts...) })
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			return f.write(func() error { return c.Delete(ctx, obj, opts...) })
		},
		SubResourceCreate: func(ctx context.Context, c client.Client, sub string, obj, subObj client.Object,
			opts ...client.SubResourceCreateOption) error {
			return f.write(func() error { return c.SubResource(sub).Create(ctx, obj, subObj, opts...) })
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
			opts ...client.SubResourceUpdateOption) error {
			return f.write(func() error { return c.SubResource(sub).Update(ctx, obj, opts...) })
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch,
			opts ...client.SubResourcePatchOption) error {
			return f.write(func() error { return c.SubResource(sub).Patch(ctx, obj, patch, opts...) })
		},
	})
}

// faultyReader is the API reader with the same faults.
type faultyReader struct {
	client.Reader
	faults *faultInjector
}

func (r faultyReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := r.faults.fail(false); err != nil {
		return err
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func (r faultyReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := r.faults.fail(false); err != nil {
		return err
	}
	return r.Reader.List(ctx, list, opts...)
}

// requestCounter counts the requests a manager sends, by verb and
// resource.
type requestCounter struct {
	mu     sync.Mutex
	counts map[string]int
}

type countingTransport struct {
	next    http.RoundTripper
	counter *requestCounter
}

func (t countingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	kind := requestKind(req)
	t.counter.mu.Lock()
	t.counter.counts[kind]++
	t.counter.mu.Unlock()
	return t.next.RoundTrip(req)
}

// requestKind names a request by its verb and resource, such as
// "patch nodes" or "update nodegroupupgrades/status".
func requestKind(req *http.Request) string {
	parts := strings.Split(strings.Trim(req.URL.Path, "/"), "/")
	i := 2 // api/v1/...
	if len(parts) > 0 && parts[0] == "apis" {
		i = 3 // apis/group/version/...
	}
	if len(parts) <= i {
		return "discovery"
	}
	tail := parts[i:]
	if tail[0] == "namespaces" && len(tail) > 2 {
		tail = tail[2:]
	}
	resource := tail[0]
	if len(tail) > 2 {
		resource += "/" + tail[2]
	}
	verb := map[string]string{http.MethodPost: "create", http.MethodPut: "update", http.MethodPatch: "patch",
		http.MethodDelete: "delete"}[req.Method]
	if req.Method == http.MethodGet {
		switch {
		case req.URL.Query().Get("watch") == "true":
			verb = "watch"
		case len(tail) > 1:
			verb = "get"
		default:
			verb = "list"
		}
	}
	return verb + " " + resource
}

// report logs the counts and returns the requests and the writes.
func (c *requestCounter) count(kind string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[kind]
}

func (c *requestCounter) report(t *testing.T) (total, writes int) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, kind := range slices.Sorted(maps.Keys(c.counts)) {
		n := c.counts[kind]
		t.Logf("%8d %s", n, kind)
		total += n
		switch strings.Fields(kind)[0] {
		case "create", "update", "patch", "delete":
			writes += n
		}
	}
	return total, writes
}

// slowestReconciles returns, for each of the operator's controllers, the
// upper bound of the lowest bucket of its reconcile time histogram that
// holds every reconcile.
func slowestReconciles(t *testing.T) map[string]float64 {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	slowest := map[string]float64{}
	for _, family := range families {
		if family.GetName() != "controller_runtime_reconcile_time_seconds" {
			continue
		}
		for _, m := range family.GetMetric() {
			name := labelValue(m, "controller")
			h := m.GetHistogram()
			for _, b := range h.GetBucket() {
				if b.GetCumulativeCount() == h.GetSampleCount() {
					slowest[name] = max(slowest[name], b.GetUpperBound())
					break
				}
			}
		}
	}
	return slowest
}

func labelValue(m *dto.Metric, name string) string {
	for _, l := range m.GetLabel() {
		if l.GetName() == name {
			return l.GetValue()
		}
	}
	return ""
}
