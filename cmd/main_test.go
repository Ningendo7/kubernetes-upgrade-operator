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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/go-logr/logr/funcr"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/yaml"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/internal/controller"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider/kubeadm"
)

// TestRequestTimeout_RetryDialsAgain: a request that hangs is cut off at
// the limit, and the next request opens a new connection rather than
// queueing behind the stuck one. That is what lets a lease renewal reach a
// different API server when one stops answering. Each cut-off request is
// logged, because client-go recovers from it without logging anything at
// the default verbosity.
func TestRequestTimeout_RetryDialsAgain(t *testing.T) {
	var hang atomic.Bool
	hang.Store(true)
	release := make(chan struct{})
	defer close(release)
	var dials atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hang.Load() {
			select {
			case <-release:
			case <-r.Context().Done():
			}
			return
		}
		_, _ = io.WriteString(w, "ok")
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			dials.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	var mu sync.Mutex
	var logged []string
	log := funcr.New(func(prefix, args string) {
		mu.Lock()
		defer mu.Unlock()
		logged = append(logged, args)
	}, funcr.Options{})
	logLines := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), logged...)
	}

	client := &http.Client{Transport: requestTimeout{next: &http.Transport{}, timeout: 200 * time.Millisecond, log: log}}

	get := func() (string, error) {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
		if err != nil {
			return "", err
		}
		resp, err := client.Do(req)
		if err != nil {
			return "", err
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		return string(body), err
	}

	start := time.Now()
	if _, err := get(); err == nil {
		t.Fatal("expected the hung request to fail")
	}
	if waited := time.Since(start); waited > 2*time.Second {
		t.Fatalf("hung request took %s, want about the 200ms limit", waited)
	}
	if lines := logLines(); len(lines) != 1 || !strings.Contains(lines[0], "Leader election request timed out") {
		t.Fatalf("log after the hung request = %q, want one timeout line", lines)
	}

	hang.Store(false)
	body, err := get()
	if err != nil || body != "ok" {
		t.Fatalf("retry body = %q, err %v; the deadline must not cut off a body still being read", body, err)
	}
	if n := dials.Load(); n != 2 {
		t.Errorf("connections opened = %d, want 2: the retry must not reuse the stuck connection", n)
	}
	if lines := logLines(); len(lines) != 1 {
		t.Errorf("log after the retry = %q, want only the earlier timeout line", lines)
	}
}

// TestWaitForAPIServer: startup waits while the API server is down and goes
// on as soon as it answers, and never waits past its limit.
func TestWaitForAPIServer(t *testing.T) {
	var calls atomic.Int32
	waitForAPIServer(func() error {
		if calls.Add(1) < 3 {
			return errors.New("connection refused")
		}
		return nil
	}, time.Second, 10*time.Millisecond)
	if n := calls.Load(); n != 3 {
		t.Errorf("pinged %d times, want 3: it must stop as soon as the API server answers", n)
	}

	start := time.Now()
	waitForAPIServer(func() error { return errors.New("connection refused") }, 100*time.Millisecond, 10*time.Millisecond)
	if waited := time.Since(start); waited > time.Second {
		t.Errorf("waited %s for an API server that never answered, want about the 100ms limit", waited)
	}
}

// TestSetMemoryLimit: the runtime's soft limit is 90% of the container's,
// and an explicit GOMEMLIMIT or an unreadable limit leaves it alone.
func TestSetMemoryLimit(t *testing.T) {
	original := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(original) })

	cases := []struct {
		name           string
		container, env string
		want           int64
	}{
		{"container limit", "134217728", "", 134217728 / 10 * 9},
		{"GOMEMLIMIT set", "134217728", "100MiB", original},
		{"no limit", "", "", original},
		{"unreadable limit", "128Mi", "", original},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			debug.SetMemoryLimit(original)
			setMemoryLimit(tc.container, tc.env)
			if got := debug.SetMemoryLimit(-1); got != tc.want {
				t.Errorf("memory limit = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestManagerRegistersOnlyProvidersItCanUpgrade: discovery refuses a group
// whose provider has no adapter, before any node is touched. A placeholder
// adapter registered here would instead let such a group be drained and
// then wait forever.
func TestManagerRegistersOnlyProvidersItCanUpgrade(t *testing.T) {
	for _, p := range []upgradev1alpha1.ProviderType{
		upgradev1alpha1.ProviderKubeadm, upgradev1alpha1.ProviderGeneric,
	} {
		if _, ok := provider.DefaultRegistry.Get(p); !ok {
			t.Errorf("%s is not registered", p)
		}
	}
	for _, p := range []upgradev1alpha1.ProviderType{
		upgradev1alpha1.ProviderAWSEKSManagedNodeGroup,
		upgradev1alpha1.ProviderAWSAutoScalingGroup,
		upgradev1alpha1.ProviderLinodeLKE,
	} {
		if _, ok := provider.DefaultRegistry.Get(p); ok {
			t.Errorf("%s is registered, but its adapter is a placeholder", p)
		}
	}
}

// TestLeaderElectionLock_SharedByEveryInstall: the replicas elect their
// leader with a Lease at a fixed name in the lease namespace, not in the
// install's own namespace, so a second install on the cluster contends for
// the same Lease and waits as a standby. The holder names the install's
// namespace, so the Lease says which install leads, and a change of leader
// is logged, since no event is recorded for it.
func TestLeaderElectionLock_SharedByEveryInstall(t *testing.T) {
	hostname, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	var logged []string
	log := funcr.New(func(prefix, args string) { logged = append(logged, args) }, funcr.Options{})

	for _, tc := range []struct{ podNamespace, wantPrefix string }{
		{"ops-a", "ops-a/" + hostname + "_"},
		{"", hostname + "_"},
	} {
		lock, err := leaderElectionLock(&rest.Config{Host: "https://127.0.0.1:6443"}, "kube-system",
			tc.podNamespace, 10*time.Second, log)
		if err != nil {
			t.Fatal(err)
		}
		lease, ok := lock.(loggedLock)
		if !ok {
			t.Fatalf("lock is a %T, want loggedLock", lock)
		}
		if lease.LeaseMeta.Namespace != "kube-system" || lease.LeaseMeta.Name != leaderElectionID {
			t.Errorf("lock is on Lease %s/%s, want kube-system/%s",
				lease.LeaseMeta.Namespace, lease.LeaseMeta.Name, leaderElectionID)
		}
		id := lock.Identity()
		if !strings.HasPrefix(id, tc.wantPrefix) || len(id) == len(tc.wantPrefix) {
			t.Errorf("holder identity %q, want %q and a UUID", id, tc.wantPrefix)
		}
		if tc.podNamespace == "" && strings.Contains(id, "/") {
			t.Errorf("holder identity %q names a namespace, with none given", id)
		}
	}

	logged = nil
	lock, err := leaderElectionLock(&rest.Config{Host: "https://127.0.0.1:6443"}, "kube-system", "ops-a",
		10*time.Second, log)
	if err != nil {
		t.Fatal(err)
	}
	lock.RecordEvent("became leader")
	if len(logged) != 1 || !strings.Contains(logged[0], `"became leader"`) ||
		!strings.Contains(logged[0], lock.Identity()) {
		t.Errorf("logged %q, want one line saying %s became leader", logged, lock.Identity())
	}
}

// TestLeasesRole_GrantsOnlyTheOperatorsLeases: the Role installed in the
// lease namespace lets the manager renew and release its two Leases, by
// their names in the code, and no other Lease there, such as the leader
// election of kube-controller-manager and kube-scheduler.
func TestLeasesRole_GrantsOnlyTheOperatorsLeases(t *testing.T) {
	raw, err := os.ReadFile("../config/executor/leases_role.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var role *rbacv1.Role
	for doc := range strings.SplitSeq(string(raw), "\n---\n") {
		var r rbacv1.Role
		if err := yaml.Unmarshal([]byte(doc), &r); err != nil {
			t.Fatal(err)
		}
		if r.Kind == "Role" {
			role = &r
		}
	}
	if role == nil {
		t.Fatal("no Role in config/executor/leases_role.yaml")
	}
	if role.Namespace != defaultLeaseNamespace {
		t.Errorf("Role is in %s, but the manager takes its Leases from %s", role.Namespace, defaultLeaseNamespace)
	}
	type grant struct{ verbs, names string }
	var got []grant
	for _, rule := range role.Rules {
		if !slices.Equal(rule.APIGroups, []string{"coordination.k8s.io"}) ||
			!slices.Equal(rule.Resources, []string{"leases"}) {
			t.Errorf("rule %+v grants something other than Leases", rule)
			continue
		}
		names := slices.Clone(rule.ResourceNames)
		slices.Sort(names)
		got = append(got, grant{strings.Join(rule.Verbs, ","), strings.Join(names, ",")})
	}
	want := []grant{
		{"create", ""},
		{"get,update,delete", strings.Join(slices.Sorted(slices.Values(
			[]string{leaderElectionID, controller.UpgradeLeaseName})), ",")},
	}
	if !slices.Equal(got, want) {
		t.Errorf("Role grants %+v, want %+v", got, want)
	}
}

// TestManagerDisruptionBudget_KeepsAReplica: the manager's
// PodDisruptionBudget selects what the manager's Deployment does, lets a
// drain evict one replica at a time but never both, and the manager runs
// at a priority the pods a drain displaces cannot preempt.
func TestManagerDisruptionBudget_KeepsAReplica(t *testing.T) {
	read := func(path string, into any, kind string) {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for doc := range strings.SplitSeq(string(raw), "\n---\n") {
			var typeMeta metav1.TypeMeta
			if err := yaml.Unmarshal([]byte(doc), &typeMeta); err != nil {
				t.Fatal(err)
			}
			if typeMeta.Kind == kind {
				if err := yaml.Unmarshal([]byte(doc), into); err != nil {
					t.Fatal(err)
				}
				return
			}
		}
		t.Fatalf("no %s in %s", kind, path)
	}
	var deployment appsv1.Deployment
	read("../config/manager/manager.yaml", &deployment, "Deployment")
	var pdb policyv1.PodDisruptionBudget
	read("../config/default/manager_pdb.yaml", &pdb, "PodDisruptionBudget")

	// The Deployment's own selector: exactly its pods, which match it.
	if !maps.Equal(pdb.Spec.Selector.MatchLabels, deployment.Spec.Selector.MatchLabels) ||
		len(pdb.Spec.Selector.MatchExpressions) > 0 {
		t.Errorf("the PodDisruptionBudget selects %v, the Deployment %v",
			pdb.Spec.Selector, deployment.Spec.Selector)
	}
	if pdb.Spec.MinAvailable != nil || pdb.Spec.MaxUnavailable == nil || pdb.Spec.MaxUnavailable.IntValue() != 1 {
		t.Errorf("the PodDisruptionBudget allows %v unavailable (minAvailable %v), want maxUnavailable 1, "+
			"so a single replica can still be drained", pdb.Spec.MaxUnavailable, pdb.Spec.MinAvailable)
	}
	if deployment.Spec.Replicas == nil || *deployment.Spec.Replicas < 2 {
		t.Errorf("%v replicas: with one unavailable, none would be left", deployment.Spec.Replicas)
	}
	if got := deployment.Spec.Template.Spec.PriorityClassName; got != "system-cluster-critical" {
		t.Errorf("the manager runs at priority class %q, want system-cluster-critical", got)
	}
}

// TestManagerNamespace_RunsRestricted: the manager's namespace holds every
// pod in it to the restricted Pod Security Standard, and the manager's
// pod meets it, so admission lets it run there.
func TestManagerNamespace_RunsRestricted(t *testing.T) {
	raw, err := os.ReadFile("../config/manager/manager.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var ns *corev1.Namespace
	var pod *corev1.PodSpec
	for doc := range strings.SplitSeq(string(raw), "\n---\n") {
		var typeMeta metav1.TypeMeta
		if err := yaml.Unmarshal([]byte(doc), &typeMeta); err != nil {
			t.Fatal(err)
		}
		switch typeMeta.Kind {
		case "Namespace":
			ns = &corev1.Namespace{}
			if err := yaml.Unmarshal([]byte(doc), ns); err != nil {
				t.Fatal(err)
			}
		case "Deployment":
			var deployment appsv1.Deployment
			if err := yaml.Unmarshal([]byte(doc), &deployment); err != nil {
				t.Fatal(err)
			}
			pod = &deployment.Spec.Template.Spec
		}
	}
	if ns == nil || pod == nil {
		t.Fatal("manager.yaml has no Namespace or no Deployment")
	}
	if got := ns.Labels["pod-security.kubernetes.io/enforce"]; got != "restricted" {
		t.Errorf("the manager's namespace enforces Pod Security %q, want restricted", got)
	}
	if sc := pod.SecurityContext; sc == nil || !ptr.Deref(sc.RunAsNonRoot, false) ||
		sc.SeccompProfile == nil || sc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("the manager's pod security context %+v does not run as non-root with the runtime's seccomp profile",
			pod.SecurityContext)
	}
	for _, c := range pod.Containers {
		sc := c.SecurityContext
		if sc == nil || ptr.Deref(sc.AllowPrivilegeEscalation, true) || sc.Capabilities == nil ||
			!slices.Equal(sc.Capabilities.Drop, []corev1.Capability{"ALL"}) || len(sc.Capabilities.Add) > 0 {
			t.Errorf("container %s security context %+v allows what restricted refuses", c.Name, sc)
		}
	}
}

// TestManagerShutdown_FitsTheGracePeriod: a stopped manager waits for its
// reconciles and then gives up its leader lease. Its pod's grace period
// covers both, with room to spare, so the manager is not killed while it
// still holds the lease, which a standby would then have to wait out.
func TestManagerShutdown_FitsTheGracePeriod(t *testing.T) {
	raw, err := os.ReadFile("../config/manager/manager.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var grace *int64
	for doc := range strings.SplitSeq(string(raw), "\n---\n") {
		var deployment appsv1.Deployment
		if err := yaml.Unmarshal([]byte(doc), &deployment); err != nil {
			t.Fatal(err)
		}
		if deployment.Kind == "Deployment" {
			grace = deployment.Spec.Template.Spec.TerminationGracePeriodSeconds
		}
	}
	if grace == nil {
		t.Fatal("the manager's Deployment sets no terminationGracePeriodSeconds")
	}
	const spare = 5 * time.Second
	if need := gracefulShutdownTimeout + defaultRenewDeadline + spare; time.Duration(*grace)*time.Second < need {
		t.Errorf("terminationGracePeriodSeconds is %d, want at least %s: %s for the reconciles, "+
			"%s to give up the lease and %s to spare", *grace, need, gracefulShutdownTimeout, defaultRenewDeadline, spare)
	}
}

// TestCheckFlags: the manager refuses to start with no worker for the
// groups, no requests to the API server, or a reconcile timeout that is
// off or long enough to let the active upgrade's lease lapse.
func TestCheckFlags(t *testing.T) {
	if err := checkFlags(4, 20, 30, 2*time.Minute); err != nil {
		t.Errorf("the defaults are refused: %v", err)
	}
	if err := checkFlags(1, 0.5, 1, controller.MaxReconcileTimeout); err != nil {
		t.Errorf("the smallest settings are refused: %v", err)
	}
	for _, tc := range []struct {
		concurrency int
		qps         float64
		burst       int
		timeout     time.Duration
		flag        string
	}{
		{0, 20, 30, time.Minute, "--nodegroup-concurrency"},
		{4, 0, 30, time.Minute, "--kube-api-qps"},
		{4, -1, 30, time.Minute, "--kube-api-qps"},
		{4, 20, 0, time.Minute, "--kube-api-burst"},
		{4, 20, 30, 0, "--reconcile-timeout"},
		{4, 20, 30, controller.MaxReconcileTimeout + time.Second, "--reconcile-timeout"},
	} {
		err := checkFlags(tc.concurrency, tc.qps, tc.burst, tc.timeout)
		if err == nil || !strings.Contains(err.Error(), tc.flag) {
			t.Errorf("checkFlags(%d, %g, %d, %s) = %v, want an error naming %s",
				tc.concurrency, tc.qps, tc.burst, tc.timeout, err, tc.flag)
		}
	}
}

// TestSetExecutorImage_AllowsLatestOnlyWhenAsked: ALLOW_LATEST_EXECUTOR_IMAGE
// lets latest through only when it is "true".
func TestSetExecutorImage_AllowsLatestOnlyWhenAsked(t *testing.T) {
	previous := kubeadm.ExecutorImage
	t.Cleanup(func() { kubeadm.ExecutorImage = previous })
	for _, allowLatest := range []string{"", "false", "0", "FALSE"} {
		if err := setExecutorImage("executor:latest", allowLatest); err == nil {
			t.Errorf("latest accepted with ALLOW_LATEST_EXECUTOR_IMAGE=%q", allowLatest)
		}
	}
	for _, allowLatest := range []string{"true", "True", "1"} {
		if err := setExecutorImage("executor:latest", allowLatest); err != nil {
			t.Errorf("latest refused with ALLOW_LATEST_EXECUTOR_IMAGE=%q: %v", allowLatest, err)
		}
	}
	if err := setExecutorImage("executor:v0.1.0", "yes"); err == nil ||
		!strings.Contains(err.Error(), "ALLOW_LATEST_EXECUTOR_IMAGE") {
		t.Errorf("ALLOW_LATEST_EXECUTOR_IMAGE=yes: err %v, want it refused by name", err)
	}
	if err := setExecutorImage("executor:v0.1.0", ""); err != nil {
		t.Errorf("a version tag refused: %v", err)
	}
	if kubeadm.ExecutorImage != "executor:v0.1.0" {
		t.Errorf("ExecutorImage = %q, want executor:v0.1.0", kubeadm.ExecutorImage)
	}
}

// TestApplyExecutorSettings_RefusesWhatItCannotRead: a socket group ID or
// an ALLOW_UNPINNED_CHECKSUMS the manager cannot read stops it at start,
// naming the setting, as every other bad setting does, rather than
// starting without it. True and false are taken as strconv.ParseBool
// takes them.
func TestApplyExecutorSettings_RefusesWhatItCannotRead(t *testing.T) {
	gid, allow := kubeadm.ContainerdSocketGID, kubeadm.AllowUnpinnedChecksums
	t.Cleanup(func() { kubeadm.ContainerdSocketGID, kubeadm.AllowUnpinnedChecksums = gid, allow })
	for _, tc := range []struct {
		gid, allow string
		refused    string
		wantGID    *int64
		wantAllow  bool
	}{
		{gid: "", allow: "", wantGID: nil},
		{gid: "1001", allow: "true", wantGID: ptr.To[int64](1001), wantAllow: true},
		{gid: "0", allow: "1", wantGID: ptr.To[int64](0), wantAllow: true},
		{gid: "", allow: "False", wantGID: nil},
		{gid: "docker", refused: "CONTAINERD_SOCKET_GID"},
		{gid: "-1", refused: "CONTAINERD_SOCKET_GID"},
		{gid: "4294967296", refused: "CONTAINERD_SOCKET_GID"},
		{allow: "yes", refused: "ALLOW_UNPINNED_CHECKSUMS"},
	} {
		kubeadm.ContainerdSocketGID, kubeadm.AllowUnpinnedChecksums = nil, false
		err := applyExecutorSettings(tc.gid, tc.allow)
		if tc.refused != "" {
			if err == nil || !strings.Contains(err.Error(), tc.refused) {
				t.Errorf("gid %q allow %q: err %v, want it refused naming %s", tc.gid, tc.allow, err, tc.refused)
			}
			continue
		}
		if err != nil {
			t.Errorf("gid %q allow %q: %v", tc.gid, tc.allow, err)
			continue
		}
		if !reflect.DeepEqual(kubeadm.ContainerdSocketGID, tc.wantGID) || kubeadm.AllowUnpinnedChecksums != tc.wantAllow {
			t.Errorf("gid %q allow %q: socket GID %v, unpinned %v; want %v, %v", tc.gid, tc.allow,
				ptr.Deref(kubeadm.ContainerdSocketGID, -1), kubeadm.AllowUnpinnedChecksums,
				ptr.Deref(tc.wantGID, -1), tc.wantAllow)
		}
	}
}

// TestUninstallCheck: removing the operator is refused while anything it
// must still finish or clean up exists, naming each, and allowed once
// nothing does; a check that cannot read the cluster refuses too.
func TestUninstallCheck(t *testing.T) {
	const executorNS = "kuo-executor"
	job := func(ns, name string, done batchv1.JobConditionType) *batchv1.Job {
		j := &batchv1.Job{Namespace: ns, Name: name}
		if done != "" {
			j.Status.Conditions = []batchv1.JobCondition{{Type: done, Status: corev1.ConditionTrue}}
		}
		return j
	}
	check := func(c ctrlclient.Client) (int, string) {
		var out strings.Builder
		code := uninstallCheck(context.Background(), c, executorNS, &out)
		return code, out.String()
	}
	build := func(objs ...ctrlclient.Object) *fake.ClientBuilder {
		return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
			WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{})
	}

	code, out := check(build(job(executorNS, "done", batchv1.JobComplete),
		job(executorNS, "failed", batchv1.JobFailed)).Build())
	if code != 0 || !strings.Contains(out, "can be removed") {
		t.Errorf("nothing left: exit %d, %q; want 0", code, out)
	}

	ku := &upgradev1alpha1.KubernetesUpgrade{Name: "up",
		Status: upgradev1alpha1.KubernetesUpgradeStatus{Phase: upgradev1alpha1.PhaseWorkersUpgrade}}
	now := metav1.Now()
	ng := &upgradev1alpha1.NodeGroupUpgrade{Name: "up-workers",
		DeletionTimestamp: &now, Finalizers: []string{"upgrade.ningendo7.github.io/finalizer"}}
	code, out = check(build(ku, ng,
		job(executorNS, "kuo-upgrade-w1", ""), job(executorNS, "kuo-preflight-w2", batchv1.JobSuccessCriteriaMet),
		job(executorNS, "kuo-done", batchv1.JobComplete), job("default", "unrelated", "")).Build())
	if code != 1 {
		t.Errorf("exit %d, want 1", code)
	}
	for _, want := range []string{
		"KubernetesUpgrade up (phase WorkersUpgrade)",
		"NodeGroupUpgrade up-workers (being deleted)",
		"Job kuo-executor/kuo-upgrade-w1, still running",
		// Pods may still run until Complete or Failed is set.
		"Job kuo-executor/kuo-preflight-w2, still running",
		"helm uninstall --no-hooks, or force=true to make undeploy",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report %q does not say %q", out, want)
		}
	}
	for _, unwanted := range []string{"kuo-done", "unrelated"} {
		if strings.Contains(out, unwanted) {
			t.Errorf("report %q names %s", out, unwanted)
		}
	}

	many := make([]ctrlclient.Object, 0, 25)
	for i := range 25 {
		many = append(many, &upgradev1alpha1.KubernetesUpgrade{Name: fmt.Sprintf("up-%02d", i)})
	}
	code, out = check(build(many...).Build())
	if code != 1 || strings.Count(out, "  - KubernetesUpgrade") != maxBlockersShown ||
		!strings.Contains(out, "...and 5 more") || !strings.Contains(out, "(not started)") {
		t.Errorf("25 upgrades: exit %d, %q; want 1 and %d of them named, then the count of the rest",
			code, out, maxBlockersShown)
	}

	broken := build().WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c ctrlclient.WithWatch, list ctrlclient.ObjectList,
			opts ...ctrlclient.ListOption) error {
			if _, ok := list.(*batchv1.JobList); ok {
				return errors.New("forbidden")
			}
			return c.List(ctx, list, opts...)
		},
	}).Build()
	if code, out := check(broken); code != 1 || !strings.Contains(out, "Could not check") {
		t.Errorf("unreadable Jobs: exit %d, %q; want 1", code, out)
	}

	// A cluster with the manager but not the CRDs, as before `make install`
	// or after `make uninstall`: there is no upgrade to strand, but an
	// executor Job still running on a node is.
	withoutCRDs := func(objs ...ctrlclient.Object) ctrlclient.Client {
		return build(objs...).WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, c ctrlclient.WithWatch, list ctrlclient.ObjectList,
				opts ...ctrlclient.ListOption) error {
				switch list.(type) {
				case *upgradev1alpha1.KubernetesUpgradeList, *upgradev1alpha1.NodeGroupUpgradeList:
					return &meta.NoKindMatchError{GroupKind: upgradev1alpha1.GroupVersion.WithKind("x").GroupKind()}
				}
				return c.List(ctx, list, opts...)
			},
		}).Build()
	}
	if code, out := check(withoutCRDs(job(executorNS, "done", batchv1.JobComplete))); code != 0 ||
		!strings.Contains(out, "can be removed") {
		t.Errorf("no CRDs: exit %d, %q; want 0", code, out)
	}
	if code, out := check(withoutCRDs(job(executorNS, "kuo-upgrade-w1", ""))); code != 1 ||
		!strings.Contains(out, "Job kuo-executor/kuo-upgrade-w1, still running") {
		t.Errorf("no CRDs, Job running: exit %d, %q; want 1 naming the Job", code, out)
	}
	unreadableUpgrades := build().WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c ctrlclient.WithWatch, list ctrlclient.ObjectList,
			opts ...ctrlclient.ListOption) error {
			if _, ok := list.(*upgradev1alpha1.NodeGroupUpgradeList); ok {
				return errors.New("forbidden")
			}
			return c.List(ctx, list, opts...)
		},
	}).Build()
	if code, out := check(unreadableUpgrades); code != 1 || !strings.Contains(out, "Could not check") {
		t.Errorf("unreadable NodeGroupUpgrades: exit %d, %q; want 1", code, out)
	}
}

// TestLogOptions_JSONUnlessDevel: by default each line is one JSON object
// and debug messages are dropped, for a log pipeline to parse; --zap-devel
// gives console lines that include them.
func TestLogOptions_JSONUnlessDevel(t *testing.T) {
	logs := func(args ...string) []string {
		flags := flag.NewFlagSet("manager", flag.ContinueOnError)
		opts := logOptions(flags)
		if err := flags.Parse(args); err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		log := zap.New(zap.UseFlagOptions(opts), zap.WriteTo(&buf))
		log.Info("Started manager", "name", "kuo")
		log.V(1).Info("Checked Node")
		return strings.Split(strings.TrimSpace(buf.String()), "\n")
	}

	lines := logs()
	if len(lines) != 1 {
		t.Fatalf("default logs %q, want only the info line", lines)
	}
	var entry map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &entry); err != nil ||
		entry["msg"] != "Started manager" || entry["name"] != "kuo" {
		t.Errorf("default log line %q is not a JSON object with the message and its values: %v", lines[0], err)
	}

	lines = logs("--zap-devel")
	if len(lines) != 2 || !strings.Contains(lines[1], "Checked Node") {
		t.Fatalf("--zap-devel logs %q, want the info and the debug line", lines)
	}
	if json.Valid([]byte(lines[0])) {
		t.Errorf("--zap-devel log line %q is JSON, want console output", lines[0])
	}
}

// TestLogMessages_FollowStyle: every message passed to Info or Error in
// the operator's code starts with a capital letter and has no closing
// period, as the Kubernetes logging guidelines ask, so logs from every part
// of the operator read alike.
func TestLogMessages_FollowStyle(t *testing.T) {
	fset := token.NewFileSet()
	var checked int
	for _, dir := range []string{"../cmd", "../internal", "../pkg"} {
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			f, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			ast.Inspect(f, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				msgArg := map[string]int{"Info": 0, "Error": 1}
				i, ok := msgArg[sel.Sel.Name]
				if !ok || len(call.Args) <= i {
					return true
				}
				first, last := stringEnds(call.Args[i])
				if first == "" {
					return true
				}
				checked++
				if r, _ := utf8.DecodeRuneInString(first); !unicode.IsUpper(r) {
					t.Errorf("%s: log message %q starts lower-case", fset.Position(call.Pos()), first)
				}
				if strings.HasSuffix(last, ".") {
					t.Errorf("%s: log message %q ends with a period", fset.Position(call.Pos()), last)
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if checked < 50 {
		t.Errorf("checked only %d log messages, so the scan is missing the operator's log calls", checked)
	}
}

// stringEnds returns the first and last string literals of a message
// written as one literal or as literals joined with +, unquoted; "" when it
// is not a string literal.
func stringEnds(e ast.Expr) (first, last string) {
	switch e := e.(type) {
	case *ast.BasicLit:
		if e.Kind != token.STRING {
			return "", ""
		}
		s, err := strconv.Unquote(e.Value)
		if err != nil {
			return "", ""
		}
		return s, s
	case *ast.BinaryExpr:
		if e.Op != token.ADD {
			return "", ""
		}
		first, _ = stringEnds(e.X)
		_, last = stringEnds(e.Y)
		if first == "" || last == "" {
			return "", ""
		}
		return first, last
	case *ast.ParenExpr:
		return stringEnds(e.X)
	}
	return "", ""
}
