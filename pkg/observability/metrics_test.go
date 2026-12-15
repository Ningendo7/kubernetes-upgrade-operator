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

package observability

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// resetAll clears every vec these tests touch. The metrics are
// package-global (registered once in init), so tests share state and
// must not leak series into each other.
func resetAll(t *testing.T) {
	t.Helper()
	KubernetesUpgradePhaseInfo.Reset()
	KubernetesUpgradePhaseStartTimestampSeconds.Reset()
	NodeGroupNodesByPhase.Reset()
	t.Cleanup(func() {
		KubernetesUpgradePhaseInfo.Reset()
		KubernetesUpgradePhaseStartTimestampSeconds.Reset()
		NodeGroupNodesByPhase.Reset()
	})
}

func TestSetPhase_ClearsPriorPhaseForSameObject(t *testing.T) {
	resetAll(t)

	SetPhase("upg-1", "Discovering", time.Now())
	gauge := KubernetesUpgradePhaseInfo.WithLabelValues("upg-1", "Discovering")
	if got := testutil.ToFloat64(gauge); got != 1 {
		t.Fatalf("expected Discovering series = 1, got %v", got)
	}

	SetPhase("upg-1", "Prechecks", time.Now())

	// The old phase must be gone entirely, not just set to 0 - a lingering
	// {phase="Discovering"} series would make "count by (phase)" dashboards
	// double-count and break the Failed alert query.
	if n := testutil.CollectAndCount(KubernetesUpgradePhaseInfo); n != 1 {
		t.Errorf("expected exactly 1 phase series for the object, got %d", n)
	}
	gauge = KubernetesUpgradePhaseInfo.WithLabelValues("upg-1", "Prechecks")
	if got := testutil.ToFloat64(gauge); got != 1 {
		t.Errorf("expected Prechecks series = 1, got %v", got)
	}
}

func TestSetPhase_IndependentPerObject(t *testing.T) {
	resetAll(t)

	SetPhase("upg-a", "WorkersUpgrade", time.Now())
	SetPhase("upg-b", "ControlPlaneUpgrade", time.Now())

	if n := testutil.CollectAndCount(KubernetesUpgradePhaseInfo); n != 2 {
		t.Fatalf("expected 2 series (one per object), got %d", n)
	}

	// Transitioning one object must not disturb the other.
	SetPhase("upg-a", "Postchecks", time.Now())
	gauge := KubernetesUpgradePhaseInfo.WithLabelValues("upg-b", "ControlPlaneUpgrade")
	if got := testutil.ToFloat64(gauge); got != 1 {
		t.Errorf("upg-b's series should be untouched, got %v", got)
	}
}

func TestSetPhase_RecordsTheGivenStart(t *testing.T) {
	resetAll(t)

	since := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	SetPhase("upg-1", "Failed", since)

	got := testutil.ToFloat64(KubernetesUpgradePhaseStartTimestampSeconds.WithLabelValues("upg-1"))
	if int64(got) != since.Unix() {
		t.Errorf("timestamp %v, want %d", got, since.Unix())
	}
}

// TestSetPhase_RepublishingKeepsOneSeriesAndItsStart: every reconcile
// publishes the stored phase again. That must neither add series nor move
// the start, or a stuck upgrade would never look stuck.
func TestSetPhase_RepublishingKeepsOneSeriesAndItsStart(t *testing.T) {
	resetAll(t)

	since := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	for range 3 {
		SetPhase("upg-1", "WorkersUpgrade", since)
	}
	if n := testutil.CollectAndCount(KubernetesUpgradePhaseInfo); n != 1 {
		t.Errorf("expected 1 phase series, got %d", n)
	}
	got := testutil.ToFloat64(KubernetesUpgradePhaseStartTimestampSeconds.WithLabelValues("upg-1"))
	if int64(got) != since.Unix() {
		t.Errorf("timestamp %v, want %d", got, since.Unix())
	}
}

func TestDeleteKubernetesUpgrade_RemovesAllItsSeriesOnly(t *testing.T) {
	resetAll(t)

	SetPhase("gone", "Failed", time.Now())
	SetPhase("stays", "WorkersUpgrade", time.Now())

	DeleteKubernetesUpgrade("gone")

	if n := testutil.CollectAndCount(KubernetesUpgradePhaseInfo); n != 1 {
		t.Errorf("expected only the surviving object's phase series, got %d", n)
	}
	if n := testutil.CollectAndCount(KubernetesUpgradePhaseStartTimestampSeconds); n != 1 {
		t.Errorf("expected only the surviving object's timestamp series, got %d", n)
	}
	gauge := KubernetesUpgradePhaseInfo.WithLabelValues("stays", "WorkersUpgrade")
	if got := testutil.ToFloat64(gauge); got != 1 {
		t.Errorf("the surviving object's series should be intact, got %v", got)
	}
}

func TestSetNodeGroupNodesByPhase_CompleteMapZeroesDrainedPhases(t *testing.T) {
	resetAll(t)

	SetNodeGroupNodesByPhase("upg-1", "workers", "kubeadm", map[string]int32{
		"Draining":  3,
		"Upgrading": 0,
		"Upgraded":  0,
	})
	gauge := NodeGroupNodesByPhase.WithLabelValues("upg-1", "workers", "kubeadm", "Draining")
	if got := testutil.ToFloat64(gauge); got != 3 {
		t.Fatalf("expected Draining = 3, got %v", got)
	}

	// A later pass where those 3 have moved on - the caller passes a
	// complete map, so Draining must go to 0, not stay stale at 3.
	SetNodeGroupNodesByPhase("upg-1", "workers", "kubeadm", map[string]int32{
		"Draining":  0,
		"Upgrading": 0,
		"Upgraded":  3,
	})
	gauge = NodeGroupNodesByPhase.WithLabelValues("upg-1", "workers", "kubeadm", "Draining")
	if got := testutil.ToFloat64(gauge); got != 0 {
		t.Errorf("expected Draining = 0 after nodes moved on, got %v", got)
	}
	gauge = NodeGroupNodesByPhase.WithLabelValues("upg-1", "workers", "kubeadm", "Upgraded")
	if got := testutil.ToFloat64(gauge); got != 3 {
		t.Errorf("expected Upgraded = 3, got %v", got)
	}
}

func TestDeleteNodeGroupUpgrade_RemovesEveryPhaseSeriesForThatGroupOnly(t *testing.T) {
	resetAll(t)

	SetNodeGroupNodesByPhase("upg-1", "workers", "kubeadm", map[string]int32{
		"Draining": 1, "Upgrading": 1, "Upgraded": 2,
	})
	SetNodeGroupNodesByPhase("upg-1", "control-plane", "kubeadm", map[string]int32{
		"Upgraded": 3,
	})

	DeleteNodeGroupUpgrade("upg-1", "workers")

	if n := testutil.CollectAndCount(NodeGroupNodesByPhase); n != 1 {
		t.Errorf("expected only the control-plane group's single series to remain, got %d", n)
	}
	gauge := NodeGroupNodesByPhase.WithLabelValues("upg-1", "control-plane", "kubeadm", "Upgraded")
	if got := testutil.ToFloat64(gauge); got != 3 {
		t.Errorf("the other group's series should be intact, got %v", got)
	}
}

// TestMetricLabelNames pins the label set of every metric - catches a
// stray string literal where a shared label constant was meant (e.g.
// "providerLabel" instead of providerLabel), which builds fine but
// silently ships the wrong label name to Prometheus.
func TestMetricLabelNames(t *testing.T) {
	cases := []struct {
		name  string
		c     prometheus.Collector
		setup func()
		want  []string
	}{
		{
			name:  "kuo_nodegroup_nodes_by_phase",
			c:     NodeGroupNodesByPhase,
			setup: func() { NodeGroupNodesByPhase.WithLabelValues("k", "g", "kubeadm", "Upgraded").Set(1) },
			want:  []string{"kubernetesupgrade", "nodegroup", "provider", "phase"},
		},
		{
			name:  "kuo_adapter_operation_total",
			c:     AdapterOperationTotal,
			setup: func() { AdapterOperationTotal.WithLabelValues("kubeadm", "Precheck", "ready").Inc() },
			want:  []string{"provider", "operation", "outcome"},
		},
		{
			name:  "kuo_executor_job_total",
			c:     ExecutorJobTotal,
			setup: func() { ExecutorJobTotal.WithLabelValues("kubeadm", "upgrade", "succeeded").Inc() },
			want:  []string{"provider", "kind", "outcome"},
		},
		{
			name:  "kuo_drain_blocked_total",
			c:     DrainBlockedTotal,
			setup: func() { DrainBlockedTotal.WithLabelValues("g", "kubeadm").Inc() },
			want:  []string{"nodegroup", "provider"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.setup()
			got := labelNamesOf(t, tc.c, tc.name)
			if !equalStringSets(got, tc.want) {
				t.Errorf("label names = %v, want %v", got, tc.want)
			}
		})
	}
}

func labelNamesOf(t *testing.T, c prometheus.Collector, metricName string) []string {
	t.Helper()
	reg := prometheus.NewRegistry()
	if err := reg.Register(c); err != nil {
		t.Fatalf("register: %v", err)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, f := range families {
		if f.GetName() != metricName || len(f.GetMetric()) == 0 {
			continue
		}
		labels := f.GetMetric()[0].GetLabel()
		names := make([]string, 0, len(labels))
		for _, lp := range labels {
			names = append(names, lp.GetName())
		}
		return names
	}
	t.Fatalf("metric %q not found in gathered families", metricName)
	return nil
}

func equalStringSets(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	seen := map[string]bool{}
	for _, s := range a {
		seen[s] = true
	}
	for _, s := range b {
		if !seen[s] {
			return false
		}
	}
	return true
}
