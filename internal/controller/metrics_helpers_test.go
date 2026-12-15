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
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	obs "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/observability"
)

// publishedPhases returns the phases the phase metric holds for the
// upgrade name, and its phase start time.
func publishedPhases(t *testing.T, name string) ([]string, int64) {
	t.Helper()
	ch := make(chan prometheus.Metric, 64)
	obs.KubernetesUpgradePhaseInfo.Collect(ch)
	close(ch)
	var phases []string
	for m := range ch {
		var out dto.Metric
		if err := m.Write(&out); err != nil {
			t.Fatal(err)
		}
		labels := map[string]string{}
		for _, l := range out.GetLabel() {
			labels[l.GetName()] = l.GetValue()
		}
		if labels["name"] == name {
			phases = append(phases, labels["phase"])
		}
	}
	slices.Sort(phases)
	start := int64(testutil.ToFloat64(obs.KubernetesUpgradePhaseStartTimestampSeconds.WithLabelValues(name)))
	return phases, start
}

// freshMetrics drops the upgrade name's series, as a restarted or newly
// elected manager starts without them.
func freshMetrics(t *testing.T, name string) {
	t.Helper()
	obs.DeleteKubernetesUpgrade(name)
	t.Cleanup(func() { obs.DeleteKubernetesUpgrade(name) })
}

// TestPhaseMetrics_PublishedFromStatusOnTheFirstReconcile: the metrics
// live in process memory. A manager that restarts, or a standby that
// takes over, must publish a stopped upgrade's phase on its first pass,
// or the alert on a Failed upgrade resolves itself with nobody having
// looked at it. The phase counts from when status says it began, not from
// when this process first saw it.
func TestPhaseMetrics_PublishedFromStatusOnTheFirstReconcile(t *testing.T) {
	failedAt := metav1.NewTime(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	created := metav1.NewTime(time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC))
	cases := []struct {
		name      string
		paused    bool
		status    upgradev1alpha1.KubernetesUpgradeStatus
		wantPhase string
		wantStart metav1.Time
	}{
		{
			name:      "failed",
			status:    upgradev1alpha1.KubernetesUpgradeStatus{Phase: upgradev1alpha1.PhaseFailed, PhaseTransitionTime: &failedAt},
			wantPhase: "Failed",
			wantStart: failedAt,
		},
		{
			name:      "paused by spec mid-upgrade",
			paused:    true,
			status:    upgradev1alpha1.KubernetesUpgradeStatus{Phase: upgradev1alpha1.PhaseWorkersUpgrade, PhaseTransitionTime: &failedAt},
			wantPhase: "WorkersUpgrade",
			wantStart: failedAt,
		},
		{
			name:      "never started, counted from creation",
			paused:    true,
			wantPhase: "Pending",
			wantStart: created,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			_ = coordinationv1.AddToScheme(scheme)
			_ = upgradev1alpha1.AddToScheme(scheme)
			ku := &upgradev1alpha1.KubernetesUpgrade{
				Name: "metrics-up", Finalizers: []string{kubernetesUpgradeFinalizer},
				CreationTimestamp: created,
				Spec:              upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.31.14", Paused: tc.paused},
				Status:            tc.status,
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ku).
				WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{}).Build()
			r := &KubernetesUpgradeReconciler{Client: c, OperatorNamespace: "operator-ns"}
			freshMetrics(t, ku.Name)

			if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ku)}); err != nil {
				t.Fatal(err)
			}
			phases, start := publishedPhases(t, ku.Name)
			if !slices.Equal(phases, []string{tc.wantPhase}) || start != tc.wantStart.Unix() {
				t.Errorf("published phases %v since %d, want [%s] since %d", phases, start, tc.wantPhase, tc.wantStart.Unix())
			}
		})
	}
}

// TestPhaseMetrics_FollowOnlyStoredStatus: a status write that conflicts
// stores nothing, so the metrics must still show the stored phase. Once a
// write is stored they move, with the start time status records.
func TestPhaseMetrics_FollowOnlyStoredStatus(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = coordinationv1.AddToScheme(scheme)
	_ = upgradev1alpha1.AddToScheme(scheme)
	ku := &upgradev1alpha1.KubernetesUpgrade{
		Name: "metrics-conflict", Finalizers: []string{kubernetesUpgradeFinalizer},
		Spec: upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.31.14"},
	}
	conflict := true
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ku).
		WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if _, ok := obj.(*upgradev1alpha1.KubernetesUpgrade); ok && conflict {
					return apierrors.NewConflict(schema.GroupResource{Resource: "kubernetesupgrades"}, obj.GetName(), nil)
				}
				return c.SubResource(sub).Update(ctx, obj, opts...)
			},
		}).Build()
	r := &KubernetesUpgradeReconciler{Client: c, OperatorNamespace: "operator-ns"}
	freshMetrics(t, ku.Name)
	reconcile := func() {
		t.Helper()
		if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ku)}); err != nil {
			t.Fatal(err)
		}
	}

	reconcile()
	if phases, _ := publishedPhases(t, ku.Name); !slices.Equal(phases, []string{"Pending"}) {
		t.Fatalf("after a conflicting write: published phases %v, want [Pending]", phases)
	}

	conflict = false
	reconcile()
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ku), ku); err != nil {
		t.Fatal(err)
	}
	if ku.Status.Phase != upgradev1alpha1.PhaseDiscovering || ku.Status.PhaseTransitionTime == nil {
		t.Fatalf("stored phase %q, transition time %v; want Discovering with a time", ku.Status.Phase, ku.Status.PhaseTransitionTime)
	}
	phases, start := publishedPhases(t, ku.Name)
	if !slices.Equal(phases, []string{"Discovering"}) || start != ku.Status.PhaseTransitionTime.Unix() {
		t.Errorf("published phases %v since %d, want [Discovering] since %d", phases, start, ku.Status.PhaseTransitionTime.Unix())
	}
}
