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

package provider

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	obs "github.com/Ningendo7/kubernetes-upgrade-operator/pkg/observability"
)

// stubAdapter returns whatever it is told to, so the decorator's outcome
// classification can be checked against every branch.
type stubAdapter struct {
	ready    bool
	verified bool
	err      error
}

func (s *stubAdapter) Type() upgradev1alpha1.ProviderType { return upgradev1alpha1.ProviderGeneric }
func (s *stubAdapter) SupportsStrategy(upgradev1alpha1.NodeGroupStrategy) bool {
	return true
}
func (s *stubAdapter) Precheck(context.Context, UpgradeContext) (bool, string, error) {
	return s.ready, "", s.err
}
func (s *stubAdapter) BeginBatch(context.Context, UpgradeContext, []corev1.Node) error {
	return s.err
}
func (s *stubAdapter) PollBatch(context.Context, UpgradeContext, []corev1.Node) ([]NodeResult, error) {
	return nil, s.err
}
func (s *stubAdapter) Verify(context.Context, UpgradeContext) (bool, string, error) {
	return s.verified, "", s.err
}

// genericOperationCount reads the operation counter for the Generic
// provider, the one the instrumentation tests register.
func genericOperationCount(t *testing.T, operation, outcome string) float64 {
	t.Helper()
	return testutil.ToFloat64(obs.AdapterOperationTotal.WithLabelValues("Generic", operation, outcome))
}

func TestInstrumentedAdapter_OutcomeClassification(t *testing.T) {
	obs.AdapterOperationTotal.Reset()
	obs.AdapterOperationDuration.Reset()
	t.Cleanup(func() {
		obs.AdapterOperationTotal.Reset()
		obs.AdapterOperationDuration.Reset()
	})

	ctx := context.Background()
	boom := errors.New("boom")

	// Precheck: ready -> ok, not ready -> not_ready, err -> error.
	_, _, _ = instrument(&stubAdapter{ready: true}).Precheck(ctx, UpgradeContext{})
	_, _, _ = instrument(&stubAdapter{ready: false}).Precheck(ctx, UpgradeContext{})
	_, _, _ = instrument(&stubAdapter{err: boom}).Precheck(ctx, UpgradeContext{})
	if got := genericOperationCount(t, "Precheck", "ok"); got != 1 {
		t.Errorf("Precheck ok = %v, want 1", got)
	}
	if got := genericOperationCount(t, "Precheck", "not_ready"); got != 1 {
		t.Errorf("Precheck not_ready = %v, want 1", got)
	}
	if got := genericOperationCount(t, "Precheck", "error"); got != 1 {
		t.Errorf("Precheck error = %v, want 1", got)
	}

	// BeginBatch / PollBatch: only ok vs error.
	_ = instrument(&stubAdapter{}).BeginBatch(ctx, UpgradeContext{}, nil)
	_ = instrument(&stubAdapter{err: boom}).BeginBatch(ctx, UpgradeContext{}, nil)
	if got := genericOperationCount(t, "BeginBatch", "ok"); got != 1 {
		t.Errorf("BeginBatch ok = %v, want 1", got)
	}
	if got := genericOperationCount(t, "BeginBatch", "error"); got != 1 {
		t.Errorf("BeginBatch error = %v, want 1", got)
	}

	// Verify: verified -> ok, not verified -> not_ready.
	_, _, _ = instrument(&stubAdapter{verified: true}).Verify(ctx, UpgradeContext{})
	_, _, _ = instrument(&stubAdapter{verified: false}).Verify(ctx, UpgradeContext{})
	if got := genericOperationCount(t, "Verify", "ok"); got != 1 {
		t.Errorf("Verify ok = %v, want 1", got)
	}
	if got := genericOperationCount(t, "Verify", "not_ready"); got != 1 {
		t.Errorf("Verify not_ready = %v, want 1", got)
	}

	// A duration observation is recorded for every call above (8 total).
	if n := testutil.CollectAndCount(obs.AdapterOperationDuration); n == 0 {
		t.Errorf("expected duration histogram series to have been recorded")
	}
}

func TestInstrumentedAdapter_PassesResultsThrough(t *testing.T) {
	obs.AdapterOperationTotal.Reset()
	t.Cleanup(func() { obs.AdapterOperationTotal.Reset() })

	boom := errors.New("boom")
	a := instrument(&stubAdapter{ready: true, verified: true, err: boom})

	ready, _, err := a.Precheck(context.Background(), UpgradeContext{})
	if !ready || !errors.Is(err, boom) {
		t.Errorf("Precheck should pass the inner (ready=%v, err=%v) straight through, got (%v, %v)", true, boom, ready, err)
	}
}

func TestRegistry_RegisterInstrumentsButKeepsTypeAndStrategy(t *testing.T) {
	obs.AdapterOperationTotal.Reset()
	t.Cleanup(func() { obs.AdapterOperationTotal.Reset() })

	reg := NewRegistry()
	reg.Register(&stubAdapter{ready: true})

	got, ok := reg.Get(upgradev1alpha1.ProviderGeneric)
	if !ok {
		t.Fatal("expected the adapter to be registered")
	}
	if _, isInstrumented := got.(*instrumentedAdapter); !isInstrumented {
		t.Errorf("expected Get to return an *instrumentedAdapter, got %T", got)
	}
	if got.Type() != upgradev1alpha1.ProviderGeneric {
		t.Errorf("Type() should pass through, got %v", got.Type())
	}
	if !got.SupportsStrategy(upgradev1alpha1.StrategyInPlace) {
		t.Errorf("SupportsStrategy() should pass through")
	}

	// Registering an already-instrumented adapter must not double-wrap.
	reg.Register(got)
	again, _ := reg.Get(upgradev1alpha1.ProviderGeneric)
	first, ok1 := got.(*instrumentedAdapter)
	second, ok2 := again.(*instrumentedAdapter)
	if !ok1 || !ok2 {
		t.Fatalf("registered adapters should be instrumented, got %T and %T", got, again)
	}
	if second.inner != first.inner {
		t.Errorf("double-registration should not re-wrap")
	}
}

type abandoningStubAdapter struct {
	stubAdapter
	abandoned bool
}

func (s *abandoningStubAdapter) Abandon(context.Context, UpgradeContext) ([]string, error) {
	s.abandoned = true
	return []string{"n1"}, nil
}

// TestInstrumentedAdapter_PassesAbandonThrough: a wrapped adapter's cleanup
// must still run when its group is deleted.
func TestInstrumentedAdapter_PassesAbandonThrough(t *testing.T) {
	inner := &abandoningStubAdapter{}
	running, err := Abandon(context.Background(), instrument(inner), UpgradeContext{})
	if err != nil {
		t.Fatal(err)
	}
	if !inner.abandoned || !slices.Equal(running, []string{"n1"}) {
		t.Errorf("abandoned=%v running=%v; want the inner adapter's Abandon called and its nodes passed on",
			inner.abandoned, running)
	}
	if running, err := Abandon(context.Background(), instrument(&stubAdapter{}), UpgradeContext{}); err != nil ||
		running != nil {
		t.Errorf("an adapter without Abandon should be a no-op, got %v, %v", running, err)
	}
}

type stagedStubAdapter struct{ stubAdapter }

func (s *stagedStubAdapter) StagesControlPlane() bool { return true }

// TestInstrumentedAdapter_PassesStagedControlPlaneThrough: every adapter is
// wrapped on registration, so the wrapper must not hide the optional
// capability, or a control-plane group would silently fall back to one
// pass.
func TestInstrumentedAdapter_PassesStagedControlPlaneThrough(t *testing.T) {
	if !StagesControlPlane(instrument(&stagedStubAdapter{})) {
		t.Error("expected the wrapper to report the inner adapter's StagesControlPlane")
	}
	if StagesControlPlane(instrument(&stubAdapter{})) {
		t.Error("expected an adapter without the capability to stay single-pass when wrapped")
	}
}

type preflightStubAdapter struct {
	stubAdapter
	done    bool
	failure string
	calls   int
}

func (s *preflightStubAdapter) Preflight(context.Context, UpgradeContext) (bool, string, error) {
	s.calls++
	return s.done, s.failure, s.err
}

// TestInstrumentedAdapter_PassesPreflightThrough: every adapter is wrapped
// on registration, so a wrapper hiding Preflight would skip every node's
// preflight without a trace.
func TestInstrumentedAdapter_PassesPreflightThrough(t *testing.T) {
	obs.AdapterOperationTotal.Reset()
	t.Cleanup(func() { obs.AdapterOperationTotal.Reset() })
	ctx := context.Background()

	inner := &preflightStubAdapter{done: true, failure: "node w-1: refused"}
	done, failure, err := Preflight(ctx, instrument(inner), UpgradeContext{})
	if inner.calls != 1 || !done || failure != "node w-1: refused" || err != nil {
		t.Errorf("expected the inner verdict passed through, got (%v, %q, %v) after %d calls",
			done, failure, err, inner.calls)
	}

	_, _, _ = Preflight(ctx, instrument(&preflightStubAdapter{done: true}), UpgradeContext{})
	_, _, _ = Preflight(ctx, instrument(&preflightStubAdapter{done: false}), UpgradeContext{})
	failing := &preflightStubAdapter{err: errors.New("boom")}
	_, _, _ = Preflight(ctx, instrument(failing), UpgradeContext{})
	for outcome, want := range map[string]float64{"ok": 1, "not_ready": 2, "error": 1} {
		if got := genericOperationCount(t, "Preflight", outcome); got != want {
			t.Errorf("Preflight %s = %v, want %v", outcome, got, want)
		}
	}

	// An adapter with nothing to check passes, and records nothing.
	done, failure, err = Preflight(ctx, instrument(&stubAdapter{}), UpgradeContext{})
	if !done || failure != "" || err != nil {
		t.Errorf("an adapter without Preflight should pass, got (%v, %q, %v)", done, failure, err)
	}
	if got := genericOperationCount(t, "Preflight", "ok"); got != 1 {
		t.Errorf("an adapter without Preflight should record no operation, ok = %v", got)
	}
}

type snapshotStubAdapter struct {
	stubAdapter
	snapshots []upgradev1alpha1.EtcdSnapshot
	calls     int
}

func (s *snapshotStubAdapter) SnapshotEtcd(_ context.Context, _ UpgradeContext, name string) (
	bool, []upgradev1alpha1.EtcdSnapshot, string, error) {
	s.calls++
	return true, s.snapshots, "", nil
}

// TestInstrumentedAdapter_PassesEtcdSnapshotThrough: a wrapper hiding
// SnapshotEtcd would upgrade every control plane without saving etcd.
func TestInstrumentedAdapter_PassesEtcdSnapshotThrough(t *testing.T) {
	ctx := context.Background()
	inner := &snapshotStubAdapter{snapshots: []upgradev1alpha1.EtcdSnapshot{{Node: "cp-1", Path: "/x.db"}}}
	done, snapshots, failure, err := SnapshotEtcd(ctx, instrument(inner), UpgradeContext{}, "up")
	if inner.calls != 1 || !done || failure != "" || err != nil || len(snapshots) != 1 || snapshots[0].Node != "cp-1" {
		t.Errorf("expected the inner result passed through, got (%v, %v, %q, %v) after %d calls",
			done, snapshots, failure, err, inner.calls)
	}

	// An adapter without one has nothing to save.
	done, snapshots, failure, err = SnapshotEtcd(ctx, instrument(&stubAdapter{}), UpgradeContext{}, "up")
	if !done || len(snapshots) != 0 || failure != "" || err != nil {
		t.Errorf("an adapter without SnapshotEtcd should be done with nothing, got (%v, %v, %q, %v)",
			done, snapshots, failure, err)
	}
}

type postcheckStubAdapter struct {
	stubAdapter
	reason string
	calls  int
}

func (s *postcheckStubAdapter) Postcheck(context.Context, UpgradeContext) (bool, string, error) {
	s.calls++
	return s.reason == "", s.reason, nil
}

// TestInstrumentedAdapter_PassesPostcheckThrough: a wrapper hiding
// Postcheck would finish every upgrade with the control plane unchecked.
func TestInstrumentedAdapter_PassesPostcheckThrough(t *testing.T) {
	obs.AdapterOperationTotal.Reset()
	t.Cleanup(func() { obs.AdapterOperationTotal.Reset() })
	ctx := context.Background()

	inner := &postcheckStubAdapter{reason: "API server on node cp-1 serves v1.30.14"}
	healthy, reason, err := Postcheck(ctx, instrument(inner), UpgradeContext{})
	if inner.calls != 1 || healthy || reason != inner.reason || err != nil {
		t.Errorf("expected the inner verdict passed through, got (%v, %q, %v) after %d calls",
			healthy, reason, err, inner.calls)
	}
	if got := genericOperationCount(t, "Postcheck", "not_ready"); got != 1 {
		t.Errorf("Postcheck not_ready = %v, want 1", got)
	}

	// An adapter with nothing to check passes, and records nothing.
	healthy, reason, err = Postcheck(ctx, instrument(&stubAdapter{}), UpgradeContext{})
	if !healthy || reason != "" || err != nil {
		t.Errorf("an adapter without Postcheck should pass, got (%v, %q, %v)", healthy, reason, err)
	}
	if got := genericOperationCount(t, "Postcheck", "ok"); got != 0 {
		t.Errorf("an adapter without Postcheck should record no operation, ok = %v", got)
	}
}
