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
	"strings"
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/upgrade"
)

// TestSetSummaryConditions: Ready is True only once done; Reconciling and
// Stalled are present only while True, as kstatus reads them, and every
// condition records the generation it was decided from.
func TestSetSummaryConditions(t *testing.T) {
	for _, tc := range []struct {
		standing             standing
		reconciling, stalled bool
		wantReady            metav1.ConditionStatus
	}{
		{standingWorking, true, false, metav1.ConditionFalse},
		{standingDone, false, false, metav1.ConditionTrue},
		{standingStalled, false, true, metav1.ConditionFalse},
		{standingHeld, false, false, metav1.ConditionFalse},
	} {
		// Start from the opposite of what is wanted, so each condition
		// must be set or removed.
		conditions := []metav1.Condition{
			{Type: reconcilingConditionType, Status: metav1.ConditionTrue, Reason: "Old"},
			{Type: stalledConditionType, Status: metav1.ConditionTrue, Reason: "Old"},
		}
		if !setSummaryConditions(&conditions, 7, tc.standing, "Why", "Because") {
			t.Errorf("standing %d: reported no change", tc.standing)
		}
		ready := meta.FindStatusCondition(conditions, readyConditionType)
		if ready == nil || ready.Status != tc.wantReady || ready.Reason != "Why" || ready.Message != "Because" ||
			ready.ObservedGeneration != 7 {
			t.Errorf("standing %d: Ready is %+v, want %s for generation 7", tc.standing, ready, tc.wantReady)
		}
		for condType, want := range map[string]bool{
			reconcilingConditionType: tc.reconciling, stalledConditionType: tc.stalled,
		} {
			c := meta.FindStatusCondition(conditions, condType)
			if got := c != nil; got != want {
				t.Errorf("standing %d: %s present %v, want %v", tc.standing, condType, got, want)
			}
			if c != nil && (c.Status != metav1.ConditionTrue || c.Reason != "Why" || c.ObservedGeneration != 7) {
				t.Errorf("standing %d: %s is %+v", tc.standing, condType, c)
			}
		}
		if setSummaryConditions(&conditions, 7, tc.standing, "Why", "Because") {
			t.Errorf("standing %d: setting it again reported a change", tc.standing)
		}
	}
}

func trueCondition(condType, reason string) metav1.Condition {
	return metav1.Condition{Type: condType, Status: metav1.ConditionTrue, Reason: reason, Message: reason + " message"}
}

// TestUpgradeStanding: an upgrade is done once Complete. It waits for a
// person once Failed, halted past its deadline or by a window it cannot
// use, or waiting on a group whose provider was guessed or cannot be
// upgraded, or in a phase this version does not know; a pause by a
// person holds it. Anything else is under way, its phase the reason.
func TestUpgradeStanding(t *testing.T) {
	for _, tc := range []struct {
		name       string
		phase      upgradev1alpha1.KubernetesUpgradePhase
		paused     bool
		conditions []metav1.Condition
		want       standing
		wantReason string
	}{
		{"new", "", false, nil, standingWorking, "Pending"},
		{"upgrading workers", upgradev1alpha1.PhaseWorkersUpgrade, false, nil, standingWorking, "WorkersUpgrade"},
		{"complete", upgradev1alpha1.PhaseComplete, false, nil, standingDone, "Complete"},
		{"complete and paused", upgradev1alpha1.PhaseComplete, true, nil, standingDone, "Complete"},
		{"failed", upgradev1alpha1.PhaseFailed, false, nil, standingStalled, "Failed"},
		{"unknown phase", "RollingBack", false, nil, standingStalled, unknownPhaseReason},
		{"unknown phase and paused", "RollingBack", true, nil, standingStalled, unknownPhaseReason},
		{"paused", upgradev1alpha1.PhaseWorkersUpgrade, true, nil, standingHeld, "Paused"},
		{"outside its window", upgradev1alpha1.PhaseWorkersUpgrade, false,
			[]metav1.Condition{trueCondition(haltedConditionType, upgrade.OutsideMaintenanceWindowReason)},
			standingWorking, "WorkersUpgrade"},
		{"past its deadline", upgradev1alpha1.PhaseWorkersUpgrade, false,
			[]metav1.Condition{trueCondition(haltedConditionType, upgrade.DeadlinePassedReason)},
			standingStalled, upgrade.DeadlinePassedReason},
		{"window it cannot use", upgradev1alpha1.PhaseControlPlaneUpgrade, false,
			[]metav1.Condition{trueCondition(haltedConditionType, upgrade.InvalidMaintenanceWindowReason)},
			standingStalled, upgrade.InvalidMaintenanceWindowReason},
		{"group paused by a person", upgradev1alpha1.PhaseWorkersUpgrade, false,
			[]metav1.Condition{trueCondition(groupPausedConditionType, pausedByUser)},
			standingHeld, groupPausedConditionType},
		{"group with a guessed provider", upgradev1alpha1.PhaseWorkersUpgrade, false,
			[]metav1.Condition{trueCondition(groupPausedConditionType, pausedForHeuristic)},
			standingStalled, pausedForHeuristic},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ku := &upgradev1alpha1.KubernetesUpgrade{
				Spec: upgradev1alpha1.KubernetesUpgradeSpec{Paused: tc.paused},
				Status: upgradev1alpha1.KubernetesUpgradeStatus{Phase: tc.phase, Conditions: tc.conditions,
					Message: "status message"},
			}
			got, reason, message := upgradeStanding(ku)
			if got != tc.want || reason != tc.wantReason {
				t.Errorf("got standing %d, reason %s; want %d, %s", got, reason, tc.want, tc.wantReason)
			}
			if message == "" {
				t.Error("no message")
			}
		})
	}
}

// TestGroupStanding: a group is done once Complete. It waits for a person
// once Failed, paused because its provider cannot be upgraded or was only
// guessed, owned by no upgrade, halted past its deadline, or in a phase
// this version does not know; a pause by a person, or with its upgrade,
// holds it. Anything else is under way, its phase the reason.
func TestGroupStanding(t *testing.T) {
	for _, tc := range []struct {
		name       string
		phase      upgradev1alpha1.NodeGroupUpgradePhase
		conditions []metav1.Condition
		want       standing
		wantReason string
	}{
		{"new", "", nil, standingWorking, "Pending"},
		{"draining", upgradev1alpha1.NGDraining, nil, standingWorking, "Draining"},
		{"complete", upgradev1alpha1.NGComplete, nil, standingDone, "Complete"},
		{"failed", upgradev1alpha1.NGFailed, nil, standingStalled, "Failed"},
		{"unknown phase", "RollingBack", nil, standingStalled, unknownPhaseReason},
		{"unknown phase and paused", "RollingBack",
			[]metav1.Condition{trueCondition(pausedConditionType, pausedByUser)}, standingStalled, unknownPhaseReason},
		{"provider not implemented", upgradev1alpha1.NGPaused, nil,
			standingStalled, "ProviderNotImplemented"},
		{"orphaned", upgradev1alpha1.NGUpgrading,
			[]metav1.Condition{trueCondition(orphanedConditionType, "NoParent")},
			standingStalled, orphanedConditionType},
		{"paused by a person", upgradev1alpha1.NGUpgrading,
			[]metav1.Condition{trueCondition(pausedConditionType, pausedByUser)}, standingHeld, "Paused"},
		{"paused with its upgrade", upgradev1alpha1.NGDraining,
			[]metav1.Condition{trueCondition(pausedConditionType, "UpgradePaused")}, standingHeld, "Paused"},
		{"paused for a guessed provider", "",
			[]metav1.Condition{trueCondition(pausedConditionType, pausedForHeuristic)},
			standingStalled, pausedForHeuristic},
		{"outside its window", upgradev1alpha1.NGVerifying,
			[]metav1.Condition{trueCondition(haltedConditionType, upgrade.OutsideMaintenanceWindowReason)},
			standingWorking, "Verifying"},
		{"past its deadline", upgradev1alpha1.NGVerifying,
			[]metav1.Condition{trueCondition(haltedConditionType, upgrade.DeadlinePassedReason)},
			standingStalled, upgrade.DeadlinePassedReason},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ng := &upgradev1alpha1.NodeGroupUpgrade{
				Status: upgradev1alpha1.NodeGroupUpgradeStatus{Phase: tc.phase, Conditions: tc.conditions,
					Message: "status message"},
			}
			got, reason, message := groupStanding(ng)
			if got != tc.want || reason != tc.wantReason {
				t.Errorf("got standing %d, reason %s; want %d, %s", got, reason, tc.want, tc.wantReason)
			}
			if message == "" {
				t.Error("no message")
			}
		})
	}
}

// TestStanding_KnowsEveryPhaseTheCRDAdmits: no phase the API server
// accepts is taken for one written by another version of the operator.
func TestStanding_KnowsEveryPhaseTheCRDAdmits(t *testing.T) {
	enum := func(file string) []any {
		values, _ := crdField(t, crdSchema(t, file), "status", "phase")["enum"].([]any)
		if len(values) == 0 {
			t.Fatalf("%s: status.phase has no enum", file)
		}
		return values
	}
	for _, v := range enum(kubernetesUpgradeCRD) {
		phase, _ := v.(string)
		ku := &upgradev1alpha1.KubernetesUpgrade{Status: upgradev1alpha1.KubernetesUpgradeStatus{
			Phase: upgradev1alpha1.KubernetesUpgradePhase(phase)}}
		if _, reason, _ := upgradeStanding(ku); reason == unknownPhaseReason {
			t.Errorf("KubernetesUpgrade phase %s is taken for an unknown one", phase)
		}
	}
	for _, v := range enum(nodeGroupUpgradeCRD) {
		phase, _ := v.(string)
		ng := &upgradev1alpha1.NodeGroupUpgrade{Status: upgradev1alpha1.NodeGroupUpgradeStatus{
			Phase: upgradev1alpha1.NodeGroupUpgradePhase(phase)}}
		if _, reason, _ := groupStanding(ng); reason == unknownPhaseReason {
			t.Errorf("NodeGroupUpgrade phase %s is taken for an unknown one", phase)
		}
	}
}

// TestReconcile_UnknownPhaseStallsAndChangesNothing: an upgrade and a
// group in a phase another version of the operator wrote are marked
// Stalled, so tools and people see that they wait, and nothing else of
// theirs or of their nodes changes.
func TestReconcile_UnknownPhaseStallsAndChangesNothing(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		upgradev1alpha1.AddToScheme, corev1.AddToScheme, coordinationv1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	const unknown = "RollingBack"
	node := &corev1.Node{Name: "w-1"}
	ku := &upgradev1alpha1.KubernetesUpgrade{
		Name: "upgrade", UID: "uid-upgrade", Finalizers: []string{kubernetesUpgradeFinalizer},
		Spec:   upgradev1alpha1.KubernetesUpgradeSpec{TargetVersion: "v1.31.14"},
		Status: upgradev1alpha1.KubernetesUpgradeStatus{Phase: unknown, Message: "rolling back"},
	}
	ng := &upgradev1alpha1.NodeGroupUpgrade{
		Name: "workers", Finalizers: []string{nodeGroupUpgradeFinalizer},
		Spec: upgradev1alpha1.NodeGroupUpgradeSpec{
			TargetVersion: "v1.31.14", Role: upgradev1alpha1.RoleWorker, Provider: upgradev1alpha1.ProviderKubeadm,
			Strategy: upgradev1alpha1.StrategyInPlace, Nodes: []string{node.Name},
		},
		// As the version that wrote the phase left it, with the conditions
		// a pass sets before it looks at the phase already in place.
		Status: upgradev1alpha1.NodeGroupUpgradeStatus{
			Phase:        unknown,
			NodeProgress: []upgradev1alpha1.NodeProgress{{Name: node.Name, Phase: unknown}},
			Conditions: []metav1.Condition{
				{Type: pausedConditionType, Status: metav1.ConditionFalse, Reason: "NotPaused", Message: "reflects spec.paused"},
				{Type: reconcilingConditionType, Status: metav1.ConditionTrue, Reason: unknown},
			},
		},
	}
	setParent(ng, ku)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ku, ng, node).
		WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{}, &upgradev1alpha1.NodeGroupUpgrade{}).
		Build()
	ctx := context.Background()

	kr := &KubernetesUpgradeReconciler{Client: c, LeaseNamespace: "operator-ns"}
	if _, err := kr.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ku)}); err != nil {
		t.Fatal(err)
	}
	gr := &NodeGroupUpgradeReconciler{Client: c}
	if _, err := gr.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ng)}); err != nil {
		t.Fatal(err)
	}

	var gotKU upgradev1alpha1.KubernetesUpgrade
	if err := c.Get(ctx, client.ObjectKeyFromObject(ku), &gotKU); err != nil {
		t.Fatal(err)
	}
	var gotNG upgradev1alpha1.NodeGroupUpgrade
	if err := c.Get(ctx, client.ObjectKeyFromObject(ng), &gotNG); err != nil {
		t.Fatal(err)
	}
	for name, conditions := range map[string][]metav1.Condition{
		"KubernetesUpgrade": gotKU.Status.Conditions, "NodeGroupUpgrade": gotNG.Status.Conditions,
	} {
		stalled := meta.FindStatusCondition(conditions, stalledConditionType)
		if stalled == nil || stalled.Status != metav1.ConditionTrue || stalled.Reason != unknownPhaseReason ||
			!strings.Contains(stalled.Message, unknown) {
			t.Errorf("%s: Stalled is %+v, want True for the unknown phase", name, stalled)
		}
	}
	if gotKU.Status.Phase != unknown || gotKU.Status.Message != ku.Status.Message {
		t.Errorf("KubernetesUpgrade status became phase %q, message %q", gotKU.Status.Phase, gotKU.Status.Message)
	}
	if gotNG.Status.Phase != unknown || !equality.Semantic.DeepEqual(gotNG.Status.NodeProgress, ng.Status.NodeProgress) {
		t.Errorf("NodeGroupUpgrade status became phase %q, progress %+v", gotNG.Status.Phase, gotNG.Status.NodeProgress)
	}
	var gotNode corev1.Node
	if err := c.Get(ctx, client.ObjectKeyFromObject(node), &gotNode); err != nil {
		t.Fatal(err)
	}
	if gotNode.Spec.Unschedulable {
		t.Error("the group's node was cordoned")
	}
}

// countStatusWrites returns a fake client holding objs and a counter of
// the status writes sent through it.
func countStatusWrites(t *testing.T, objs ...client.Object) (client.Client, *int) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := upgradev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	writes := 0
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&upgradev1alpha1.KubernetesUpgrade{}, &upgradev1alpha1.NodeGroupUpgrade{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
				opts ...client.SubResourceUpdateOption) error {
				writes++
				return c.SubResource(sub).Update(ctx, obj, opts...)
			},
		}).Build()
	return c, &writes
}

// TestFinishPass_UpgradeTakesInEdits: a pass that wrote nothing still
// records an edit to the spec, and writes nothing when there is none.
func TestFinishPass_UpgradeTakesInEdits(t *testing.T) {
	ku := &upgradev1alpha1.KubernetesUpgrade{
		Name: "upgrade", Generation: 3,
		Status: upgradev1alpha1.KubernetesUpgradeStatus{Phase: upgradev1alpha1.PhaseComplete, ObservedGeneration: 2},
	}
	setSummaryConditions(&ku.Status.Conditions, 2, standingDone, "Complete", "")
	c, writes := countStatusWrites(t, ku)
	r := &KubernetesUpgradeReconciler{Client: c}
	var got upgradev1alpha1.KubernetesUpgrade
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ku), &got); err != nil {
		t.Fatal(err)
	}
	if err := r.finishPass(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ku), &got); err != nil {
		t.Fatal(err)
	}
	if *writes != 1 || got.Status.ObservedGeneration != got.Generation {
		t.Errorf("%d writes, observedGeneration %d of generation %d; want one write taking the edit in",
			*writes, got.Status.ObservedGeneration, got.Generation)
	}
	if err := r.finishPass(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	if *writes != 1 {
		t.Errorf("%d writes once nothing changed, want none more", *writes)
	}
}
