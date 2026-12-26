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

package k8sutil

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestIsNodeReady(t *testing.T) {
	tests := []struct {
		name       string
		conditions []corev1.NodeCondition
		want       bool
	}{
		{
			name:       "ready true",
			conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			want:       true,
		},
		{
			name:       "ready false",
			conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}},
			want:       false,
		},
		{name: "no ready condition", conditions: nil, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := &corev1.Node{Status: corev1.NodeStatus{Conditions: tt.conditions}}
			if got := IsNodeReady(node); got != tt.want {
				t.Errorf("IsNodeReady() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestNodeIsAtVersion(t *testing.T) {
	node := &corev1.Node{Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{KubeletVersion: "v1.29.4"}}}

	got, err := NodeIsAtVersion(node, "v1.29.4")
	if err != nil || !got {
		t.Fatalf("expected node to be at v1.29.4, got=%v err=%v", got, err)
	}

	got, err = NodeIsAtVersion(node, "v1.30.0")
	if err != nil || got {
		t.Fatalf("expected node to not be at v1.30.0, got=%v err=%v", got, err)
	}
}

func TestGetNode(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(&corev1.Node{Name: "node-1"}).
		Build()

	node, err := GetNode(context.Background(), c, "node-1")
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if node.Name != "node-1" {
		t.Fatalf("got node %q, want node-1", node.Name)
	}

	if _, err := GetNode(context.Background(), c, "missing"); err == nil {
		t.Fatalf("expected error for missing node")
	}
}

// TestSightings_Since: a stamp's age counts only as far as this process has
// seen the wait itself, so a stamp written by a clock running ahead (or by
// this one before it stepped back) cannot end a wait the moment it is seen.
func TestSightings_Since(t *testing.T) {
	var s Sightings
	t0 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	stamp := t0.Add(-20 * time.Minute)

	if got := s.Since("drain/w1", stamp, t0); got != 0 {
		t.Errorf("first sight of a 20m-old stamp: got %s, want 0", got)
	}
	if got := s.Since("drain/w1", stamp, t0.Add(11*time.Minute)); got != 11*time.Minute {
		t.Errorf("seen for 11m: got %s, want 11m", got)
	}
	if got := s.Since("drain/w2", t0.Add(-time.Minute), t0.Add(11*time.Minute)); got != 0 {
		t.Errorf("another key is a wait of its own: got %s, want 0", got)
	}

	// A stamp from a clock behind this one: never more than its own age.
	ahead := t0.Add(12 * time.Minute)
	s.Since("verify/cp1", ahead.Add(5*time.Minute), ahead)
	if got := s.Since("verify/cp1", ahead.Add(5*time.Minute), ahead.Add(3*time.Minute)); got != -2*time.Minute {
		t.Errorf("stamp 5m in the future, seen for 3m: got %s, want -2m", got)
	}

	// A new stamp under the same key is a new wait.
	restamp := t0.Add(11 * time.Minute)
	if got := s.Since("drain/w1", restamp, t0.Add(12*time.Minute)); got != 0 {
		t.Errorf("new stamp: got %s, want 0", got)
	}
}

func TestSightings_SeenForAndClear(t *testing.T) {
	var s Sightings
	t0 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	s.SeenFor("k", t0)
	if got := s.SeenFor("k", t0.Add(time.Minute)); got != time.Minute {
		t.Errorf("got %s, want 1m", got)
	}
	s.Clear("k")
	if got := s.SeenFor("k", t0.Add(2*time.Minute)); got != 0 {
		t.Errorf("after Clear: got %s, want 0", got)
	}
}

// TestSightings_ConcurrentUse: one Sightings is shared by every reconcile
// worker, and by every group a provider adapter upgrades, so it is used
// from several goroutines at once. Run with -race, this fails if any
// method reads or writes the map unlocked. The times pass the sweep
// interval, so sweeps run while other goroutines write.
func TestSightings_ConcurrentUse(t *testing.T) {
	var s Sightings
	t0 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	const workers, steps = 8, 200
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			own := fmt.Sprintf("drain/w%d", w)
			for i := range steps {
				now := t0.Add(time.Duration(i) * time.Minute)
				s.SeenFor(own, now)
				s.Since("shared", t0, now)
				if i%10 == 0 {
					s.Clear("shared")
				}
			}
		})
	}
	wg.Wait()
	for w := range workers {
		own := fmt.Sprintf("drain/w%d", w)
		if got := s.SeenFor(own, t0.Add(steps*time.Minute)); got != steps*time.Minute {
			t.Errorf("%s: got %s, want %s", own, got, steps*time.Minute)
		}
	}
}

// TestSightings_DropsIdleEntries: a key not looked at for over a day is
// forgotten, so waits that end without Clear do not accumulate. One looked
// at only every couple of hours is kept.
func TestSightings_DropsIdleEntries(t *testing.T) {
	var s Sightings
	t0 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	s.SeenFor("old", t0)
	s.SeenFor("sparse", t0)
	for h := 2; h <= 30; h += 2 {
		s.SeenFor("sparse", t0.Add(time.Duration(h)*time.Hour))
	}
	s.mu.Lock()
	_, kept := s.seen["old"]
	n := len(s.seen)
	s.mu.Unlock()
	if kept || n != 1 {
		t.Errorf("idle entry kept=%v, entries=%d; want it dropped and 1 left", kept, n)
	}
	if got := s.SeenFor("sparse", t0.Add(31*time.Hour)); got != 31*time.Hour {
		t.Errorf("a wait looked at every 2h must be kept: got %s", got)
	}
}
