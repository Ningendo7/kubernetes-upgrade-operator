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

package upgrade

import (
	"reflect"
	"strings"
	"testing"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/checksums"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
)

func TestComputeStepPlan(t *testing.T) {
	tests := []struct {
		name    string
		current string
		target  string
		want    []upgradev1alpha1.UpgradeStep
		wantErr bool
	}{
		{
			name:    "already at target",
			current: "v1.29.4",
			target:  "v1.29.4",
			want:    nil,
		},
		{
			name:    "patch-only bump",
			current: "v1.29.4",
			target:  "v1.29.9",
			want: []upgradev1alpha1.UpgradeStep{
				{FromVersion: "v1.29.4", ToVersion: "v1.29.9"},
			},
		},
		{
			name:    "single minor hop",
			current: "v1.29.4",
			target:  "v1.30.0",
			want: []upgradev1alpha1.UpgradeStep{
				{FromVersion: "v1.29.4", ToVersion: "v1.30.0"},
			},
		},
		// The step's version is what checksums are looked up by and what
		// release URLs are built from, which all spell it with a "v".
		{
			name:    "target without a leading v, patch only",
			current: "v1.29.4",
			target:  "1.29.9",
			want: []upgradev1alpha1.UpgradeStep{
				{FromVersion: "v1.29.4", ToVersion: "v1.29.9"},
			},
		},
		{
			name:    "target without a leading v, one minor",
			current: "v1.29.4",
			target:  "1.30.2",
			want: []upgradev1alpha1.UpgradeStep{
				{FromVersion: "v1.29.4", ToVersion: "v1.30.2"},
			},
		},
		{
			// 1.29 has no pinned release, so its waypoint falls back to
			// .0; 1.30 does, so its waypoint is the newest pinned patch.
			name:    "multi-minor hop decomposes into single-minor steps",
			current: "v1.28.4",
			target:  "v1.31.2",
			want: []upgradev1alpha1.UpgradeStep{
				{FromVersion: "v1.28.4", ToVersion: "v1.29.0"},
				{FromVersion: "v1.29.0", ToVersion: "v1.30.14"},
				{FromVersion: "v1.30.14", ToVersion: "v1.31.2"},
			},
		},
		{
			name:    "minor downgrade rejected",
			current: "v1.30.0",
			target:  "v1.29.0",
			wantErr: true,
		},
		{
			name:    "patch downgrade rejected",
			current: "v1.30.4",
			target:  "v1.30.2",
			wantErr: true,
		},
		{
			name:    "major version change rejected",
			current: "v1.30.0",
			target:  "v2.0.0",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ComputeStepPlan(tt.current, tt.target)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil (steps=%+v)", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

// TestNextGroupTarget: a hop's ToVersion is computed from the apiserver's version, which is not
// necessarily a specific group's own actual current version (e.g. a group
// that started behind the rest of the cluster, or is resuming a
// partially-completed upgrade). NextGroupTarget must never hand back a
// target more than one minor ahead of groupCurrent, even when hopTarget
// itself is further ahead than that.
func TestNextGroupTarget(t *testing.T) {
	tests := []struct {
		name         string
		groupCurrent string
		hopTarget    string
		want         string
		wantErr      bool
	}{
		{
			name:         "group already at hop target",
			groupCurrent: "v1.29.15",
			hopTarget:    "v1.29.15",
			want:         "v1.29.15",
		},
		{
			name: "group already ahead of hop target: stays put, never regresses",
			// A group that already finished an earlier hop (or the whole
			// upgrade) on a prior pass can be strictly ahead of this
			// hop's target - returning hopTarget here would tell it to
			// downgrade.
			groupCurrent: "v1.30.0",
			hopTarget:    "v1.29.15",
			want:         "v1.30.0",
		},
		{
			name:         "group exactly one minor behind: goes straight to hop target",
			groupCurrent: "v1.29.15",
			hopTarget:    "v1.30.14",
			want:         "v1.30.14",
		},
		{
			name:         "group two minors behind: clamped to its own next minor, not hop target",
			groupCurrent: "v1.30.14",
			hopTarget:    "v1.32.13",
			want:         "v1.31.14", // newest pinned 1.31 patch
		},
		{
			name:         "group three minors behind: still only one minor at a time",
			groupCurrent: "v1.27.10",
			hopTarget:    "v1.30.14",
			want:         "v1.28.0",
		},
		{
			name:         "malformed groupCurrent",
			groupCurrent: "not-a-version",
			hopTarget:    "v1.30.14",
			wantErr:      true,
		},
		{
			name:         "malformed hopTarget",
			groupCurrent: "v1.28.15",
			hopTarget:    "not-a-version",
			wantErr:      true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NextGroupTarget(tt.groupCurrent, tt.hopTarget)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil (result=%q)", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

// TestWaypoint: intermediate hops land on the newest pinned patch of their
// minor, and on .0 only when nothing of that minor is pinned.
func TestWaypoint(t *testing.T) {
	if got := waypoint(1, 31); got != "v1.31.14" {
		t.Errorf("waypoint(1.31) = %s, want the newest pinned 1.31 patch v1.31.14", got)
	}
	if got := waypoint(1, 28); got != "v1.28.0" {
		t.Errorf("waypoint(1.28) = %s, want v1.28.0 (nothing pinned)", got)
	}
}

// TestComputeStepPlan_PinnedWaypointsAreUpgradable: every waypoint the plan
// picks must itself be a pinned version, or the kubeadm adapter would
// refuse that hop.
func TestComputeStepPlan_PinnedWaypointsAreUpgradable(t *testing.T) {
	steps, err := ComputeStepPlan("v1.30.14", "v1.32.13")
	if err != nil {
		t.Fatal(err)
	}
	if len(steps) != 2 || steps[0].ToVersion != "v1.31.14" || steps[1].FromVersion != "v1.31.14" {
		t.Fatalf("got %+v, want v1.30.14 -> v1.31.14 -> v1.32.13", steps)
	}
	for _, s := range steps {
		if _, err := checksums.LookupKube(s.ToVersion, "amd64"); err != nil {
			t.Errorf("hop to %s is not pinned: %v", s.ToVersion, err)
		}
	}
}

// TestComputeStepPlan_RejectsImplausibleHopCount: a target more than
// MaxMinorHops minors ahead fails the plan instead of scheduling that many
// full upgrades.
func TestComputeStepPlan_RejectsImplausibleHopCount(t *testing.T) {
	if _, err := ComputeStepPlan("v1.30.14", "v1.35.0"); err != nil {
		t.Fatalf("5 hops should be allowed: %v", err)
	}
	if _, err := ComputeStepPlan("v1.30.14", "v1.36.0"); err == nil {
		t.Fatal("6 hops should be rejected")
	}
}

// FuzzComputeStepPlan: for any pair of versions the plan is refused or is
// a chain of upgrades from current to exactly the target, each crossing at
// most one minor version, and never more than MaxMinorHops of them.
func FuzzComputeStepPlan(f *testing.F) {
	for _, seed := range [][2]string{
		{"v1.30.14", "v1.31.14"}, {"v1.30.14", "1.35.0"}, {"v1.31.2", "v1.31.2"}, {"v1.31.2", "v1.30.0"},
		{"v1.31.0-rc.1", "v1.31.0"}, {"v1.0.0", "v1.9223372036854775808.0"}, {"v1.30.0", "v2.0.0"},
		{"v1.30.0", " v1.33.1 "}, {"", "v1.30.0"}, {"v1.31.0-rc.1", "v1.33.0"},
		{"v1.18446744073709551613.0", "v1.18446744073709551615.0"},
	} {
		f.Add(seed[0], seed[1])
	}
	f.Fuzz(func(t *testing.T, current, target string) {
		steps, err := ComputeStepPlan(current, target)
		if err != nil {
			return
		}
		if len(steps) == 0 {
			if cmp, _ := k8sutil.CompareVersions(current, target); cmp != 0 {
				t.Fatalf("no steps from %q to %q, which differ", current, target)
			}
			return
		}
		if len(steps) > MaxMinorHops {
			t.Fatalf("%d steps from %q to %q, want at most %d", len(steps), current, target, MaxMinorHops)
		}
		if cmp, err := k8sutil.CompareVersions(steps[0].FromVersion, current); err != nil || cmp != 0 {
			t.Fatalf("plan from %q starts at %q", current, steps[0].FromVersion)
		}
		if last := steps[len(steps)-1].ToVersion; last != "v"+strings.TrimPrefix(strings.TrimSpace(target), "v") {
			t.Fatalf("plan to %q ends at %q", target, last)
		}
		for i, s := range steps {
			if i > 0 && s.FromVersion != steps[i-1].ToVersion {
				t.Fatalf("step %d starts at %q, after a step to %q", i, s.FromVersion, steps[i-1].ToVersion)
			}
			if cmp, err := k8sutil.CompareVersions(s.FromVersion, s.ToVersion); err != nil || cmp >= 0 {
				t.Fatalf("step %d from %q to %q is not an upgrade (%v)", i, s.FromVersion, s.ToVersion, err)
			}
			if diff, err := k8sutil.MinorDiff(s.FromVersion, s.ToVersion); err != nil || diff < 0 || diff > 1 {
				t.Fatalf("step %d from %q to %q crosses %d minors (%v)", i, s.FromVersion, s.ToVersion, diff, err)
			}
		}
	})
}

// FuzzNextGroupTarget: a group is never sent to an older version, nor more
// than one minor version past its own.
func FuzzNextGroupTarget(f *testing.F) {
	for _, seed := range [][2]string{
		{"v1.30.14", "v1.31.14"}, {"v1.29.1", "v1.31.14"}, {"v1.32.0", "v1.31.14"}, {"v1.31.14", "v1.31.14"},
		{"v1.0.0", "v1.18446744073709551615.0"}, {"v1.30.0", "v2.0.0"},
	} {
		f.Add(seed[0], seed[1])
	}
	f.Fuzz(func(t *testing.T, groupCurrent, hopTarget string) {
		next, err := NextGroupTarget(groupCurrent, hopTarget)
		if err != nil {
			return
		}
		if cmp, err := k8sutil.CompareVersions(groupCurrent, next); err != nil || cmp > 0 {
			t.Fatalf("group at %q sent to %q (%v)", groupCurrent, next, err)
		}
		if diff, err := k8sutil.MinorDiff(groupCurrent, next); err != nil || diff > 1 {
			t.Fatalf("group at %q sent %d minors on, to %q (%v)", groupCurrent, diff, next, err)
		}
	})
}
