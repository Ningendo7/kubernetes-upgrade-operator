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
	"slices"
	"testing"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
)

func TestPruneCandidates(t *testing.T) {
	desired := []DiscoveredGroup{
		{Name: "control-plane"},
		{Name: "ng-1"},
	}
	existing := []ExistingChild{
		{Name: "control-plane", Phase: upgradev1alpha1.NGUpgrading},
		{Name: "ng-1", Phase: upgradev1alpha1.NGComplete},
		{Name: "vanished-complete", Phase: upgradev1alpha1.NGComplete},
		{Name: "vanished-never-started", Phase: ""},
		{Name: "vanished-still-draining", Phase: upgradev1alpha1.NGDraining},
		{Name: "vanished-failed", Phase: upgradev1alpha1.NGFailed},
	}

	got := PruneCandidates(desired, existing)
	slices.Sort(got)
	want := []string{"vanished-complete", "vanished-never-started"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}
