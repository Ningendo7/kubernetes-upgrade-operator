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
	"fmt"
	"strings"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/checksums"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/k8sutil"
)

// MaxMinorHops caps how many minor versions one KubernetesUpgrade may
// cross. A target this far ahead of the cluster is almost certainly a
// typo, and each hop is a full control-plane and fleet upgrade.
const MaxMinorHops = 5

// ComputeStepPlan breaks an upgrade from current to target into a sequence
// of single-minor-version hops, since Kubernetes only supports upgrading
// one minor version at a time. A nil, nil result means current already
// equals target.
//
// A target lower than current is always an error. Node groups are only
// ever moved to a newer version (see NextGroupTarget), so a downgrade plan
// would walk every group, drain nodes, change none of them, and still end
// with the upgrade reported complete.
func ComputeStepPlan(current, target string) ([]upgradev1alpha1.UpgradeStep, error) {
	// Checksums are pinned, and releases published, under "v1.31.0"; a
	// target written "1.31.0" would find neither.
	target = "v" + strings.TrimPrefix(strings.TrimSpace(target), "v")
	cmp, err := k8sutil.CompareVersions(current, target)
	if err != nil {
		return nil, err
	}

	if cmp == 0 {
		return nil, nil
	}

	if cmp > 0 {
		return nil, fmt.Errorf(
			"target version %q is lower than current version %q; downgrades are not supported",
			target,
			current,
		)
	}

	diff, err := k8sutil.MinorDiff(current, target)
	if err != nil {
		return nil, err
	}

	if diff > MaxMinorHops {
		return nil, fmt.Errorf(
			"target version %q is %d minor versions ahead of current version %q; "+
				"at most %d are allowed in one upgrade, which usually means a typo",
			target,
			diff,
			current,
			MaxMinorHops,
		)
	}

	if diff == 0 {
		// Same major.minor, only a patch/prerelease bump: one direct step.
		return []upgradev1alpha1.UpgradeStep{
			{FromVersion: current, ToVersion: target},
		}, nil
	}

	cv, err := k8sutil.ParseVersion(current)
	if err != nil {
		return nil, err
	}
	major := int64(cv.Major())
	minor := int64(cv.Minor())
	patch := int64(cv.Patch())

	steps := make([]upgradev1alpha1.UpgradeStep, 0, diff)
	from := fmt.Sprintf("v%d.%d.%d", major, minor, patch)
	for i := int64(1); i <= int64(diff); i++ {
		var to string
		if i == int64(diff) {
			// Final hop lands exactly on the requested target, preserving
			// any patch/prerelease detail the caller actually asked for.
			to = target
		} else {
			to = waypoint(uint64(major), uint64(minor+i))
		}
		steps = append(steps, upgradev1alpha1.UpgradeStep{
			FromVersion: from,
			ToVersion:   to,
		})
		from = to
	}

	return steps, nil
}

// NextGroupTarget computes the version a specific node group should move
// toward for the current reconcile pass. groupCurrent is that group's own
// actual current version (see GroupCurrentVersion) - which can differ from
// hopTarget in EITHER direction: a group that started behind the rest of
// the cluster (e.g. a previous upgrade paused partway through, or scope
// excluded it last time) can lag by more than one minor, while a group
// that already finished an earlier hop (or the whole upgrade) on a prior
// pass can be AHEAD of this hop's target. hopTarget is meant to be a
// single minor hop from wherever the cluster overall started (see
// ComputeStepPlan), but that assumption does not hold for every group
// individually, so this clamps: a group strictly AHEAD of hopTarget stays
// exactly where it is (returning hopTarget here would be a regression -
// telling an already-upgraded group to downgrade); a group exactly at
// hopTarget gets hopTarget back (a trivial no-op); a group within one
// minor of it gets hopTarget directly (the common case); a group further
// behind gets its own earlier, safe one-minor waypoint instead of jumping
// straight to hopTarget, and will need additional passes to catch all the
// way up.
func NextGroupTarget(groupCurrent, hopTarget string) (string, error) {
	cmp, err := k8sutil.CompareVersions(groupCurrent, hopTarget)
	if err != nil {
		return "", err
	}
	if cmp > 0 {
		return groupCurrent, nil
	}
	if cmp == 0 {
		return hopTarget, nil
	}

	diff, err := k8sutil.MinorDiff(groupCurrent, hopTarget)
	if err != nil {
		return "", err
	}
	if diff <= 1 {
		return hopTarget, nil
	}

	cv, err := k8sutil.ParseVersion(groupCurrent)
	if err != nil {
		return "", err
	}
	return waypoint(cv.Major(), cv.Minor()+1), nil
}

// waypoint picks the version an intermediate, one-minor hop lands on: the
// newest pinned patch of that minor, falling back to its .0 release when
// none is pinned (providers that need no pins, or a minor not yet added).
// A .0 release is usually the least stable patch of its minor, and is
// often older than the patch a cluster is upgrading from - v1.31.0 was
// released before v1.30.14 - so it carries fixes the cluster already had.
func waypoint(major, minor uint64) string {
	if v, ok := checksums.LatestPinnedPatch(major, minor); ok {
		return v
	}
	return fmt.Sprintf("v%d.%d.0", major, minor)
}
