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

package checksums

import (
	"regexp"
	"testing"
)

var sha256Hex = regexp.MustCompile(`^[0-9a-f]{64}$`)

func TestLookupKube_KnownVersionReturnsEveryChecksum(t *testing.T) {
	// A version we have actually exercised end-to-end against a real
	// cluster - if this ever fails, the embedded table was regenerated
	// without it, which would silently break upgrades to that version.
	set, err := LookupKube("v1.31.9", "amd64")
	if err != nil {
		t.Fatalf("LookupKube: %v", err)
	}
	for name, sum := range pinned(set) {
		if !sha256Hex.MatchString(sum) {
			t.Errorf("%s checksum %q is not a 64-char hex sha256", name, sum)
		}
	}
}

// pinned names each checksum of a set as the table does.
func pinned(set KubeSet) map[string]string {
	return map[string]string{
		"kubeadm": set.Kubeadm, "kubeadm_deb": set.KubeadmDeb,
		"kubelet": set.Kubelet, "kubelet_deb": set.KubeletDeb,
		"kubectl": set.Kubectl, "kubectl_deb": set.KubectlDeb,
	}
}

// TestLookupKube_IncompleteSetFailsClosed: a set missing any checksum is
// refused, since the upgrade could need any one of them.
func TestLookupKube_IncompleteSetFailsClosed(t *testing.T) {
	full := parsed.Versions["v1.31.9"]["amd64"]
	for _, clear := range []func(*KubeSet){
		func(s *KubeSet) { s.Kubeadm = "" }, func(s *KubeSet) { s.KubeadmDeb = "" },
		func(s *KubeSet) { s.Kubelet = "" }, func(s *KubeSet) { s.KubeletDeb = "" },
		func(s *KubeSet) { s.Kubectl = "" }, func(s *KubeSet) { s.KubectlDeb = "" },
	} {
		set := full
		clear(&set)
		parsed.Versions["v0.0.1"] = map[string]KubeSet{"amd64": set}
		_, err := LookupKube("v0.0.1", "amd64")
		delete(parsed.Versions, "v0.0.1")
		if err == nil {
			t.Errorf("LookupKube accepted a set missing a checksum: %+v", set)
		}
	}
}

func TestLookupKube_UnknownVersionFailsClosed(t *testing.T) {
	if _, err := LookupKube("v9.99.0", "amd64"); err == nil {
		t.Fatal("expected an error for an unpinned version, got nil - callers must fail closed")
	}
}

func TestLookupKube_UnknownArchFailsClosed(t *testing.T) {
	if _, err := LookupKube("v1.31.9", "riscv64"); err == nil {
		t.Fatal("expected an error for an unpinned arch, got nil")
	}
}

// TestEmbeddedTableIsWellFormed catches a regenerated table that parsed
// but left entries empty (e.g. update-checksums.sh printed a WARN and the
// value silently became "").
func TestEmbeddedTableIsWellFormed(t *testing.T) {
	if len(parsed.Versions) == 0 {
		t.Fatal("embedded table has no Kubernetes versions")
	}
	for version, byArch := range parsed.Versions {
		if len(byArch) == 0 {
			t.Errorf("kubernetes %s has no arches", version)
		}
		for arch, set := range byArch {
			for name, sum := range pinned(set) {
				if !sha256Hex.MatchString(sum) {
					t.Errorf("kubernetes %s/%s: %s checksum %q is not a valid sha256", version, arch, name, sum)
				}
			}
		}
	}
}

func TestLatestPinnedPatch(t *testing.T) {
	if got, ok := LatestPinnedPatch(1, 31); !ok || got != "v1.31.14" {
		t.Errorf(
			"LatestPinnedPatch(1, 31) = %q, %v; want v1.31.14 (newest of v1.31.0, v1.31.9, v1.31.14 by semver, not by string)",
			got,
			ok,
		)
	}
	if got, ok := LatestPinnedPatch(1, 99); ok {
		t.Errorf("LatestPinnedPatch(1, 99) = %q, want none", got)
	}
}
