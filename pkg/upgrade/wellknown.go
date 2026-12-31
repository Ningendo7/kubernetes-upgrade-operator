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

const (
	// ControlPlaneGroupName is the fixed group name for all control-plane
	// nodes, exported so the KubernetesUpgrade controller can look up this
	// specific well-known child by name.
	ControlPlaneGroupName = "control-plane"
	// VirtualKubeletTypeLabel is the label virtual kubelets set to
	// virtual-kubelet, and VirtualKubeletTaintPrefix starts the key of the
	// taint they set.
	VirtualKubeletTypeLabel   = "type"
	VirtualKubeletTaintPrefix = "virtual-kubelet.io/"

	// WorkerGroupName is the fixed group name for every worker node.
	WorkerGroupName = "workers"
)
