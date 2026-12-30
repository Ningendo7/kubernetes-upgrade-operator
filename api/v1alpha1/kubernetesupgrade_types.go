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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
)

const (
	// MaxNodeGroups is the most node groups one upgrade may cover, each
	// with a NodeGroupUpgrade and an entry in status.discoveredGroups.
	MaxNodeGroups = 256
	// MaxEtcdSnapshots is how many etcd snapshots status.etcdSnapshots
	// lists: each hop that upgrades the control plane adds one per
	// control-plane node.
	MaxEtcdSnapshots = 64
)

// KubernetesUpgradeSpec defines the desired state of KubernetesUpgrade
type KubernetesUpgradeSpec struct {
	// targetVersion is the Kubernetes version to upgrade the cluster to, e.g. "v1.30.4".
	// It cannot be changed: the upgrade plan is fixed when the upgrade starts, so an
	// edit would be silently ignored. Create a new KubernetesUpgrade instead.
	// The leading "v" is optional. It names a release: the checksum table pins
	// no prerelease, and kubeadm refuses to upgrade to a release candidate
	// unless told to, so "v1.31.0-rc.1" is refused, as is build metadata.
	// Versions the cluster cannot reach from where it is (a downgrade, or too
	// many minor versions ahead) fail the upgrade before any node is touched,
	// with the reason in status.message.
	// +kubebuilder:validation:Pattern=`^v?(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="targetVersion is immutable; create a new KubernetesUpgrade to change it"
	// +required
	TargetVersion string `json:"targetVersion,omitempty"`

	// paused halts all reconciliation for this upgrade when true.
	// +optional
	Paused bool `json:"paused,omitempty"`

	// maintenanceWindow limits when a batch of nodes may start: only inside
	// one of its windows. A batch already started is finished outside it,
	// so a window should leave room for one batch to finish. Discovery runs
	// at once; the prechecks and the etcd snapshot wait for the first
	// batch. Edits apply to a running upgrade.
	// +optional
	MaintenanceWindow *MaintenanceWindow `json:"maintenanceWindow,omitempty"`

	// deadline is when the upgrade stops starting batches of nodes, and
	// running its prechecks. A batch already started is finished, and the
	// nodes not yet upgraded keep their version. The upgrade then waits,
	// holding its place, with a Halted condition, until the deadline is
	// moved or removed. Edits apply to a running upgrade.
	// +optional
	Deadline *metav1.Time `json:"deadline,omitempty"`

	// scope narrows which nodes are considered part of this upgrade.
	// A nil scope means "every node in the cluster".
	// +optional
	Scope *UpgradeScope `json:"scope,omitempty"`

	// defaults are cluster-wide fallbacks inherited by every discovered
	// NodeGroupUpgrade child unless overridden per-group. Edits take effect
	// on groups already running: a batch size from the next batch, drain
	// settings at the next look at a drain, timeouts at the next check. A
	// shorter timeout that has already run out acts at once: a stuck drain
	// is forced (with forceDrainAfterTimeout) and a waiting batch fails.
	// +optional
	Defaults *UpgradeDefaults `json:"defaults,omitempty"`

	// groupOverrides lets you tweak a specific *discovered* node group
	// (matched by groupName) without hand-authoring the whole child object.
	// At most one override per group. batchSize, maxUnavailable and pause
	// take effect on a running group as defaults do; strategy and skip
	// cannot change once the upgrade has started.
	// +kubebuilder:validation:MaxItems=64
	// +listType=map
	// +listMapKey=groupName
	// +optional
	GroupOverrides []NodeGroupOverride `json:"groupOverrides,omitempty"`

	// safety holds cluster-wide guardrails for the upgrade.
	// controlPlaneHealthTimeoutSeconds takes effect on a running group as
	// defaults do; skipEtcdSnapshot cannot change once the upgrade has
	// started.
	// +optional
	Safety *SafetyPolicy `json:"safety,omitempty"`
}

// UpgradeScope limits which nodes this upgrade considers.
type UpgradeScope struct {
	// nodeSelector limits which nodes are in scope. Nil selects all nodes.
	// +optional
	NodeSelector *metav1.LabelSelector `json:"nodeSelector,omitempty"`
}

// UpgradeDefaults are cluster-wide fallbacks for discovered node groups.
// +kubebuilder:validation:XValidation:rule="!has(self.forceDrainAfterTimeout) || !self.forceDrainAfterTimeout || !has(self.drainTimeoutSeconds) || self.drainTimeoutSeconds >= 60",message="drainTimeoutSeconds must be at least 60 when forceDrainAfterTimeout is true: a shorter wait deletes pods a PodDisruptionBudget protects almost at once"
type UpgradeDefaults struct {
	// maxUnavailable is how many nodes of a worker group may be upgraded at
	// once, as a count or a percentage of the group, rounded down but never
	// below one node. Ignored when batchSize is set. Control-plane groups
	// always upgrade one node at a time.
	// +optional
	// +kubebuilder:validation:XValidation:rule="type(self) == int ? self >= 0 : self.matches('^(100|[1-9]?[0-9])%$')",message="maxUnavailable must be a count of 0 or more, or a percentage from 0% to 100%"
	MaxUnavailable *intstr.IntOrString `json:"maxUnavailable,omitempty"`
	// batchSize is how many nodes of a worker group are upgraded at once.
	// Takes precedence over maxUnavailable.
	// +optional
	// +kubebuilder:validation:Minimum=1
	BatchSize *int32 `json:"batchSize,omitempty"`
	// drainTimeoutSeconds is how long draining a node may be blocked, for
	// example by a PodDisruptionBudget, before forceDrainAfterTimeout decides
	// what happens next. Defaults to 600. At least 60 when
	// forceDrainAfterTimeout is true.
	// +optional
	// +kubebuilder:validation:Minimum=1
	DrainTimeoutSeconds *int32 `json:"drainTimeoutSeconds,omitempty"`
	// forceDrainAfterTimeout deletes the pods still blocking a drain once
	// drainTimeoutSeconds passes. When false, the drain keeps retrying and
	// the upgrade reports it with a DrainStuck condition naming the
	// blocking pods, until whatever blocks them is relaxed.
	// +optional
	ForceDrainAfterTimeout *bool `json:"forceDrainAfterTimeout,omitempty"`
	// evictUnmanagedPods lets a drain evict pods no controller manages.
	// Nothing recreates such a pod, so evicting it deletes it for good.
	// When false, the default, these pods hold the drain until someone
	// deletes them, as kubectl drain does without --force;
	// forceDrainAfterTimeout does not delete them either.
	// +optional
	EvictUnmanagedPods *bool `json:"evictUnmanagedPods,omitempty"`
	// nodeReadyTimeoutSeconds bounds how long each upgraded batch may take
	// to come back healthy (Ready at the target version, system pods
	// running) before its group fails. Defaults to 600 on every group.
	// +optional
	// +kubebuilder:validation:Minimum=1
	NodeReadyTimeoutSeconds *int32 `json:"nodeReadyTimeoutSeconds,omitempty"`
}

// NodeGroupOverride overrides discovery-computed settings for one named node group.
type NodeGroupOverride struct {
	// groupName must match a group name produced by discovery.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	GroupName string `json:"groupName,omitempty"`
	// strategy overrides how the group's nodes are upgraded. Setting it also
	// confirms a group whose provider was only guessed (heuristic=true).
	// A strategy the group's provider cannot carry out, or Replace for the
	// control plane, fails the upgrade before any node is touched.
	// +optional
	Strategy *NodeGroupStrategy `json:"strategy,omitempty"`
	// maxUnavailable overrides spec.defaults.maxUnavailable for this group.
	// +optional
	MaxUnavailable *intstr.IntOrString `json:"maxUnavailable,omitempty"`
	// batchSize overrides spec.defaults.batchSize for this group.
	// +optional
	// +kubebuilder:validation:Minimum=1
	BatchSize *int32 `json:"batchSize,omitempty"`
	// pause halts only this group, leaving others to proceed.
	// +optional
	Pause *bool `json:"pause,omitempty"`
	// skip excludes this group from the current upgrade run entirely.
	// +optional
	Skip *bool `json:"skip,omitempty"`
}

// SafetyPolicy holds cluster-wide guardrails.
type SafetyPolicy struct {
	// controlPlaneHealthTimeoutSeconds bounds how long the control-plane
	// health and etcd quorum checks may keep failing before a batch starts,
	// after which the group fails instead of waiting forever. Defaults to
	// 900 on every group.
	// +optional
	// +kubebuilder:validation:Minimum=1
	ControlPlaneHealthTimeoutSeconds *int32 `json:"controlPlaneHealthTimeoutSeconds,omitempty"`

	// skipEtcdSnapshot turns off the etcd snapshot taken on each
	// control-plane node before a hop upgrades the control plane (see
	// status.etcdSnapshots). Set it only when etcd is backed up another
	// way, or a node has no room for a snapshot.
	// +optional
	SkipEtcdSnapshot bool `json:"skipEtcdSnapshot,omitempty"`
}

// EtcdSnapshot is one etcd snapshot taken before a hop upgraded the
// control plane, kept on the node it was taken from.
type EtcdSnapshot struct {
	// node is the control-plane node whose etcd member the snapshot was
	// taken from, and which holds the file.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Node string `json:"node,omitempty"`
	// path is the snapshot file on that node.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=4096
	// +required
	Path string `json:"path,omitempty"`
	// toVersion is the version of the hop the snapshot was taken before.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +required
	ToVersion string `json:"toVersion,omitempty"`
	// revision is the etcd revision the snapshot holds.
	// +optional
	Revision int64 `json:"revision,omitempty"`
	// sizeBytes is the size of the snapshot file.
	// +optional
	SizeBytes int64 `json:"sizeBytes,omitempty"`
	// takenAt is when the snapshot was finished.
	// +required
	TakenAt *metav1.Time `json:"takenAt,omitempty"`
}

// KubernetesUpgradePhase is the current phase of the top-level state machine.
// +kubebuilder:validation:Enum=Pending;Discovering;Prechecks;ControlPlaneUpgrade;WorkersUpgrade;Postchecks;Complete;Failed
type KubernetesUpgradePhase string

const (
	PhasePending             KubernetesUpgradePhase = "Pending"
	PhaseDiscovering         KubernetesUpgradePhase = "Discovering"
	PhasePrechecks           KubernetesUpgradePhase = "Prechecks"
	PhaseControlPlaneUpgrade KubernetesUpgradePhase = "ControlPlaneUpgrade"
	PhaseWorkersUpgrade      KubernetesUpgradePhase = "WorkersUpgrade"
	PhasePostchecks          KubernetesUpgradePhase = "Postchecks"
	PhaseComplete            KubernetesUpgradePhase = "Complete"
	PhaseFailed              KubernetesUpgradePhase = "Failed"
)

// KubernetesUpgradeStatus defines the observed state of KubernetesUpgrade.
type KubernetesUpgradeStatus struct {
	// conditions represent the current state of the KubernetesUpgrade resource.
	// Ready is True once the upgrade is Complete. Reconciling is True while
	// it goes on by itself, and Stalled while it cannot without a person:
	// once it failed, or while it waits for someone to act.
	// +kubebuilder:validation:MaxItems=32
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// phase is where the upgrade is in its state machine. Conditions carry
	// the detail; phase is the one-word summary shown by kubectl get.
	// +optional
	Phase KubernetesUpgradePhase `json:"phase,omitempty"`
	// phaseTransitionTime is when phase last changed.
	// +optional
	PhaseTransitionTime *metav1.Time `json:"phaseTransitionTime,omitempty"`
	// observedGeneration is the spec generation the controller last acted
	// on. It matches metadata.generation once an edit has been taken in.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// startingVersion is captured once, at first reconcile, as the baseline for stepPlan.
	// +optional
	StartingVersion string `json:"startingVersion,omitempty"`

	// stepPlan is the computed sequence of single-minor-version hops needed to
	// reach targetVersion, persisted for idempotency/resumability. It has
	// at most upgrade.MaxMinorHops steps.
	// +kubebuilder:validation:MaxItems=5
	// +listType=atomic
	// +optional
	StepPlan []UpgradeStep `json:"stepPlan,omitempty"`
	// currentStepIndex is the index in stepPlan of the hop in progress.
	// +optional
	CurrentStepIndex int32 `json:"currentStepIndex,omitempty"`

	// controlPlane summarizes the control-plane group during this hop.
	// +optional
	ControlPlane ControlPlaneUpgradeStatus `json:"controlPlane,omitempty"`
	// discoveredGroups lists the node groups found in this hop, one per
	// NodeGroupUpgrade child, with each child's phase. An upgrade fails at
	// discovery with more than MaxNodeGroups groups.
	// +kubebuilder:validation:MaxItems=256
	// +listType=map
	// +listMapKey=name
	// +optional
	DiscoveredGroups []DiscoveredGroupStatus `json:"discoveredGroups,omitempty"`

	// excludedNodes counts, by reason, the nodes in scope that no group
	// holds because the operator cannot upgrade them: a node that does not
	// run Linux, where the executor's Jobs cannot run, a virtual kubelet,
	// which has no host, and an EKS Fargate node, which AWS replaces. They
	// keep their version. The upgrade fails at discovery when its target
	// would leave one, or any other worker it leaves out, further behind
	// the control plane than a kubelet may be.
	// +kubebuilder:validation:MaxItems=3
	// +listType=map
	// +listMapKey=reason
	// +optional
	ExcludedNodes []ExcludedNodes `json:"excludedNodes,omitempty"`

	// etcdSnapshots lists the etcd snapshots taken before each hop upgraded
	// the control plane, one per control-plane node, to restore from if an
	// upgrade goes wrong. It keeps the latest MaxEtcdSnapshots; the files
	// of older ones stay on the nodes.
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	// +optional
	EtcdSnapshots []EtcdSnapshot `json:"etcdSnapshots,omitempty"`

	// message explains the current phase in a sentence, including why the
	// upgrade failed or paused.
	// +optional
	Message string `json:"message,omitempty"`
}

// UpgradeStep is one single-minor-version hop in the overall upgrade.
type UpgradeStep struct {
	// fromVersion is the version the cluster is on when this hop starts.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +required
	FromVersion string `json:"fromVersion,omitempty"`
	// toVersion is the version this hop upgrades to.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +required
	ToVersion string `json:"toVersion,omitempty"`
	// completedAt is when every group reached toVersion.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
}

// ControlPlaneUpgradeStatus summarizes control-plane node progress.
type ControlPlaneUpgradeStatus struct {
	// totalNodes is the number of control-plane nodes.
	// +optional
	TotalNodes int32 `json:"totalNodes,omitempty"`
	// upgradedNodes is how many of them finished the current pass.
	// +optional
	UpgradedNodes int32 `json:"upgradedNodes,omitempty"`
	// currentNode is the control-plane node being upgraded, if any.
	// +optional
	CurrentNode string `json:"currentNode,omitempty"`
	// version is the version the control plane is being upgraded to.
	// +optional
	Version string `json:"version,omitempty"`
}

// DiscoveredGroupStatus is a rollup of one discovered NodeGroupUpgrade child.
type DiscoveredGroupStatus struct {
	// name is the group name discovery produced; groupOverrides match on it.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Name string `json:"name,omitempty"`
	// provider is the provider the group's nodes were classified as.
	// +required
	Provider ProviderType `json:"provider,omitempty"`
	// strategy is how the group's nodes are upgraded.
	// +required
	Strategy NodeGroupStrategy `json:"strategy,omitempty"`
	// role says whether the group holds control-plane or worker nodes.
	// +required
	Role NodeGroupRole `json:"role,omitempty"`
	// phase mirrors the child NodeGroupUpgrade's status.phase.
	// +optional
	Phase string `json:"phase,omitempty"`
	// nodeCount is the number of nodes in the group.
	// +optional
	NodeCount int32 `json:"nodeCount,omitempty"`
	// childRefName is the name of the group's NodeGroupUpgrade.
	// +optional
	ChildRefName string `json:"childRefName,omitempty"`
	// heuristic is true when this group's provider classification is a
	// best-effort guess rather than a confident signal (e.g. a node with an
	// AWS providerID but no EKS node-group label could be a self-managed
	// ASG or a manually kubeadm-joined instance on AWS hardware). Review
	// groups with heuristic=true and consider the
	// upgrade.ningendo7.github.io/provider-override annotation if the
	// guessed provider is wrong for your environment.
	// +optional
	Heuristic bool `json:"heuristic,omitempty"`
}

// MaintenanceWindow is when an upgrade may start batches of nodes.
type MaintenanceWindow struct {
	// timeZone is the IANA time zone the windows' days and start times are
	// in, such as Europe/Berlin. Defaults to UTC.
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9_+/-]+$`
	// +optional
	TimeZone string `json:"timeZone,omitempty"`

	// windows are the spans of time in which a batch may start.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	// +listType=atomic
	// +required
	Windows []TimeWindow `json:"windows,omitempty"`
}

// Weekday is a day of the week.
// +kubebuilder:validation:Enum=Mon;Tue;Wed;Thu;Fri;Sat;Sun
type Weekday string

// TimeWindow is a span of time that opens on some days of the week.
type TimeWindow struct {
	// days are the days of the week the window opens on.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=7
	// +listType=set
	// +required
	Days []Weekday `json:"days,omitempty"`

	// start is when the window opens, as HH:MM on a 24-hour clock.
	// +kubebuilder:validation:MinLength=5
	// +kubebuilder:validation:MaxLength=5
	// +kubebuilder:validation:Pattern=`^([01][0-9]|2[0-3]):[0-5][0-9]$`
	// +required
	Start string `json:"start,omitempty"`

	// durationMinutes is how long the window stays open, up to a week
	// (10080). A window may run past midnight.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10080
	// +required
	DurationMinutes int32 `json:"durationMinutes,omitempty"`
}

// ExclusionReason says why discovery leaves a node out of every group.
// +kubebuilder:validation:Enum=NotLinux;VirtualKubelet;Fargate
type ExclusionReason string

const (
	// ExclusionNotLinux is a node whose kubernetes.io/os label, or the
	// operating system its kubelet reports, is not linux.
	ExclusionNotLinux ExclusionReason = "NotLinux"
	// ExclusionVirtualKubelet is a virtual kubelet, labelled
	// type=virtual-kubelet or tainted virtual-kubelet.io/provider.
	ExclusionVirtualKubelet ExclusionReason = "VirtualKubelet"
	// ExclusionFargate is an EKS Fargate node, labelled
	// eks.amazonaws.com/compute-type=fargate.
	ExclusionFargate ExclusionReason = "Fargate"
)

// ExcludedNodes counts the nodes discovery left out for one reason.
type ExcludedNodes struct {
	// reason is why the nodes are left out.
	// +required
	Reason ExclusionReason `json:"reason,omitempty"`
	// nodeCount is how many nodes are left out for this reason.
	// +optional
	NodeCount int32 `json:"nodeCount,omitempty"`
	// nodes names the first of them, by name, up to 10.
	// +kubebuilder:validation:MaxItems=10
	// +listType=atomic
	// +optional
	Nodes []string `json:"nodes,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=ku
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="From",type=string,JSONPath=`.status.startingVersion`
// +kubebuilder:printcolumn:name="Target",type=string,JSONPath=`.spec.targetVersion`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:printcolumn:name="Message",type=string,JSONPath=`.status.message`,priority=1
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 63",message="name must be no more than 63 characters: it is the value of a label on the upgrade's NodeGroupUpgrades"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.phase) || oldSelf.status.phase == 'Pending' || ((has(self.spec.groupOverrides) ? self.spec.groupOverrides.filter(o, has(o.strategy)).map(o, o.groupName) : []) == (has(oldSelf.spec.groupOverrides) ? oldSelf.spec.groupOverrides.filter(o, has(o.strategy)).map(o, o.groupName) : []) && (has(self.spec.groupOverrides) ? self.spec.groupOverrides.filter(o, has(o.strategy)).map(o, o.strategy) : []) == (has(oldSelf.spec.groupOverrides) ? oldSelf.spec.groupOverrides.filter(o, has(o.strategy)).map(o, o.strategy) : []))",message="groupOverrides[].strategy cannot change once the upgrade has started: it would change how groups already part way through are upgraded"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.phase) || oldSelf.status.phase == 'Pending' || ((has(self.spec.groupOverrides) ? self.spec.groupOverrides.filter(o, has(o.skip) && o.skip).map(o, o.groupName) : []) == (has(oldSelf.spec.groupOverrides) ? oldSelf.spec.groupOverrides.filter(o, has(o.skip) && o.skip).map(o, o.groupName) : []))",message="groupOverrides[].skip cannot change once the upgrade has started: delete the upgrade and create it again with the group skipped"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.phase) || oldSelf.status.phase == 'Pending' || ((has(self.spec.safety) && has(self.spec.safety.skipEtcdSnapshot) && self.spec.safety.skipEtcdSnapshot) == (has(oldSelf.spec.safety) && has(oldSelf.spec.safety.skipEtcdSnapshot) && oldSelf.spec.safety.skipEtcdSnapshot))",message="safety.skipEtcdSnapshot cannot change once the upgrade has started"

// KubernetesUpgrade is the Schema for the kubernetesupgrades API
type KubernetesUpgrade struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of KubernetesUpgrade
	// +required
	Spec KubernetesUpgradeSpec `json:"spec,omitzero"`

	// status defines the observed state of KubernetesUpgrade
	// +optional
	Status KubernetesUpgradeStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// KubernetesUpgradeList contains a list of KubernetesUpgrade
type KubernetesUpgradeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []KubernetesUpgrade `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &KubernetesUpgrade{}, &KubernetesUpgradeList{})
		return nil
	})
}
