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
	// MaxGroupNodes is the most nodes a group may have when an upgrade
	// starts. Every status write of a NodeGroupUpgrade sends the whole
	// object, which holds an entry for each node, so a larger group would
	// make each write heavy and could reach the size etcd accepts. A
	// larger pool is upgraded in parts, by upgrades whose
	// spec.scope.nodeSelector each pick some of its nodes.
	MaxGroupNodes = 1000
	// MaxGroupNodesDuringUpgrade is the most nodes a group may grow to
	// while its upgrade runs, as the cluster autoscaler adds nodes for the
	// pods a drain evicts, or a replacement brings new nodes up before the
	// old ones go. The upgrade fails past it.
	MaxGroupNodesDuringUpgrade = 1500

	// DefaultNodeReadyTimeoutSeconds and
	// DefaultControlPlaneHealthTimeoutSeconds are the timeouts a group gets
	// when its upgrade leaves them unset. The +default markers on
	// nodeReadyTimeoutSeconds and controlPlaneHealthTimeoutSeconds state the
	// same numbers, as markers take only literals.
	DefaultNodeReadyTimeoutSeconds          = 600
	DefaultControlPlaneHealthTimeoutSeconds = 900
)

// NodeGroupRole says whether this group is control-plane or worker nodes.
// +kubebuilder:validation:Enum=ControlPlane;Worker
type NodeGroupRole string

const (
	RoleControlPlane NodeGroupRole = "ControlPlane"
	RoleWorker       NodeGroupRole = "Worker"
)

// ProviderType identifies which provider adapter manages this group's nodes.
// +kubebuilder:validation:Enum=Kubeadm;AWSEKSManagedNodeGroup;AWSAutoScalingGroup;LinodeLKE;Generic
type ProviderType string

const (
	ProviderKubeadm                ProviderType = "Kubeadm"
	ProviderAWSEKSManagedNodeGroup ProviderType = "AWSEKSManagedNodeGroup"
	ProviderAWSAutoScalingGroup    ProviderType = "AWSAutoScalingGroup"
	ProviderLinodeLKE              ProviderType = "LinodeLKE"
	ProviderGeneric                ProviderType = "Generic"
)

// NodeGroupStrategy is how nodes in this group get upgraded.
// +kubebuilder:validation:Enum=InPlace;Replace
// +kubebuilder:validation:MaxLength=16
type NodeGroupStrategy string

const (
	StrategyInPlace NodeGroupStrategy = "InPlace"
	StrategyReplace NodeGroupStrategy = "Replace"
)

// NodeGroupUpgradeSpec defines the desired state of NodeGroupUpgrade
type NodeGroupUpgradeSpec struct {
	// targetVersion is always a single-minor-version hop, set by the parent KubernetesUpgrade.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +required
	TargetVersion string `json:"targetVersion,omitempty"`

	// role says whether the group holds control-plane or worker nodes.
	// +required
	Role NodeGroupRole `json:"role,omitempty"`
	// provider selects the adapter that upgrades the group's nodes.
	// +required
	Provider ProviderType `json:"provider,omitempty"`
	// strategy is how the group's nodes are upgraded: in place, or by
	// replacing each node with a new one.
	// +required
	Strategy NodeGroupStrategy `json:"strategy,omitempty"`

	// nodeSelector is how group membership is computed live, each reconcile.
	// +optional
	NodeSelector *metav1.LabelSelector `json:"nodeSelector,omitempty"`
	// nodes is a stable snapshot of member node names, used for ordering/progress tracking.
	// Discovery replaces it as a whole. An upgrade starts only with groups
	// of up to MaxGroupNodes nodes, and fails if one grows past
	// MaxGroupNodesDuringUpgrade.
	// +kubebuilder:validation:MaxItems=1500
	// +kubebuilder:validation:items:MaxLength=253
	// +listType=atomic
	// +optional
	Nodes []string `json:"nodes,omitempty"`

	// providerRef carries provider-specific identifiers. Exactly one variant
	// should be set, matching Provider.
	// +optional
	ProviderRef *ProviderRef `json:"providerRef,omitempty"`

	// batchSize is how many nodes are upgraded at once. Takes precedence
	// over maxUnavailable. Always 1 for a control-plane group.
	// +optional
	// +kubebuilder:validation:Minimum=1
	BatchSize *int32 `json:"batchSize,omitempty"`
	// maxUnavailable is how many nodes may be upgraded at once, as a count
	// or a percentage of the group, rounded down but never below one node.
	// Ignored when batchSize is set.
	// +optional
	// +kubebuilder:validation:XValidation:rule="type(self) == int ? self >= 0 : self.matches('^(100|[1-9]?[0-9])%$')",message="maxUnavailable must be a count of 0 or more, or a percentage from 0% to 100%"
	MaxUnavailable *intstr.IntOrString `json:"maxUnavailable,omitempty"`
	// drain controls how each node is drained before its kubelet is upgraded.
	// +optional
	Drain DrainPolicy `json:"drain,omitempty"`

	// nodeReadyTimeoutSeconds bounds how long a batch may take to verify
	// once its upgrade finished: nodes Ready at the target version, their
	// system pods running, and the provider's own checks. When it runs
	// out the group fails, leaving the batch cordoned for a human, rather
	// than waiting forever on a node that is not coming back healthy.
	// +optional
	// +default=600
	// +kubebuilder:validation:Minimum=1
	NodeReadyTimeoutSeconds *int32 `json:"nodeReadyTimeoutSeconds,omitempty"`

	// controlPlaneHealthTimeoutSeconds bounds how long the provider's
	// precheck (control-plane health, etcd quorum) may keep failing before
	// the next batch starts. When it runs out the group fails with the
	// precheck's reason instead of waiting forever.
	// +optional
	// +default=900
	// +kubebuilder:validation:Minimum=1
	ControlPlaneHealthTimeoutSeconds *int32 `json:"controlPlaneHealthTimeoutSeconds,omitempty"`

	// hold is set/cleared by the parent KubernetesUpgrade controller to
	// sequence control-plane-before-workers. Not normally hand-edited.
	// +optional
	Hold bool `json:"hold,omitempty"`

	// paused halts this group when true. The parent KubernetesUpgrade sets
	// it from groupOverrides[].pause, and for a group whose provider was
	// only guessed until someone confirms it.
	// +optional
	Paused bool `json:"paused,omitempty"`
}

// ProviderRef identifies the group in its provider's own API. Discovery
// fills in what the nodes' labels and providerIDs reveal, so any field may
// be empty.
// +kubebuilder:validation:XValidation:rule="(has(self.awsEKS)?1:0)+(has(self.awsASG)?1:0)+(has(self.linodeLKE)?1:0)<=1",message="only one providerRef variant may be set"
type ProviderRef struct {
	// awsEKS identifies an EKS managed node group.
	// +optional
	AWSEKS *AWSEKSNodeGroupRef `json:"awsEKS,omitempty"`
	// awsASG identifies a self-managed AWS Auto Scaling group.
	// +optional
	AWSASG *AWSAutoScalingGroupRef `json:"awsASG,omitempty"`
	// linodeLKE identifies a Linode LKE node pool.
	// +optional
	LinodeLKE *LinodeLKEPoolRef `json:"linodeLKE,omitempty"`
}

// AWSEKSNodeGroupRef identifies an EKS managed node group.
type AWSEKSNodeGroupRef struct {
	// clusterName is the EKS cluster's name.
	// +optional
	ClusterName string `json:"clusterName,omitempty"`
	// nodeGroupName is the managed node group's name.
	// +optional
	NodeGroupName string `json:"nodeGroupName,omitempty"`
	// region is the AWS region the cluster runs in.
	// +optional
	Region string `json:"region,omitempty"`
}

// AWSAutoScalingGroupRef identifies a self-managed AWS Auto Scaling group.
type AWSAutoScalingGroupRef struct {
	// asgName is the Auto Scaling group's name.
	// +optional
	ASGName string `json:"asgName,omitempty"`
	// region is the AWS region the group runs in.
	// +optional
	Region string `json:"region,omitempty"`
}

// LinodeLKEPoolRef identifies a Linode LKE node pool.
type LinodeLKEPoolRef struct {
	// clusterID is the LKE cluster's ID.
	// +optional
	ClusterID string `json:"clusterID,omitempty"`
	// poolID is the node pool's ID.
	// +optional
	PoolID string `json:"poolID,omitempty"`
}

// DrainPolicy controls how nodes in this group are cordoned/drained.
// +kubebuilder:validation:XValidation:rule="!has(self.force) || !self.force || !has(self.timeoutSeconds) || self.timeoutSeconds >= 60",message="timeoutSeconds must be at least 60 when force is true: a shorter wait deletes pods a PodDisruptionBudget protects almost at once"
type DrainPolicy struct {
	// timeoutSeconds is how long a drain may stay blocked, for example by a
	// PodDisruptionBudget, before force decides what happens next. Defaults
	// to 600. At least 60 when force is true.
	// +optional
	// +kubebuilder:validation:Minimum=1
	TimeoutSeconds *int32 `json:"timeoutSeconds,omitempty"`
	// force deletes the pods still blocking a drain after timeoutSeconds.
	// Without it the drain keeps retrying, reported by a DrainStuck
	// condition. It never deletes a pod this policy holds back (an
	// unmanaged pod, or one using emptyDir when deleteEmptyDirData is
	// false).
	// +optional
	Force bool `json:"force,omitempty"`
	// evictUnmanagedPods allows evicting pods no controller manages, which
	// deletes them for good since nothing recreates them. When false, the
	// default, they hold the drain.
	// +optional
	EvictUnmanagedPods bool `json:"evictUnmanagedPods,omitempty"`
	// gracePeriodSeconds overrides each evicted pod's termination grace period.
	// +optional
	// +kubebuilder:validation:Minimum=0
	GracePeriodSeconds *int32 `json:"gracePeriodSeconds,omitempty"`
	// ignoreDaemonSets leaves DaemonSet pods on the node; draining them is
	// pointless because their controller puts them straight back. Defaults
	// to true. A pointer, so that false survives serialization rather than
	// being dropped and defaulted back to true.
	// +optional
	// +default=true
	IgnoreDaemonSets *bool `json:"ignoreDaemonSets,omitempty"`
	// deleteEmptyDirData allows evicting pods that use emptyDir volumes,
	// whose data is lost when the pod leaves the node. Defaults to true;
	// when false, such pods block the drain.
	// +optional
	// +default=true
	DeleteEmptyDirData *bool `json:"deleteEmptyDirData,omitempty"`
}

// NodeGroupUpgradePhase is the current phase of this group's batch loop.
// +kubebuilder:validation:Enum=Pending;Draining;Upgrading;Verifying;Complete;Failed;Paused
type NodeGroupUpgradePhase string

const (
	NGPending   NodeGroupUpgradePhase = "Pending"
	NGDraining  NodeGroupUpgradePhase = "Draining"
	NGUpgrading NodeGroupUpgradePhase = "Upgrading"
	NGVerifying NodeGroupUpgradePhase = "Verifying"
	NGComplete  NodeGroupUpgradePhase = "Complete"
	NGFailed    NodeGroupUpgradePhase = "Failed"
	NGPaused    NodeGroupUpgradePhase = "Paused"
)

// UpgradeStage is the pass a control-plane group is in when its provider
// upgrades control-plane components and kubelets separately.
// +kubebuilder:validation:Enum=ControlPlaneComponents;Kubelet
type UpgradeStage string

const (
	// StageControlPlaneComponents upgrades the control-plane components
	// (API server, controller manager, scheduler, etcd) on every node,
	// leaving kubelets alone and nodes schedulable.
	StageControlPlaneComponents UpgradeStage = "ControlPlaneComponents"
	// StageKubelet then drains each node and upgrades its kubelet. It
	// starts only once every node finished the components stage: a kubelet
	// must never be newer than any API server it can reach, and a
	// control-plane kubelet usually reaches all of them through the
	// load balancer.
	StageKubelet UpgradeStage = "Kubelet"
)

// NodeGroupUpgradeStatus defines the observed state of NodeGroupUpgrade.
type NodeGroupUpgradeStatus struct {
	// conditions represent the current state of the NodeGroupUpgrade resource.
	// Ready is True once the group is Complete. Reconciling is True while
	// it goes on by itself, and Stalled while it cannot without a person:
	// once it failed, or while it waits for someone to act.
	// +kubebuilder:validation:MaxItems=32
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// phase is where the group is in its batch loop. Conditions carry the
	// detail; phase is the one-word summary shown by kubectl get.
	// +optional
	Phase NodeGroupUpgradePhase `json:"phase,omitempty"`
	// stage is set only on control-plane groups whose provider upgrades in
	// two passes (see UpgradeStage); empty means a single pass that
	// upgrades each node completely.
	// +optional
	Stage UpgradeStage `json:"stage,omitempty"`
	// observedGeneration is the spec generation the group started from.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// totalNodes is the number of nodes in the group.
	// +optional
	TotalNodes int32 `json:"totalNodes,omitempty"`
	// upgradedNodes is how many of them finished the current pass.
	// +optional
	UpgradedNodes int32 `json:"upgradedNodes,omitempty"`
	// nodeProgress tracks each node through the current pass. It holds
	// every member, and a node that left the group during its batch until
	// that batch is verified, so it can hold up to twice
	// MaxGroupNodesDuringUpgrade entries. The group controller is its only
	// writer and replaces it whole, so it is stored as one atomic value:
	// keyed by name, the API server would record an owner for each entry
	// in managedFields, about as large again as the list.
	// +kubebuilder:validation:MaxItems=3000
	// +listType=atomic
	// +optional
	NodeProgress []NodeProgress `json:"nodeProgress,omitempty"`
	// message explains the current phase in a sentence, including why the
	// group failed or paused.
	// +optional
	Message string `json:"message,omitempty"`

	// waitingSince is when the group started waiting on its current
	// precheck or batch verification; it is what the timeouts in spec are
	// measured from. Cleared when the wait ends or the group is paused.
	// +optional
	WaitingSince *metav1.Time `json:"waitingSince,omitempty"`
}

// NodeProgress tracks one node's upgrade progress within the group.
type NodeProgress struct {
	// name is the node's name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Name string `json:"name,omitempty"`
	// phase is the node's step in the current pass, such as Draining,
	// Upgrading, Upgraded, Ready or Failed. Empty means not started.
	// +optional
	Phase string `json:"phase,omitempty"`
	// fromVersion is the node's kubelet version when its pass started.
	// +optional
	FromVersion string `json:"fromVersion,omitempty"`
	// toVersion is the version the node is being upgraded to.
	// +optional
	ToVersion string `json:"toVersion,omitempty"`
	// error is why the node's upgrade failed, if it did.
	// +optional
	Error string `json:"error,omitempty"`
	// startedAt is when the node's current pass started.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// completedAt is when the node finished its current pass.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=ngu
// +kubebuilder:printcolumn:name="Role",type=string,JSONPath=`.spec.role`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Target",type=string,JSONPath=`.spec.targetVersion`
// +kubebuilder:printcolumn:name="Upgraded",type=integer,JSONPath=`.status.upgradedNodes`
// +kubebuilder:printcolumn:name="Nodes",type=integer,JSONPath=`.status.totalNodes`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:printcolumn:name="Provider",type=string,JSONPath=`.spec.provider`,priority=1
// +kubebuilder:printcolumn:name="Stage",type=string,JSONPath=`.status.stage`,priority=1
// +kubebuilder:printcolumn:name="Message",type=string,JSONPath=`.status.message`,priority=1

// NodeGroupUpgrade is the Schema for the nodegroupupgrades API.
// A KubernetesUpgrade creates and owns each one; one it does not own is
// not run, and carries the condition Orphaned.
type NodeGroupUpgrade struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of NodeGroupUpgrade
	// +required
	Spec NodeGroupUpgradeSpec `json:"spec,omitzero"`

	// status defines the observed state of NodeGroupUpgrade
	// +optional
	Status NodeGroupUpgradeStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// NodeGroupUpgradeList contains a list of NodeGroupUpgrade
type NodeGroupUpgradeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []NodeGroupUpgrade `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &NodeGroupUpgrade{}, &NodeGroupUpgradeList{})
		return nil
	})
}
