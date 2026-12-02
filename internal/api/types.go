// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package api defines the skiff resource model: Workload, Deployment, Node,
// and Lease.
package api

import (
	"encoding/json"
	"math"
	"fmt"
	"time"
)

const (
	APIVersion = "skiff.io/v1"

	KindWorkload   = "Workload"
	KindDeployment = "Deployment"
	KindNode       = "Node"
	KindLease      = "Lease"
)

func Plural(kind string) string {
	switch kind {
	case KindWorkload:
		return "workloads"
	case KindDeployment:
		return "deployments"
	case KindNode:
		return "nodes"
	case KindLease:
		return "leases"
	}
	return ""
}

type TypeMeta struct {
	Kind       string `json:"kind"`
	APIVersion string `json:"apiVersion"`
}

type ObjectMeta struct {
	Name              string            `json:"name"`
	Labels            map[string]string `json:"labels,omitempty"`
	Annotations       map[string]string `json:"annotations,omitempty"`
	ResourceVersion   uint64            `json:"resourceVersion,omitempty"`
	UID               string            `json:"uid,omitempty"`
	Generation        int64             `json:"generation,omitempty"`
	CreationTimestamp time.Time         `json:"creationTimestamp,omitempty"`
}

type Condition struct {
	Type               string     `json:"type"`
	Status             string     `json:"status"`
	Reason             string     `json:"reason,omitempty"`
	Message            string     `json:"message,omitempty"`
	LastTransitionTime time.Time  `json:"lastTransitionTime,omitempty"`
	LastHeartbeatTime  *time.Time `json:"lastHeartbeatTime,omitempty"`
}

type ResourceList struct {
	MilliCPU int64 `json:"milliCpu"`
	MemoryMB int64 `json:"memoryMb"`
	Pods     int64 `json:"pods"`
}

func (r ResourceList) Add(o ResourceList) ResourceList {
	return ResourceList{MilliCPU: r.MilliCPU + o.MilliCPU, MemoryMB: r.MemoryMB + o.MemoryMB, Pods: r.Pods + o.Pods}
}

func (r ResourceList) FitsIn(cap ResourceList) bool {
	return r.MilliCPU <= cap.MilliCPU && r.MemoryMB <= cap.MemoryMB && r.Pods <= cap.Pods
}

type ResourceRequirements struct {
	MilliCPU int64 `json:"milliCpu"`
	MemoryMB int64 `json:"memoryMb"`
}

func (r ResourceRequirements) List() ResourceList {
	return ResourceList{MilliCPU: r.MilliCPU, MemoryMB: r.MemoryMB, Pods: 1}
}

type Probe struct {
	Exec          []string `json:"exec,omitempty"`
	PeriodSeconds int32    `json:"periodSeconds,omitempty"`
	InitialDelay  int32    `json:"initialDelaySeconds,omitempty"`
}

type NodeSelectorRequirement struct {
	Key      string   `json:"key"`
	Operator string   `json:"operator"` // In, NotIn, Exists, DoesNotExist
	Values   []string `json:"values,omitempty"`
}

type NodeSelectorTerm struct {
	MatchExpressions []NodeSelectorRequirement `json:"matchExpressions,omitempty"`
	MatchLabels      map[string]string         `json:"matchLabels,omitempty"`
}

type NodeAffinity struct {
	RequiredDuringSchedulingIgnoredDuringExecution []NodeSelectorTerm `json:"requiredDuringSchedulingIgnoredDuringExecution,omitempty"`
}

type AntiAffinityTerm struct {
	LabelSelector map[string]string `json:"labelSelector,omitempty"`
	TopologyKey   string            `json:"topologyKey"`
}

type WeightedAntiAffinityTerm struct {
	Weight           int32            `json:"weight"`
	AntiAffinityTerm AntiAffinityTerm `json:"antiAffinityTerm"`
}

type PodAntiAffinity struct {
	RequiredDuringSchedulingIgnoredDuringExecution  []AntiAffinityTerm         `json:"requiredDuringSchedulingIgnoredDuringExecution,omitempty"`
	PreferredDuringSchedulingIgnoredDuringExecution []WeightedAntiAffinityTerm `json:"preferredDuringSchedulingIgnoredDuringExecution,omitempty"`
}

type Affinity struct {
	NodeAffinity    *NodeAffinity    `json:"nodeAffinity,omitempty"`
	PodAntiAffinity *PodAntiAffinity `json:"podAntiAffinity,omitempty"`
}

type Toleration struct {
	Key      string `json:"key"`
	Operator string `json:"operator"` // Exists or Equal
	Value    string `json:"value,omitempty"`
	Effect   string `json:"effect,omitempty"` // NoSchedule, NoExecute
}

type Taint struct {
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Effect string `json:"effect"` // NoSchedule, NoExecute
}

type TopologySpreadConstraint struct {
	MaxSkew           int32             `json:"maxSkew"`
	TopologyKey       string            `json:"topologyKey"`
	LabelSelector     map[string]string `json:"labelSelector,omitempty"`
	WhenUnsatisfiable string            `json:"whenUnsatisfiable"` // DoNotSchedule or ScheduleAnyway
}

type WorkloadSpec struct {
	Runtime                       string                     `json:"runtime,omitempty"` // process (default) or wasm
	Command                       []string                   `json:"command,omitempty"`
	Args                          []string                   `json:"args,omitempty"`
	Env                           map[string]string          `json:"env,omitempty"`
	WasmModule                    string                     `json:"wasmModule,omitempty"`
	NodeName                      string                     `json:"nodeName,omitempty"`
	Priority                      int32                      `json:"priority,omitempty"`
	Resources                     ResourceRequirements       `json:"resources"`
	NodeSelector                  map[string]string          `json:"nodeSelector,omitempty"`
	Affinity                      *Affinity                  `json:"affinity,omitempty"`
	Tolerations                   []Toleration               `json:"tolerations,omitempty"`
	TopologySpreadConstraints     []TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
	ReadinessProbe                *Probe                     `json:"readinessProbe,omitempty"`
	LivenessProbe                 *Probe                     `json:"livenessProbe,omitempty"`
	TerminationGracePeriodSeconds int64                      `json:"terminationGracePeriodSeconds,omitempty"`
}

type WorkloadStatus struct {
	Phase          string      `json:"phase,omitempty"`
	NodeName       string      `json:"nodeName,omitempty"`
	Conditions     []Condition `json:"conditions,omitempty"`
	StartedAt      *time.Time  `json:"startedAt,omitempty"`
	CompletionTime *time.Time  `json:"completionTime,omitempty"`
	RestartCount   int32       `json:"restartCount,omitempty"`
	ExitCode       *int32      `json:"exitCode,omitempty"`
	Reason         string      `json:"reason,omitempty"`
	Message        string      `json:"message,omitempty"`
}

type Workload struct {
	TypeMeta
	Metadata ObjectMeta     `json:"metadata"`
	Spec     WorkloadSpec   `json:"spec"`
	Status   WorkloadStatus `json:"status,omitempty"`
}

const (
	PhasePending       = "Pending"
	PhaseScheduled     = "Scheduled"
	PhaseRunning       = "Running"
	PhaseSucceeded     = "Succeeded"
	PhaseFailed        = "Failed"
	PhaseEvicted       = "Evicted"
	ConditionReady     = "Ready"
	ConditionScheduled = "Scheduled"
)

type NodeSpec struct {
	Taints []Taint `json:"taints,omitempty"`
	Weight float64 `json:"weight,omitempty"`
}

type NodeStatus struct {
	Capacity          ResourceList      `json:"capacity"`
	Allocatable       ResourceList      `json:"allocatable"`
	Conditions        []Condition       `json:"conditions,omitempty"`
	Addresses         map[string]string `json:"addresses,omitempty"`
	LastHeartbeatTime time.Time         `json:"lastHeartbeatTime,omitempty"`
}

type Node struct {
	TypeMeta
	Metadata ObjectMeta `json:"metadata"`
	Spec     NodeSpec   `json:"spec,omitempty"`
	Status   NodeStatus `json:"status,omitempty"`
}

type TemplateMeta struct {
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

type WorkloadTemplate struct {
	Metadata TemplateMeta `json:"metadata,omitempty"`
	Spec     WorkloadSpec `json:"spec"`
}

type IntOrPercent struct {
	Type         string `json:"type"` // Int or Percent
	IntValue     int32  `json:"intValue,omitempty"`
	PercentValue int32  `json:"percentValue,omitempty"`
}

func Int(v int32) IntOrPercent     { return IntOrPercent{Type: "Int", IntValue: v} }
func Percent(v int32) IntOrPercent { return IntOrPercent{Type: "Percent", PercentValue: v} }

func (p IntOrPercent) Resolve(total int32) int32 {
	if p.Type == "Percent" {
		return int32(float64(total) * float64(p.PercentValue) / 100.0)
	}
	return p.IntValue
}

// ResolveCeil rounds percent values up, used for maxSurge so a one replica
// deployment can still surge by one.
func (p IntOrPercent) ResolveCeil(total int32) int32 {
	if p.Type == "Percent" {
		return int32(math.Ceil(float64(total) * float64(p.PercentValue) / 100.0))
	}
	return p.IntValue
}

type RollingUpdateStrategy struct {
	MaxUnavailable IntOrPercent `json:"maxUnavailable"`
	MaxSurge       IntOrPercent `json:"maxSurge"`
}

type DeploymentStrategy struct {
	Type          string                 `json:"type,omitempty"` // RollingUpdate or Recreate
	RollingUpdate *RollingUpdateStrategy `json:"rollingUpdate,omitempty"`
}

type DeploymentSpec struct {
	Replicas                int32              `json:"replicas"`
	Template                WorkloadTemplate   `json:"template"`
	Strategy                DeploymentStrategy `json:"strategy,omitempty"`
	MinReadySeconds         int32              `json:"minReadySeconds,omitempty"`
	RevisionHistoryLimit    int32              `json:"revisionHistoryLimit,omitempty"`
	Paused                  bool               `json:"paused,omitempty"`
	ProgressDeadlineSeconds int32              `json:"progressDeadlineSeconds,omitempty"`
}

type RevisionRecord struct {
	Revision  int64            `json:"revision"`
	CreatedAt time.Time        `json:"createdAt"`
	Template  WorkloadTemplate `json:"template"`
}

type DeploymentStatus struct {
	ObservedGeneration  int64            `json:"observedGeneration,omitempty"`
	Replicas            int32            `json:"replicas"`
	UpdatedReplicas     int32            `json:"updatedReplicas"`
	ReadyReplicas       int32            `json:"readyReplicas"`
	AvailableReplicas   int32            `json:"availableReplicas"`
	UnavailableReplicas int32            `json:"unavailableReplicas"`
	CurrentRevision     int64            `json:"currentRevision,omitempty"`
	Conditions          []Condition      `json:"conditions,omitempty"`
	History             []RevisionRecord `json:"history,omitempty"`
}

type Deployment struct {
	TypeMeta
	Metadata ObjectMeta       `json:"metadata"`
	Spec     DeploymentSpec   `json:"spec"`
	Status   DeploymentStatus `json:"status,omitempty"`
}

type LeaseSpec struct {
	HolderIdentity       string     `json:"holderIdentity,omitempty"`
	LeaseDurationSeconds int32      `json:"leaseDurationSeconds"`
	AcquireTime          *time.Time `json:"acquireTime,omitempty"`
	RenewTime            *time.Time `json:"renewTime,omitempty"`
	LeaseTransitions     int32      `json:"leaseTransitions,omitempty"`
}

type Lease struct {
	TypeMeta
	Metadata ObjectMeta `json:"metadata"`
	Spec     LeaseSpec  `json:"spec"`
}

type Binding struct {
	NodeName string `json:"nodeName"`
}

type RollbackRequest struct {
	Revision int64 `json:"revision"`
}

// Object is implemented by every top-level resource.
type Object interface {
	GetObjectMeta() *ObjectMeta
}

func (w *Workload) GetObjectMeta() *ObjectMeta   { return &w.Metadata }
func (d *Deployment) GetObjectMeta() *ObjectMeta { return &d.Metadata }
func (n *Node) GetObjectMeta() *ObjectMeta       { return &n.Metadata }
func (l *Lease) GetObjectMeta() *ObjectMeta      { return &l.Metadata }

func NewForKind(kind string) Object {
	switch kind {
	case KindWorkload:
		return &Workload{}
	case KindDeployment:
		return &Deployment{}
	case KindNode:
		return &Node{}
	case KindLease:
		return &Lease{}
	}
	return nil
}

// TemplateHash identifies a workload template for revision tracking.
func TemplateHash(t WorkloadTemplate) (string, error) {
	b, err := json.Marshal(t)
	if err != nil {
		return "", fmt.Errorf("marshal template: %w", err)
	}
	return fmt.Sprintf("%x", sha256Sum(b)), nil
}
