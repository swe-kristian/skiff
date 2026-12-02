// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"context"
	"encoding/json"
	"sort"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/store"
)

// NodeInfo is the scheduler's view of one node: the node object plus the
// resources claimed by workloads currently bound to it.
type NodeInfo struct {
	Node      *api.Node
	Used      api.ResourceList
	Workloads []*api.Workload
}

func boundToNode(w *api.Workload) bool {
	return w.Spec.NodeName != "" && (w.Status.Phase == api.PhaseScheduled || w.Status.Phase == api.PhaseRunning || w.Status.Phase == api.PhasePending)
}

func nodeReady(n *api.Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == api.ConditionReady {
			return c.Status == "True"
		}
	}
	return false
}

func toleratesTaint(t api.Taint, tols []api.Toleration) bool {
	for _, t2 := range tols {
		if t2.Key != t.Key && t2.Operator != "Exists" {
			continue
		}
		if t2.Effect != "" && t2.Effect != t.Effect {
			continue
		}
		switch t2.Operator {
		case "Exists":
			return true
		case "Equal", "":
			if t2.Value == t.Value {
				return true
			}
		}
	}
	return false
}

func matchLabels(nodeLabels, sel map[string]string) bool {
	for k, v := range sel {
		if nodeLabels[k] != v {
			return false
		}
	}
	return true
}

func matchRequirement(labels map[string]string, r api.NodeSelectorRequirement) bool {
	v, has := labels[r.Key]
	switch r.Operator {
	case "In":
		if !has {
			return false
		}
		for _, cand := range r.Values {
			if cand == v {
				return true
			}
		}
		return false
	case "NotIn":
		if !has {
			return true
		}
		for _, cand := range r.Values {
			if cand == v {
				return false
			}
		}
		return true
	case "Exists":
		return has
	case "DoesNotExist":
		return !has
	}
	return false
}

func matchTerm(nodeLabels map[string]string, term api.NodeSelectorTerm) bool {
	for _, r := range term.MatchExpressions {
		if !matchRequirement(nodeLabels, r) {
			return false
		}
	}
	return matchLabels(nodeLabels, term.MatchLabels)
}

// Filter decides whether a workload fits a node. excluded names workloads
// treated as already evicted, which preemption uses to test a hypothetical
// placement.
func Filter(w *api.Workload, info *NodeInfo, all map[string]*NodeInfo, excluded map[string]bool) (bool, string) {
	return FilterWithStore(w, info, all, excluded, nil)
}

// FilterWithStore is Filter with an authoritative workload list.
func FilterWithStore(w *api.Workload, info *NodeInfo, all map[string]*NodeInfo, excluded map[string]bool, st *store.Store) (bool, string) {
	n := info.Node
	if !nodeReady(n) {
		return false, "node not ready"
	}
	for _, t := range n.Spec.Taints {
		if t.Effect == "NoSchedule" && !toleratesTaint(t, w.Spec.Tolerations) {
			return false, "untolerated taint " + t.Key
		}
	}
	if !matchLabels(n.Metadata.Labels, w.Spec.NodeSelector) {
		return false, "node selector mismatch"
	}
	if w.Spec.Affinity != nil && w.Spec.Affinity.NodeAffinity != nil {
		terms := w.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
		if len(terms) > 0 {
			ok := false
			for _, t := range terms {
				if matchTerm(n.Metadata.Labels, t) {
					ok = true
					break
				}
			}
			if !ok {
				return false, "node affinity mismatch"
			}
		}
	}
	used := api.ResourceList{}
	for _, ow := range info.Workloads {
		if excluded[ow.Metadata.Name] {
			continue
		}
		used = used.Add(ow.Spec.Resources.List())
	}
	if !(used.Add(w.Spec.Resources.List())).FitsIn(n.Status.Allocatable) {
		return false, "insufficient resources"
	}
	if w.Spec.Affinity != nil && w.Spec.Affinity.PodAntiAffinity != nil {
		for _, term := range w.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
			if antiAffinityConflict(w, term, n, all, excluded, st) {
				return false, "required anti-affinity conflict"
			}
		}
	}
	for _, c := range w.Spec.TopologySpreadConstraints {
		if c.WhenUnsatisfiable != "DoNotSchedule" {
			continue
		}
		if !spreadFits(w, c, n, all, excluded, st) {
			return false, "topology spread skew exceeded"
		}
	}
	return true, ""
}

func antiAffinityConflict(w *api.Workload, term api.AntiAffinityTerm, candidate *api.Node, all map[string]*NodeInfo, excluded map[string]bool, st *store.Store) bool {
	domain := candidate.Metadata.Labels[term.TopologyKey]
	if st != nil {
		for _, ow := range storeWorkloads(st) {
			if ow.Spec.NodeName == "" || ow.Metadata.Name == w.Metadata.Name || excluded[ow.Metadata.Name] {
				continue
			}
			info, ok := all[ow.Spec.NodeName]
			if !ok || info.Node.Metadata.Labels[term.TopologyKey] != domain {
				continue
			}
			if matchLabels(ow.Metadata.Labels, term.LabelSelector) {
				return true
			}
		}
		return false
	}
	for _, info := range all {
		if info.Node.Metadata.Labels[term.TopologyKey] != domain {
			continue
		}
		for _, ow := range info.Workloads {
			if ow.Metadata.Name == w.Metadata.Name || excluded[ow.Metadata.Name] {
				continue
			}
			if matchLabels(ow.Metadata.Labels, term.LabelSelector) {
				return true
			}
		}
	}
	return false
}

func workloadMatchesSelector(w *api.Workload, sel map[string]string) bool {
	return matchLabels(w.Metadata.Labels, sel)
}

func domainCounts(c api.TopologySpreadConstraint, all map[string]*NodeInfo, excluded map[string]bool, st *store.Store) map[string]int32 {
	counts := map[string]int32{}
	for _, info := range all {
		domain, ok := info.Node.Metadata.Labels[c.TopologyKey]
		if !ok {
			continue
		}
		counts[domain] += 0
	}
	if st != nil {
		ows := storeWorkloads(st)
		for i := range ows {
			ow := &ows[i]
			if ow.Spec.NodeName == "" || excluded[ow.Metadata.Name] {
				continue
			}
			info, ok := all[ow.Spec.NodeName]
			if !ok {
				continue
			}
			domain, ok := info.Node.Metadata.Labels[c.TopologyKey]
			if !ok || !workloadMatchesSelector(ow, c.LabelSelector) {
				continue
			}
			counts[domain]++
		}
		return counts
	}
	for _, info := range all {
		domain, ok := info.Node.Metadata.Labels[c.TopologyKey]
		if !ok {
			continue
		}
		for _, ow := range info.Workloads {
			if excluded[ow.Metadata.Name] {
				continue
			}
			if workloadMatchesSelector(ow, c.LabelSelector) {
				counts[domain]++
			}
		}
	}
	return counts
}

func skew(counts map[string]int32) int32 {
	if len(counts) == 0 {
		return 0
	}
	var minV, maxV int32
	first := true
	for _, v := range counts {
		if first || v < minV {
			minV = v
		}
		if first || v > maxV {
			maxV = v
		}
		first = false
	}
	return maxV - minV
}

func spreadFits(w *api.Workload, c api.TopologySpreadConstraint, candidate *api.Node, all map[string]*NodeInfo, excluded map[string]bool, st *store.Store) bool {
	domain, ok := candidate.Metadata.Labels[c.TopologyKey]
	if !ok {
		return false
	}
	counts := domainCounts(c, all, excluded, st)
	counts[domain]++
	return skew(counts) <= c.MaxSkew
}

// FeasibleNodes returns the nodes a workload fits, sorted by name for
// deterministic tie-breaking.
func FeasibleNodes(w *api.Workload, all map[string]*NodeInfo, excluded map[string]bool) []string {
	return feasibleNodes(w, all, excluded, nil)
}

// FeasibleNodesWithStore is FeasibleNodes with the authoritative workload list.
func FeasibleNodesWithStore(w *api.Workload, all map[string]*NodeInfo, excluded map[string]bool, st *store.Store) []string {
	return feasibleNodes(w, all, excluded, st)
}

func feasibleNodes(w *api.Workload, all map[string]*NodeInfo, excluded map[string]bool, st *store.Store) []string {
	var out []string
	for name, info := range all {
		if ok, _ := FilterWithStore(w, info, all, excluded, st); ok {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

func storeWorkloads(st *store.Store) []api.Workload {
	raws, _, err := st.List(context.Background(), api.KindWorkload)
	if err != nil {
		return nil
	}
	out := make([]api.Workload, 0, len(raws))
	for _, raw := range raws {
		var w api.Workload
		if json.Unmarshal(raw, &w) == nil {
			out = append(out, w)
		}
	}
	return out
}
