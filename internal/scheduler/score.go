// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"sort"

	"github.com/swe-kristian/skiff/internal/api"
)

const (
	PolicyLeastAllocated = "LeastAllocated"
	PolicyBinPacking     = "BinPacking"
)

func resourceScore(w *api.Workload, info *NodeInfo, policy string) float64 {
	alloc := info.Node.Status.Allocatable
	if alloc.MilliCPU <= 0 || alloc.MemoryMB <= 0 {
		return 0
	}
	req := w.Spec.Resources
	cpuAfter := float64(info.Used.MilliCPU+req.MilliCPU) / float64(alloc.MilliCPU)
	memAfter := float64(info.Used.MemoryMB+req.MemoryMB) / float64(alloc.MemoryMB)
	if policy == PolicyBinPacking {
		return (cpuAfter + memAfter) / 2 * 100
	}
	return ((1 - cpuAfter) + (1 - memAfter)) / 2 * 100
}

func spreadScore(w *api.Workload, info *NodeInfo, all map[string]*NodeInfo, excluded map[string]bool) float64 {
	var total float64
	var n int
	for _, c := range w.Spec.TopologySpreadConstraints {
		if c.WhenUnsatisfiable == "DoNotSchedule" {
			continue
		}
		domain, ok := info.Node.Metadata.Labels[c.TopologyKey]
		if !ok {
			continue
		}
		counts := domainCounts(c, all, excluded, nil)
		before := skew(counts)
		counts[domain]++
		after := skew(counts)
		// Reward placements that reduce skew and penalize ones that increase it.
		score := 50.0
		if after < before {
			score = 100.0
		} else if after > before {
			score = 0.0
		}
		total += score
		n++
	}
	if n == 0 {
		return 50.0
	}
	return total / float64(n)
}

func antiAffinityPenalty(w *api.Workload, info *NodeInfo, all map[string]*NodeInfo, excluded map[string]bool) float64 {
	if w.Spec.Affinity == nil || w.Spec.Affinity.PodAntiAffinity == nil {
		return 0
	}
	var penalty float64
	for _, wt := range w.Spec.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
		if antiAffinityConflict(w, wt.AntiAffinityTerm, info.Node, all, excluded, nil) {
			penalty += float64(wt.Weight)
		}
	}
	if penalty > 100 {
		penalty = 100
	}
	return penalty
}

func nodeWeight(n *api.Node) float64 {
	if n.Spec.Weight > 0 {
		return n.Spec.Weight
	}
	return 1.0
}

// ScoreWorkload computes a 0..100+ score for placing a workload on a node.
func ScoreWorkload(w *api.Workload, info *NodeInfo, all map[string]*NodeInfo, excluded map[string]bool, policy string) float64 {
	score := resourceScore(w, info, policy)
	if len(w.Spec.TopologySpreadConstraints) > 0 {
		score = 0.7*score + 0.3*spreadScore(w, info, all, excluded)
	}
	score -= antiAffinityPenalty(w, info, all, excluded)
	if score < 0 {
		score = 0
	}
	return score * nodeWeight(info.Node)
}

// PickHighestScore breaks ties by node name.
func PickHighestScore(scores map[string]float64) string {
	names := make([]string, 0, len(scores))
	for name := range scores {
		names = append(names, name)
	}
	sort.Strings(names)
	best := ""
	var bestScore float64 = -1
	for _, name := range names {
		if scores[name] > bestScore {
			bestScore = scores[name]
			best = name
		}
	}
	return best
}
