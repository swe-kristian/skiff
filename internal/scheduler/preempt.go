// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"sort"

	"github.com/swe-kristian/skiff/internal/api"
)

// PreemptionPlan names a node and the workloads to evict so a higher
// priority workload fits.
type PreemptionPlan struct {
	Node    string
	Victims []string
}

type victimCost struct {
	plan PreemptionPlan
	maxP int32
	sumP int64
}

// FindPreemptionPlan searches every node for the cheapest set of lower
// priority victims that makes room for the workload. Cheapest means fewest
// victims, then lowest priority victims.
func FindPreemptionPlan(w *api.Workload, all map[string]*NodeInfo) (PreemptionPlan, bool) {
	var candidates []victimCost
	for name, info := range all {
		n := info.Node
		if !nodeReady(n) {
			continue
		}
		blockedByTaint := false
		for _, t := range n.Spec.Taints {
			if t.Effect == "NoSchedule" && !toleratesTaint(t, w.Spec.Tolerations) {
				blockedByTaint = true
				break
			}
		}
		if blockedByTaint || !matchLabels(n.Metadata.Labels, w.Spec.NodeSelector) {
			continue
		}
		var eligible []*api.Workload
		for _, ow := range info.Workloads {
			if ow.Spec.Priority < w.Spec.Priority {
				eligible = append(eligible, ow)
			}
		}
		if len(eligible) == 0 {
			continue
		}
		sort.Slice(eligible, func(i, j int) bool {
			if eligible[i].Spec.Priority != eligible[j].Spec.Priority {
				return eligible[i].Spec.Priority < eligible[j].Spec.Priority
			}
			return eligible[i].Metadata.CreationTimestamp.Before(eligible[j].Metadata.CreationTimestamp)
		})
		excluded := map[string]bool{}
		var victims []string
		var maxP int32
		var sumP int64
		for _, v := range eligible {
			victims = append(victims, v.Metadata.Name)
			excluded[v.Metadata.Name] = true
			if v.Spec.Priority > maxP {
				maxP = v.Spec.Priority
			}
			sumP += int64(v.Spec.Priority)
			if ok, _ := Filter(w, info, all, excluded); ok {
				candidates = append(candidates, victimCost{
					plan: PreemptionPlan{Node: name, Victims: append([]string(nil), victims...)},
					maxP: maxP, sumP: sumP,
				})
				break
			}
		}
	}
	if len(candidates) == 0 {
		return PreemptionPlan{}, false
	}
	sort.Slice(candidates, func(i, j int) bool {
		ci, cj := candidates[i], candidates[j]
		if len(ci.plan.Victims) != len(cj.plan.Victims) {
			return len(ci.plan.Victims) < len(cj.plan.Victims)
		}
		if ci.maxP != cj.maxP {
			return ci.maxP < cj.maxP
		}
		if ci.sumP != cj.sumP {
			return ci.sumP < cj.sumP
		}
		return ci.plan.Node < cj.plan.Node
	})
	return candidates[0].plan, true
}
