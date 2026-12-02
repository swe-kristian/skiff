// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package scheduler_test

import (
	"context"
	"testing"
	"time"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/scheduler"
	"github.com/swe-kristian/skiff/internal/testkit"
)

func TestSchedulerPlacementFilters(t *testing.T) {
	sys := testkit.Start(t)
	sys.CreateNode("node-a", 1000, 1000, "zone-a")
	sys.CreateNode("node-b", 1000, 1000, "zone-b")
	sys.CreateNode("node-tainted", 1000, 1000, "zone-a")

	// Taint node-tainted; it must be filtered out.
	nodeWithTaint(t, sys, "node-tainted", api.Taint{Key: "special", Value: "true", Effect: "NoSchedule"})
	taintDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(taintDeadline) {
		if n, ok := sys.Nodes.Get("node-tainted"); ok && len(n.Spec.Taints) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// nodeSelector pins to zone-b.
	w := testkit.Workload("wl-selector", 100, 64)
	w.Spec.NodeSelector = map[string]string{"topology.skiff.io/zone": "zone-b"}
	sys.CreateWorkload(w)
	got := sys.WaitForWorkload("wl-selector", testkit.Running, 5*time.Second)
	if got.Spec.NodeName != "node-b" {
		t.Fatalf("selector workload landed on %s", got.Spec.NodeName)
	}
}

func nodeWithTaint(t *testing.T, sys *testkit.System, name string, taint api.Taint) []byte {
	t.Helper()
	raw, err := sys.Store.Get(context.Background(), api.KindNode, name)
	if err != nil {
		t.Fatal(err)
	}
	var n api.Node
	if err := jsonUnmarshal(raw, &n); err != nil {
		t.Fatal(err)
	}
	n.Spec.Taints = append(n.Spec.Taints, taint)
	upd, _ := jsonMarshal(n)
	if _, err := sys.Store.Update(context.Background(), api.KindNode, name, upd); err != nil {
		t.Fatal(err)
	}
	return upd
}

func TestSchedulerResourceFitAndTaints(t *testing.T) {
	sys := testkit.Start(t)
	sys.CreateNode("node-small", 200, 100, "")
	sys.CreateNode("node-big", 4000, 8000, "")
	w := testkit.Workload("wl-big", 1000, 64)
	sys.CreateWorkload(w)
	got := sys.WaitForWorkload("wl-big", testkit.Running, 5*time.Second)
	if got.Spec.NodeName != "node-big" {
		t.Fatalf("workload must skip the small node, got %s", got.Spec.NodeName)
	}

	sys.CreateNode("node-taint", 4000, 8000, "")
	nodeWithTaint(t, sys, "node-taint", api.Taint{Key: "gpu", Value: "yes", Effect: "NoSchedule"})
	taintDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(taintDeadline) {
		if n, ok := sys.Nodes.Get("node-taint"); ok && len(n.Spec.Taints) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	w2 := testkit.Workload("wl-tainted", 100, 64)
	sys.CreateWorkload(w2)
	got2 := sys.WaitForWorkload("wl-tainted", func(w *api.Workload) bool {
		return w.Spec.NodeName != ""
	}, 5*time.Second)
	if got2.Spec.NodeName == "node-taint" {
		t.Fatal("untolerated taint must block scheduling")
	}

	w3 := testkit.Workload("wl-tolerates", 100, 64)
	w3.Spec.NodeSelector = map[string]string{"skiff.io/node": "node-taint"}
	w3.Spec.Tolerations = []api.Toleration{{Key: "gpu", Operator: "Equal", Value: "yes", Effect: "NoSchedule"}}
	sys.CreateWorkload(w3)
	got3 := sys.WaitForWorkload("wl-tolerates", func(w *api.Workload) bool { return w.Spec.NodeName != "" }, 5*time.Second)
	if got3.Spec.NodeName != "node-taint" {
		t.Fatalf("toleration must allow the tainted node, got %s", got3.Spec.NodeName)
	}
}

func TestSchedulerAntiAffinity(t *testing.T) {
	sys := testkit.Start(t)
	sys.CreateNode("node-a", 4000, 8000, "zone-a")
	sys.CreateNode("node-b", 4000, 8000, "zone-b")
	make := func(name string) *api.Workload {
		w := testkit.Workload(name, 100, 64)
		w.Metadata.Labels = map[string]string{"app": "solo"}
		w.Spec.Affinity = &api.Affinity{PodAntiAffinity: &api.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []api.AntiAffinityTerm{{
				LabelSelector: map[string]string{"app": "solo"}, TopologyKey: "topology.skiff.io/zone",
			}},
		}}
		return w
	}
	sys.CreateWorkload(make("wl-anti-1"))
	first := sys.WaitForWorkload("wl-anti-1", testkit.Running, 5*time.Second)
	sys.CreateWorkload(make("wl-anti-2"))
	second := sys.WaitForWorkload("wl-anti-2", func(w *api.Workload) bool { return w.Spec.NodeName != "" }, 5*time.Second)
	if first.Spec.NodeName == second.Spec.NodeName {
		t.Fatalf("anti-affinity must separate workloads, both on %s", first.Spec.NodeName)
	}
}

func TestTopologySpread(t *testing.T) {
	sys := testkit.Start(t)
	sys.CreateNode("node-a", 4000, 8000, "zone-a")
	sys.CreateNode("node-b", 4000, 8000, "zone-b")
	labelDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(labelDeadline) {
		a, okA := sys.Nodes.Get("node-a")
		b, okB := sys.Nodes.Get("node-b")
		if okA && okB && a.Metadata.Labels["topology.skiff.io/zone"] == "zone-a" && b.Metadata.Labels["topology.skiff.io/zone"] == "zone-b" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i := 0; i < 4; i++ {
		w := testkit.Workload(name("wl-spread-", i), 100, 64)
		w.Metadata.Labels = map[string]string{"app": "spread"}
		w.Spec.TopologySpreadConstraints = []api.TopologySpreadConstraint{{
			MaxSkew: 1, TopologyKey: "topology.skiff.io/zone", LabelSelector: map[string]string{"app": "spread"},
			WhenUnsatisfiable: "DoNotSchedule",
		}}
		sys.CreateWorkload(w)
	}
	deadline := time.Now().Add(5 * time.Second)
	counts := map[string]int{}
	for time.Now().Before(deadline) {
		counts = map[string]int{}
		for _, w := range sys.Workloads.List() {
			if w.Spec.NodeName != "" {
				counts[w.Spec.NodeName]++
			}
		}
		if len(counts) == 2 && counts["node-a"] >= 1 && counts["node-b"] >= 1 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("spread did not balance across zones: %v", counts)
}

func TestPreemption(t *testing.T) {
	sys := testkit.Start(t)
	sys.CreateNode("node-only", 1000, 8000, "zone-a")
	low := testkit.Workload("wl-low", 900, 64)
	low.Spec.Priority = 1
	sys.CreateWorkload(low)
	sys.WaitForWorkload("wl-low", testkit.Running, 5*time.Second)

	high := testkit.Workload("wl-high", 300, 64)
	high.Spec.Priority = 10
	sys.CreateWorkload(high)
	got := sys.WaitForWorkload("wl-high", testkit.Running, 5*time.Second)
	if got.Spec.NodeName != "node-only" {
		t.Fatalf("high priority workload landed on %s", got.Spec.NodeName)
	}
	victim := sys.WaitForWorkload("wl-low", func(w *api.Workload) bool { return w.Status.Phase == api.PhaseEvicted }, 5*time.Second)
	if victim.Spec.NodeName != "" {
		t.Fatalf("victim must be unbound, still on %s", victim.Spec.NodeName)
	}
	if victim.Status.Reason != "Preempted" {
		t.Fatalf("victim reason is %s", victim.Status.Reason)
	}
}

func TestPreemptionRespectsPriorityOrdering(t *testing.T) {
	all := map[string]*scheduler.NodeInfo{}
	mk := func(name string, cpu int64) *scheduler.NodeInfo {
		n := &api.Node{Metadata: api.ObjectMeta{Name: name, Labels: map[string]string{}},
			Status: api.NodeStatus{Allocatable: api.ResourceList{MilliCPU: cpu, MemoryMB: 8000, Pods: 110},
				Conditions: []api.Condition{{Type: api.ConditionReady, Status: "True"}}}}
		return &scheduler.NodeInfo{Node: n}
	}
	all["n1"] = mk("n1", 1000)
	victim := &api.Workload{Metadata: api.ObjectMeta{Name: "victim"}, Spec: api.WorkloadSpec{Priority: 1, NodeName: "n1", Resources: api.ResourceRequirements{MilliCPU: 800, MemoryMB: 64}}, Status: api.WorkloadStatus{Phase: api.PhaseRunning}}
	all["n1"].Workloads = append(all["n1"].Workloads, victim)
	all["n1"].Used = victim.Spec.Resources.List()
	w := &api.Workload{Metadata: api.ObjectMeta{Name: "candidate"}, Spec: api.WorkloadSpec{Priority: 5, Resources: api.ResourceRequirements{MilliCPU: 300, MemoryMB: 64}}}
	plan, ok := scheduler.FindPreemptionPlan(w, all)
	if !ok {
		t.Fatal("expected a preemption plan")
	}
	if plan.Node != "n1" || len(plan.Victims) != 1 || plan.Victims[0] != "victim" {
		t.Fatalf("unexpected plan %+v", plan)
	}
	// Same-priority victims are not eligible.
	w.Spec.Priority = 1
	if _, ok := scheduler.FindPreemptionPlan(w, all); ok {
		t.Fatal("must not preempt workloads of equal priority")
	}
}

func TestScoringPolicies(t *testing.T) {
	mkNode := func(name string, usedCPU int64) *scheduler.NodeInfo {
		n := &api.Node{Metadata: api.ObjectMeta{Name: name, Labels: map[string]string{}},
			Status: api.NodeStatus{Allocatable: api.ResourceList{MilliCPU: 4000, MemoryMB: 8000, Pods: 110},
				Conditions: []api.Condition{{Type: api.ConditionReady, Status: "True"}}}}
		info := &scheduler.NodeInfo{Node: n, Used: api.ResourceList{MilliCPU: usedCPU, MemoryMB: 1000, Pods: 1}}
		ow := &api.Workload{Metadata: api.ObjectMeta{Name: "load"}, Spec: api.WorkloadSpec{NodeName: name, Resources: api.ResourceRequirements{MilliCPU: usedCPU, MemoryMB: 1000}}, Status: api.WorkloadStatus{Phase: api.PhaseRunning}}
		info.Workloads = []*api.Workload{ow}
		return info
	}
	light := mkNode("light", 200)
	loaded := mkNode("loaded", 3000)
	all := map[string]*scheduler.NodeInfo{"light": light, "loaded": loaded}
	w := &api.Workload{Metadata: api.ObjectMeta{Name: "w"}, Spec: api.WorkloadSpec{Resources: api.ResourceRequirements{MilliCPU: 100, MemoryMB: 64}}}
	least := map[string]float64{
		"light":  scheduler.ScoreWorkload(w, light, all, nil, scheduler.PolicyLeastAllocated),
		"loaded": scheduler.ScoreWorkload(w, loaded, all, nil, scheduler.PolicyLeastAllocated),
	}
	if scheduler.PickHighestScore(least) != "light" {
		t.Fatal("LeastAllocated must prefer the light node")
	}
	bin := map[string]float64{
		"light":  scheduler.ScoreWorkload(w, light, all, nil, scheduler.PolicyBinPacking),
		"loaded": scheduler.ScoreWorkload(w, loaded, all, nil, scheduler.PolicyBinPacking),
	}
	if scheduler.PickHighestScore(bin) != "loaded" {
		t.Fatal("BinPacking must prefer the loaded node")
	}
	weighted := mkNode("weighted", 3000)
	weighted.Node.Spec.Weight = 10
	w2 := map[string]float64{
		"light":    scheduler.ScoreWorkload(w, light, all, nil, scheduler.PolicyLeastAllocated),
		"weighted": scheduler.ScoreWorkload(w, weighted, all, nil, scheduler.PolicyLeastAllocated),
	}
	if scheduler.PickHighestScore(w2) != "weighted" {
		t.Fatal("node weight must scale the final score")
	}
}

func TestPriorityQueueOrdersByPriority(t *testing.T) {
	q := scheduler.NewPriorityQueue()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	now := time.Now()
	q.Add("low", 1, now)
	q.Add("high", 10, now.Add(time.Second))
	q.Add("mid", 5, now.Add(time.Second))
	item, shutdown := q.Pop(ctx)
	if shutdown || item.Name() != "high" {
		t.Fatalf("expected high first, got %q", item.Name())
	}
	item, _ = q.Pop(ctx)
	if item.Name() != "mid" {
		t.Fatalf("expected mid second, got %q", item.Name())
	}
	q.Remove("low")
	q.Add("low2", 1, now)
	item, _ = q.Pop(ctx)
	if item.Name() != "low2" {
		t.Fatalf("removed item must not be delivered, got %q", item.Name())
	}
}

func name(prefix string, i int) string { return prefix + string(rune('a'+i)) }
