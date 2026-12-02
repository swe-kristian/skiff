// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package scheduler assigns pending workloads to nodes: filter, score,
// preempt, then bind through the store's atomic binding update.
package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/controller"
	"github.com/swe-kristian/skiff/internal/store"
)

type Stats struct {
	Scheduled     atomic.Int64
	Preemptions   atomic.Int64
	Attempts      atomic.Int64
	Unschedulable atomic.Int64
}

// StatsSnapshot is a copy of the counters safe to pass around.
type StatsSnapshot struct {
	Scheduled     int64
	Preemptions   int64
	Attempts      int64
	Unschedulable int64
}

type Scheduler struct {
	st        *store.Store
	nodes     *controller.Informer[*api.Node]
	workloads *controller.Informer[*api.Workload]
	queue     *PriorityQueue
	policy    string
	retryBase time.Duration
	retryMax  time.Duration
	backoff   map[string]int
	mu        sync.Mutex
	stats     Stats
}

func New(st *store.Store, nodes *controller.Informer[*api.Node], workloads *controller.Informer[*api.Workload], policy string) *Scheduler {
	return &Scheduler{
		st:        st,
		nodes:     nodes,
		workloads: workloads,
		queue:     NewPriorityQueue(),
		policy:    policy,
		retryBase: 5 * time.Millisecond,
		retryMax:  500 * time.Millisecond,
		backoff:   map[string]int{},
	}
}

func (s *Scheduler) Stats() StatsSnapshot {
	return StatsSnapshot{
		Scheduled:     s.stats.Scheduled.Load(),
		Preemptions:   s.stats.Preemptions.Load(),
		Attempts:      s.stats.Attempts.Load(),
		Unschedulable: s.stats.Unschedulable.Load(),
	}
}

// SetupHandlers wires informer events into the scheduling queue.
func (s *Scheduler) SetupHandlers() {
	s.workloads.AddEventHandler(func(w *api.Workload, event string) {
		switch {
		case event == controller.EventSync || event == store.EventDeleted:
			s.queue.Remove(w.Metadata.Name)
			if event == controller.EventSync {
				s.enqueueIfPending(w)
			}
		case w.Spec.NodeName == "" && schedulable(w):
			s.queue.Add(w.Metadata.Name, w.Spec.Priority, w.Metadata.CreationTimestamp)
		default:
			s.queue.Remove(w.Metadata.Name)
		}
	})
	s.nodes.AddEventHandler(func(n *api.Node, event string) {
		if event == store.EventDeleted {
			return
		}
		for _, w := range s.workloads.List() {
			s.enqueueIfPending(w)
		}
	})
}

func schedulable(w *api.Workload) bool {
	return w.Spec.NodeName == "" && (w.Status.Phase == api.PhasePending || w.Status.Phase == api.PhaseEvicted)
}

func (s *Scheduler) enqueueIfPending(w *api.Workload) {
	if schedulable(w) {
		s.queue.Add(w.Metadata.Name, w.Spec.Priority, w.Metadata.CreationTimestamp)
	}
}

// Run waits for cache sync, then drains the priority queue until ctx ends.
func (s *Scheduler) Run(ctx context.Context) error {
	for !s.nodes.HasSynced() || !s.workloads.HasSynced() {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(2 * time.Millisecond):
		}
	}
	for {
		item, shutdown := s.queue.Pop(ctx)
		if shutdown {
			return nil
		}
		if err := s.scheduleOne(ctx, item.name); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			s.requeue(item.name, item.priority, item.created)
			continue
		}
		s.clearBackoff(item.name)
	}
}

func (s *Scheduler) requeue(name string, priority int32, created time.Time) {
	s.mu.Lock()
	n := s.backoff[name]
	if n < 8 {
		n++
	}
	s.backoff[name] = n
	s.mu.Unlock()
	d := s.retryBase
	for i := 1; i < n; i++ {
		d *= 2
		if d >= s.retryMax {
			d = s.retryMax
			break
		}
	}
	s.queue.AddAfter(name, priority, created, d)
}

func (s *Scheduler) clearBackoff(name string) {
	s.mu.Lock()
	delete(s.backoff, name)
	s.mu.Unlock()
}

func (s *Scheduler) scheduleOne(ctx context.Context, name string) error {
	s.stats.Attempts.Add(1)
	raw, err := s.st.Get(ctx, api.KindWorkload, name)
	if err != nil {
		if store.IsNotFound(err) {
			return nil
		}
		return err
	}
	var wl api.Workload
	if err := json.Unmarshal(raw, &wl); err != nil {
		return fmt.Errorf("decode workload %s: %w", name, err)
	}
	if !schedulable(&wl) {
		return nil
	}
	all := s.snapshot()
	feasible := FeasibleNodesWithStore(&wl, all, nil, s.st)
	if len(feasible) == 0 {
		plan, ok := FindPreemptionPlan(&wl, all)
		if !ok {
			s.stats.Unschedulable.Add(1)
			return nil
		}
		for _, victim := range plan.Victims {
			if _, err := s.st.EvictWorkload(ctx, victim, "Preempted",
				fmt.Sprintf("evicted by higher priority workload %s", wl.Metadata.Name)); err != nil {
				return err
			}
		}
		s.stats.Preemptions.Add(int64(len(plan.Victims)))
		if _, err := s.st.Bind(ctx, name, plan.Node); err != nil {
			return err
		}
		s.stats.Scheduled.Add(1)
		return nil
	}
	scores := map[string]float64{}
	for _, node := range feasible {
		scores[node] = ScoreWorkload(&wl, all[node], all, nil, s.policy)
	}
	best := PickHighestScore(scores)
	if _, err := s.st.Bind(ctx, name, best); err != nil {
		return err
	}
	s.stats.Scheduled.Add(1)
	return nil
}

// Snapshot builds the node table from informer caches. The candidate
// workload is unbound, so it never appears in Used.
func (s *Scheduler) snapshot() map[string]*NodeInfo {
	out := map[string]*NodeInfo{}
	for _, n := range s.nodes.List() {
		out[n.Metadata.Name] = &NodeInfo{Node: n}
	}
	for _, w := range s.workloads.List() {
		info, ok := out[w.Spec.NodeName]
		if !ok || !boundToNode(w) {
			continue
		}
		info.Workloads = append(info.Workloads, w)
		info.Used = info.Used.Add(w.Spec.Resources.List())
	}
	return out
}
