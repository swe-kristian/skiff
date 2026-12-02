// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"encoding/json"
	"time"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/store"
)

// NodeController watches node health. When heartbeats stop it marks the
// node NotReady and evicts its workloads so the scheduler can place them
// elsewhere. Node deletion triggers the same eviction.
type NodeController struct {
	st        *store.Store
	nodes     *Informer[*api.Node]
	workloads *Informer[*api.Workload]
	queue     *Queue
	grace     time.Duration
}

func NewNodeController(st *store.Store, nodes *Informer[*api.Node], workloads *Informer[*api.Workload], queue *Queue, grace time.Duration) *NodeController {
	return &NodeController{st: st, nodes: nodes, workloads: workloads, queue: queue, grace: grace}
}

func (c *NodeController) Setup() {
	c.nodes.AddEventHandler(func(n *api.Node, event string) {
		c.queue.Add("n/" + n.Metadata.Name)
	})
	c.workloads.AddEventHandler(func(w *api.Workload, event string) {
		if w.Spec.NodeName != "" {
			c.queue.Add("n/" + w.Spec.NodeName)
		}
	})
}

func nodeReady(n *api.Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == api.ConditionReady {
			return c.Status == "True"
		}
	}
	return false
}

func (c *NodeController) Reconcile(ctx context.Context, name string) error {
	node, ok := c.nodes.Get(name)
	if !ok {
		return c.evictAll(ctx, name, "NodeDeleted", "node "+name+" was deleted")
	}
	if !nodeReady(node) {
		return c.evictAll(ctx, name, "NodeNotReady", "node "+name+" is not ready")
	}
	last := node.Status.LastHeartbeatTime
	if !last.IsZero() && time.Since(last) > c.grace {
		if err := c.markNotReady(ctx, node); err != nil {
			return err
		}
		return c.evictAll(ctx, name, "NodeUnreachable", "node "+name+" stopped reporting heartbeats")
	}
	return nil
}

func (c *NodeController) markNotReady(ctx context.Context, node *api.Node) error {
	raw, err := c.st.Get(ctx, api.KindNode, node.Metadata.Name)
	if err != nil {
		return ignoreNotFound(err)
	}
	var fresh api.Node
	if err := json.Unmarshal(raw, &fresh); err != nil {
		return err
	}
	changed := false
	found := false
	for i := range fresh.Status.Conditions {
		if fresh.Status.Conditions[i].Type == api.ConditionReady {
			found = true
			if fresh.Status.Conditions[i].Status != "False" {
				fresh.Status.Conditions[i].Status = "False"
				fresh.Status.Conditions[i].Reason = "NodeStatusUnknown"
				fresh.Status.Conditions[i].Message = "heartbeat grace period exceeded"
				fresh.Status.Conditions[i].LastTransitionTime = time.Now().UTC().Truncate(time.Second)
				changed = true
			}
		}
	}
	if !found {
		fresh.Status.Conditions = append(fresh.Status.Conditions, api.Condition{
			Type: api.ConditionReady, Status: "False", Reason: "NodeStatusUnknown",
			Message: "heartbeat grace period exceeded", LastTransitionTime: time.Now().UTC().Truncate(time.Second),
		})
		changed = true
	}
	if !changed {
		return nil
	}
	status, err := json.Marshal(fresh.Status)
	if err != nil {
		return err
	}
	_, err = c.st.UpdateStatus(ctx, api.KindNode, fresh.Metadata.Name, status, fresh.Metadata.ResourceVersion)
	return err
}

func (c *NodeController) evictAll(ctx context.Context, node, reason, message string) error {
	for _, w := range c.workloads.List() {
		if w.Spec.NodeName != node {
			continue
		}
		if _, err := c.st.EvictWorkload(ctx, w.Metadata.Name, reason, message); err != nil && !store.IsNotFound(err) {
			return err
		}
	}
	return nil
}
