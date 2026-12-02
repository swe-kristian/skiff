// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package controller_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/testkit"
)

func TestRollingUpdateBounds(t *testing.T) {
	sys := testkit.Start(t)
	sys.CreateNode("node-a", 8000, 16000, "zone-a")
	sys.CreateNode("node-b", 8000, 16000, "zone-b")
	sys.RunFakeAgentDelay("node-a", 120*time.Millisecond)
	sys.RunFakeAgentDelay("node-b", 120*time.Millisecond)

	d := testkit.DeploymentWorkload("web", "sleep 30", 4)
	d.Spec.Strategy = api.DeploymentStrategy{Type: "RollingUpdate", RollingUpdate: &api.RollingUpdateStrategy{
		MaxUnavailable: api.Int(1), MaxSurge: api.Int(1),
	}}
	sys.CreateDeployment(d)
	sys.WaitForDeployment("web", testkit.DeploymentComplete, 10*time.Second)

	// Trigger a rollout to a new revision.
	raw, err := sys.Store.Get(context.Background(), api.KindDeployment, "web")
	if err != nil {
		t.Fatal(err)
	}
	var dep api.Deployment
	json.Unmarshal(raw, &dep)
	dep.Spec.Template.Spec.Command = []string{"/bin/sh", "-c", "sleep 60"}
	dep.Status = api.DeploymentStatus{}
	upd, _ := json.Marshal(dep)
	if _, err := sys.Store.Update(context.Background(), api.KindDeployment, "web", upd); err != nil {
		t.Fatal(err)
	}

	sys.WaitForDeployment("web", func(d *api.Deployment) bool { return d.Status.CurrentRevision == 2 }, 5*time.Second)
	deadline := time.Now().Add(15 * time.Second)
	maxTotal := int32(0)
	minAvail := int32(1 << 30)
	sampled := 0
	for time.Now().Before(deadline) {
		dep, ok := sys.Deployments.Get("web")
		if !ok {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		total := dep.Status.Replicas
		if total > maxTotal {
			maxTotal = total
		}
		if dep.Status.AvailableReplicas < minAvail {
			minAvail = dep.Status.AvailableReplicas
		}
		sampled++
		if testkit.DeploymentComplete(dep) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if maxTotal > 4+1 {
		t.Fatalf("maxSurge violated: saw %d total workloads, limit %d", maxTotal, 5)
	}
	if minAvail < 4-1 {
		t.Fatalf("maxUnavailable violated: availability dropped to %d", minAvail)
	}
	final := sys.WaitForDeployment("web", testkit.DeploymentComplete, 5*time.Second)
	if final.Status.CurrentRevision != 2 {
		t.Fatalf("expected revision 2, got %d", final.Status.CurrentRevision)
	}
}

func TestRollbackAndPause(t *testing.T) {
	sys := testkit.Start(t)
	sys.CreateNode("node-a", 8000, 16000, "zone-a")
	sys.RunFakeAgent("node-a")
	d := testkit.DeploymentWorkload("api", "sleep 30", 2)
	sys.CreateDeployment(d)
	sys.WaitForDeployment("api", testkit.DeploymentComplete, 10*time.Second)

	// Revision 2.
	raw, _ := sys.Store.Get(context.Background(), api.KindDeployment, "api")
	var dep api.Deployment
	json.Unmarshal(raw, &dep)
	rev1Template := dep.Status.History[0].Template
	dep.Spec.Template.Spec.Command = []string{"/bin/sh", "-c", "sleep 60"}
	dep.Status = api.DeploymentStatus{}
	upd, _ := json.Marshal(dep)
	sys.Store.Update(context.Background(), api.KindDeployment, "api", upd)
	sys.WaitForDeployment("api", func(d *api.Deployment) bool {
		return d.Status.CurrentRevision == 2 && testkit.DeploymentComplete(d)
	}, 10*time.Second)

	if err := sys.Client.Rollback(context.Background(), "api", 1, nil); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	rolled := sys.WaitForDeployment("api", func(d *api.Deployment) bool {
		return d.Status.CurrentRevision == 3 && testkit.DeploymentComplete(d)
	}, 10*time.Second)
	if len(rolled.Spec.Template.Spec.Command) != 3 || rolled.Spec.Template.Spec.Command[2] != "sleep 30" {
		t.Fatalf("rollback restored the wrong template: %v", rolled.Spec.Template.Spec.Command)
	}
	_ = rev1Template

	// Pause, change the template, and verify no new workloads appear.
	var patched json.RawMessage
	if err := sys.Client.Patch(context.Background(), "deployments", "api", map[string]any{"spec": map[string]any{"paused": true}}, &patched); err != nil {
		t.Fatal(err)
	}
	raw, _ = sys.Store.Get(context.Background(), api.KindDeployment, "api")
	json.Unmarshal(raw, &dep)
	dep.Spec.Template.Spec.Command = []string{"/bin/sh", "-c", "sleep 90"}
	upd, _ = json.Marshal(dep)
	if _, err := sys.Store.Update(context.Background(), api.KindDeployment, "api", upd); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	for _, w := range sys.WorkloadsOf("api") {
		if w.Status.Phase == api.PhasePending {
			t.Fatal("paused deployment must not create new workloads")
		}
	}
	if err := sys.Client.Patch(context.Background(), "deployments", "api", map[string]any{"spec": map[string]any{"paused": false}}, &patched); err != nil {
		t.Fatal(err)
	}
	sys.WaitForDeployment("api", testkit.DeploymentComplete, 10*time.Second)
}

func TestReconciliationReplacesDeletedWorkload(t *testing.T) {
	sys := testkit.Start(t)
	sys.CreateNode("node-a", 8000, 16000, "zone-a")
	sys.RunFakeAgent("node-a")
	sys.CreateDeployment(testkit.DeploymentWorkload("web", "sleep 30", 3))
	sys.WaitForDeployment("web", testkit.DeploymentComplete, 10*time.Second)
	victim := sys.WorkloadsOf("web")[0]
	if _, err := sys.Store.Delete(context.Background(), api.KindWorkload, victim.Metadata.Name); err != nil {
		t.Fatal(err)
	}
	sys.WaitForDeployment("web", testkit.DeploymentComplete, 10*time.Second)
	if got := len(sys.WorkloadsOf("web")); got != 3 {
		t.Fatalf("expected 3 workloads after replacement, got %d", got)
	}
}

func TestRevisionHistoryLimit(t *testing.T) {
	sys := testkit.Start(t)
	sys.CreateNode("node-a", 8000, 16000, "zone-a")
	sys.RunFakeAgent("node-a")
	d := testkit.DeploymentWorkload("srv", "sleep 30", 1)
	d.Spec.RevisionHistoryLimit = 2
	sys.CreateDeployment(d)
	for i := 0; i < 4; i++ {
		sys.WaitForDeployment("srv", testkit.DeploymentComplete, 10*time.Second)
		raw, _ := sys.Store.Get(context.Background(), api.KindDeployment, "srv")
		var dep api.Deployment
		json.Unmarshal(raw, &dep)
		dep.Spec.Template.Spec.Command = []string{"/bin/sh", "-c", "sleep 3" + string(rune('0'+i))}
		dep.Status = api.DeploymentStatus{}
		upd, _ := json.Marshal(dep)
		if _, err := sys.Store.Update(context.Background(), api.KindDeployment, "srv", upd); err != nil {
			t.Fatal(err)
		}
		time.Sleep(150 * time.Millisecond)
	}
	sys.WaitForDeployment("srv", testkit.DeploymentComplete, 10*time.Second)
	final := sys.WaitForDeployment("srv", func(d *api.Deployment) bool { return len(d.Status.History) <= 2 }, 5*time.Second)
	if len(final.Status.History) != 2 {
		t.Fatalf("history must be trimmed to 2, got %d", len(final.Status.History))
	}
}

func TestNodeFailureEvictsWorkloads(t *testing.T) {
	sys := testkit.StartWithConfig(t, 10*time.Second, "LeastAllocated")
	sys.CreateNode("node-a", 4000, 8000, "zone-a")
	sys.CreateNode("node-b", 4000, 8000, "zone-b")
	sys.RunFakeAgent("node-a")
	sys.RunFakeAgent("node-b")
	w := testkit.Workload("wl-fail", 100, 64)
	sys.CreateWorkload(w)
	got := sys.WaitForWorkload("wl-fail", testkit.Running, 5*time.Second)
	node := got.Spec.NodeName

	// Stop heartbeats on the node and wait for the grace period to pass.
	raw, err := sys.Store.Get(context.Background(), api.KindNode, node)
	if err != nil {
		t.Fatal(err)
	}
	var n api.Node
	json.Unmarshal(raw, &n)
	stale := time.Now().Add(-time.Hour)
	n.Status.LastHeartbeatTime = stale
	status, _ := json.Marshal(n.Status)
	if _, err := sys.Store.UpdateStatus(context.Background(), api.KindNode, node, status, n.Metadata.ResourceVersion); err != nil {
		t.Fatal(err)
	}
	sys.WaitForWorkload("wl-fail", func(w *api.Workload) bool {
		return w.Spec.NodeName != "" && w.Spec.NodeName != node && w.Status.Phase == api.PhaseRunning
	}, 10*time.Second)
}
