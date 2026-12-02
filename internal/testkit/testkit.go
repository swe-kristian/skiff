// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package testkit assembles a complete in-process skiff control plane for
// tests and benchmarks: store, API server, informers, controllers, and
// scheduler.
package testkit

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/apiserver"
	"github.com/swe-kristian/skiff/internal/client"
	"github.com/swe-kristian/skiff/internal/controller"
	"github.com/swe-kristian/skiff/internal/scheduler"
	"github.com/swe-kristian/skiff/internal/store"
)

type System struct {
	TB          testing.TB
	Store       *store.Store
	HTTP        string
	Client      *client.Client
	Nodes       *controller.Informer[*api.Node]
	Workloads   *controller.Informer[*api.Workload]
	Deployments *controller.Informer[*api.Deployment]
	Sched       *scheduler.Scheduler

	cancel        context.CancelFunc
	wg            sync.WaitGroup
	delayedMu     sync.Mutex
	delayedAgents map[string]bool
}

func Start(tb testing.TB) *System {
	return StartWithConfig(tb, 30*time.Second, scheduler.PolicyLeastAllocated)
}

func StartWithConfig(tb testing.TB, nodeGrace time.Duration, policy string) *System {
	ctx, cancel := context.WithCancel(context.Background())
	dir := tb.TempDir()
	st, err := store.Open(filepath.Join(dir, "skiff.db"))
	if err != nil {
		tb.Fatalf("open store: %v", err)
	}
	apiSrv := httptest.NewServer(apiserver.New(st).Handler())
	nodes := controller.NewInformer[*api.Node](st, api.KindNode, func() *api.Node { return &api.Node{} }, 200*time.Millisecond)
	workloads := controller.NewInformer[*api.Workload](st, api.KindWorkload, func() *api.Workload { return &api.Workload{} }, 100*time.Millisecond)
	deployments := controller.NewInformer[*api.Deployment](st, api.KindDeployment, func() *api.Deployment { return &api.Deployment{} }, 200*time.Millisecond)

	mgr := controller.NewManager(nil, 4)
	depCtrl := controller.NewDeploymentController(st, deployments, workloads, mgr.Queue())
	nodeCtrl := controller.NewNodeController(st, nodes, workloads, mgr.Queue(), nodeGrace)
	depCtrl.Setup()
	nodeCtrl.Setup()
	mgr.SetReconciler(func(ctx context.Context, key string) error {
		switch {
		case strings.HasPrefix(key, "d/"):
			return depCtrl.Reconcile(ctx, strings.TrimPrefix(key, "d/"))
		case strings.HasPrefix(key, "n/"):
			return nodeCtrl.Reconcile(ctx, strings.TrimPrefix(key, "n/"))
		}
		return nil
	})
	mgr.AddInformer(nodes.Run)
	mgr.AddInformer(workloads.Run)
	mgr.AddInformer(deployments.Run)

	sched := scheduler.New(st, nodes, workloads, policy)
	sched.SetupHandlers()

	sys := &System{
		TB: tb, Store: st, HTTP: apiSrv.URL, Client: client.New(apiSrv.URL),
		Nodes: nodes, Workloads: workloads, Deployments: deployments, Sched: sched, cancel: cancel,
		delayedAgents: map[string]bool{},
	}
	sys.wg.Add(3)
	go func() { defer sys.wg.Done(); mgr.Run(ctx) }()
	go func() { defer sys.wg.Done(); _ = sched.Run(ctx) }()
	go func() { defer sys.wg.Done(); sys.runFakeAgent(ctx) }()
	tb.Cleanup(func() {
		cancel()
		sys.wg.Wait()
		apiSrv.Close()
		_ = st.Close()
	})
	return sys
}

func (s *System) CreateNode(name string, milliCPU, memoryMB int64, zone string) *api.Node {
	now := time.Now().UTC().Truncate(time.Second)
	labels := map[string]string{"skiff.io/node": name}
	if zone != "" {
		labels["topology.skiff.io/zone"] = zone
	}
	n := &api.Node{
		TypeMeta: api.TypeMeta{Kind: api.KindNode, APIVersion: api.APIVersion},
		Metadata: api.ObjectMeta{Name: name, Labels: labels},
		Status: api.NodeStatus{
			Capacity:          api.ResourceList{MilliCPU: milliCPU, MemoryMB: memoryMB, Pods: 110},
			Allocatable:       api.ResourceList{MilliCPU: milliCPU, MemoryMB: memoryMB, Pods: 110},
			LastHeartbeatTime: now,
			Addresses:         map[string]string{"agent": "http://127.0.0.1:0"},
			Conditions: []api.Condition{{
				Type: api.ConditionReady, Status: "True", Reason: "TestNode",
				LastTransitionTime: now, LastHeartbeatTime: &now,
			}},
		},
	}
	s.MustCreate(api.KindNode, n)
	return n
}

func (s *System) MustCreate(kind string, obj any) {
	b, err := json.Marshal(obj)
	if err != nil {
		s.TB.Fatalf("marshal %s: %v", kind, err)
	}
	if _, err := s.Store.Create(context.Background(), kind, b); err != nil {
		s.TB.Fatalf("create %s: %v", kind, err)
	}
}

func (s *System) CreateWorkload(w *api.Workload) {
	if w.TypeMeta.Kind == "" {
		w.TypeMeta = api.TypeMeta{Kind: api.KindWorkload, APIVersion: api.APIVersion}
	}
	if w.Status.Phase == "" {
		w.Status.Phase = api.PhasePending
	}
	s.MustCreate(api.KindWorkload, w)
}

func (s *System) CreateDeployment(d *api.Deployment) {
	if d.TypeMeta.Kind == "" {
		d.TypeMeta = api.TypeMeta{Kind: api.KindDeployment, APIVersion: api.APIVersion}
	}
	s.MustCreate(api.KindDeployment, d)
}

// RunFakeAgent marks workloads Scheduled on a node as Running, simulating
// an agent without real processes. It returns a stop function.
func (s *System) RunFakeAgent(nodeName string) (stop func()) {
	return s.RunFakeAgentDelay(nodeName, 0)
}

// RunFakeAgentDelay is RunFakeAgent with a startup delay per workload.
func (s *System) RunFakeAgentDelay(nodeName string, startup time.Duration) (stop func()) {
	s.delayedMu.Lock()
	s.delayedAgents[nodeName] = true
	s.delayedMu.Unlock()
	done := make(chan struct{})
	go func() {
		<-done
	}()
	handle := func(w *api.Workload, _ string) {
		if w.Spec.NodeName != nodeName || w.Status.Phase != api.PhaseScheduled {
			return
		}
		go func(name string) {
			if startup > 0 {
				time.Sleep(startup)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			for i := 0; i < 20; i++ {
				raw, err := s.Store.Get(ctx, api.KindWorkload, name)
				if err != nil {
					return
				}
				var wl api.Workload
				if json.Unmarshal(raw, &wl) != nil || wl.Status.Phase != api.PhaseScheduled {
					return
				}
				now := time.Now().UTC().Truncate(time.Second)
				wl.Status.Phase = api.PhaseRunning
				wl.Status.StartedAt = &now
				wl.Status.Conditions = append(wl.Status.Conditions, api.Condition{
					Type: api.ConditionReady, Status: "True", Reason: "FakeAgent", LastTransitionTime: now,
				})
				status, err := json.Marshal(wl.Status)
				if err != nil {
					return
				}
				if _, err := s.Store.UpdateStatus(ctx, api.KindWorkload, name, status, wl.Metadata.ResourceVersion); err == nil {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		}(w.Metadata.Name)
	}

	// Poll the store as well as the informer. The informer can miss a status
	// update that lands between its resync intervals, and the scheduler tests
	// need the fake agent to converge deterministically.
	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				raws, _, err := s.Store.List(context.Background(), api.KindWorkload)
				if err != nil {
					continue
				}
				for _, raw := range raws {
					var wl api.Workload
					if json.Unmarshal(raw, &wl) != nil || wl.Spec.NodeName != nodeName || wl.Status.Phase != api.PhaseScheduled {
						continue
					}
					now := time.Now().UTC().Truncate(time.Second)
					wl.Status.Phase = api.PhaseRunning
					wl.Status.StartedAt = &now
					wl.Status.Conditions = append(wl.Status.Conditions, api.Condition{
						Type: api.ConditionReady, Status: "True", Reason: "FakeAgent", LastTransitionTime: now,
					})
					status, err := json.Marshal(wl.Status)
					if err != nil {
						continue
					}
					_, _ = s.Store.UpdateStatus(context.Background(), api.KindWorkload, wl.Metadata.Name, status, wl.Metadata.ResourceVersion)
				}
			}
		}
	}()
	s.Workloads.AddEventHandler(func(w *api.Workload, event string) { handle(w, event) })
	return func() { close(done) }
}

func (s *System) WaitForWorkload(name string, check func(*api.Workload) bool, timeout time.Duration) *api.Workload {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if w, ok := s.Workloads.Get(name); ok && check(w) {
			return w
		}
		time.Sleep(10 * time.Millisecond)
	}
	w, _ := s.Workloads.Get(name)
	s.TB.Fatalf("workload %s did not reach condition within %s; last state: %+v", name, timeout, w.Status)
	return nil
}

func (s *System) WaitForDeployment(name string, check func(*api.Deployment) bool, timeout time.Duration) *api.Deployment {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if d, ok := s.Deployments.Get(name); ok && check(d) {
			return d
		}
		time.Sleep(10 * time.Millisecond)
	}
	d, _ := s.Deployments.Get(name)
	s.TB.Fatalf("deployment %s did not reach condition within %s; last status: %+v", name, timeout, d.Status)
	return nil
}

func Running(w *api.Workload) bool { return w.Status.Phase == api.PhaseRunning }

func DeploymentComplete(d *api.Deployment) bool {
	if d.Status.UpdatedReplicas != d.Spec.Replicas || d.Status.AvailableReplicas != d.Spec.Replicas {
		return false
	}
	for _, c := range d.Status.Conditions {
		if c.Type == "Progressing" && c.Reason == "RolloutComplete" {
			return true
		}
	}
	return false
}

func (s *System) WorkloadsOf(deployment string) []*api.Workload {
	var out []*api.Workload
	for _, w := range s.Workloads.List() {
		if w.Metadata.Labels["skiff.io/deployment"] == deployment {
			out = append(out, w)
		}
	}
	return out
}

func DeploymentWorkload(name, command string, replicas int32) *api.Deployment {
	return &api.Deployment{
		Metadata: api.ObjectMeta{Name: name},
		Spec: api.DeploymentSpec{
			Replicas: replicas,
			Template: api.WorkloadTemplate{
				Metadata: api.TemplateMeta{Labels: map[string]string{"app": name}},
				Spec: api.WorkloadSpec{
					Command:   []string{"/bin/sh", "-c", command},
					Resources: api.ResourceRequirements{MilliCPU: 100, MemoryMB: 64},
				},
			},
			RevisionHistoryLimit:    10,
			ProgressDeadlineSeconds: 30,
		},
	}
}

func Workload(name string, milliCPU, memoryMB int64) *api.Workload {
	return &api.Workload{
		Metadata: api.ObjectMeta{Name: name, Labels: map[string]string{"app": name}},
		Spec: api.WorkloadSpec{
			Command:   []string{"/bin/sh", "-c", "sleep 30"},
			Resources: api.ResourceRequirements{MilliCPU: milliCPU, MemoryMB: memoryMB},
		},
	}
}

func (s *System) String() string { return fmt.Sprintf("system(api=%s)", s.HTTP) }

// runFakeAgent promotes every Scheduled workload to Running, simulating
// agents on all nodes. The scheduler and controller tests use it instead of
// starting a process runtime.
func (s *System) runFakeAgent(ctx context.Context) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			raws, _, err := s.Store.List(ctx, api.KindWorkload)
			if err != nil {
				continue
			}
			for _, raw := range raws {
				var wl api.Workload
				if json.Unmarshal(raw, &wl) != nil || wl.Status.Phase != api.PhaseScheduled || wl.Spec.NodeName == "" {
					continue
				}
				s.delayedMu.Lock()
				delayed := s.delayedAgents[wl.Spec.NodeName]
				s.delayedMu.Unlock()
				if delayed {
					continue
				}
				now := time.Now().UTC().Truncate(time.Second)
				wl.Status.Phase = api.PhaseRunning
				wl.Status.StartedAt = &now
				wl.Status.Conditions = append(wl.Status.Conditions, api.Condition{
					Type: api.ConditionReady, Status: "True", Reason: "FakeAgent", LastTransitionTime: now,
				})
				status, err := json.Marshal(wl.Status)
				if err != nil {
					continue
				}
				_, _ = s.Store.UpdateStatus(ctx, api.KindWorkload, wl.Metadata.Name, status, wl.Metadata.ResourceVersion)
			}
		}
	}
}
