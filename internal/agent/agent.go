// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package agent implements the node agent: node registration, heartbeats,
// workload execution as processes or WASM modules, probes, logs, and exec.
package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/client"
	"github.com/swe-kristian/skiff/internal/controller"
)

type Config struct {
	NodeName  string
	Server    string
	Listen    string
	Advertise string
	Root      string
	Zone      string
	Heartbeat time.Duration
	Resync    time.Duration
}

func (c *Config) setDefaults() {
	if c.Heartbeat <= 0 {
		c.Heartbeat = 5 * time.Second
	}
	if c.Resync <= 0 {
		c.Resync = 3 * time.Second
	}
	if c.Root == "" {
		c.Root = filepath.Join(os.TempDir(), "skiff-agent")
	}
	if c.Listen == "" {
		c.Listen = "127.0.0.1:7501"
	}
	if c.Advertise == "" {
		c.Advertise = "http://" + c.Listen
	}
}

type run struct {
	runtime     Runtime
	probes      *ProbeRunner
	exitSeen    bool
	intentional bool
	restarts    int32
	wl          *api.Workload
}

type Agent struct {
	cfg     Config
	client  *client.Client
	queue   *controller.Queue
	mu      sync.Mutex
	runs    map[string]*run
	httpSrv *http.Server
}

func New(cfg Config) *Agent {
	cfg.setDefaults()
	return &Agent{
		cfg:    cfg,
		client: client.New(cfg.Server),
		queue:  controller.NewQueue(controller.NewItemExponentialFailureLimiter(20*time.Millisecond, 1*time.Second)),
		runs:   map[string]*run{},
	}
}

func (a *Agent) Client() *client.Client { return a.client }

// Run registers the node, starts the agent HTTP API, heartbeats, and the
// workload reconciliation loop. It blocks until ctx is canceled, then stops
// every workload with its grace period.
func (a *Agent) Run(ctx context.Context) error {
	if err := os.MkdirAll(a.cfg.Root, 0o755); err != nil {
		return fmt.Errorf("create root dir: %w", err)
	}
	if err := a.register(ctx); err != nil {
		return fmt.Errorf("register node: %w", err)
	}
	a.httpSrv = &http.Server{Addr: a.cfg.Listen, Handler: a.httpHandler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := a.httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("agent http server: %v", err)
		}
	}()
	go a.heartbeatLoop(ctx)
	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	go a.watchWorkloads(watchCtx)
	go a.resyncLoop(ctx)

	workers := 2
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				name, shutdown := a.queue.Get(ctx)
				if shutdown {
					return
				}
				if err := a.reconcile(ctx, name); err != nil && ctx.Err() == nil {
					a.queue.AddRateLimited(name)
				} else {
					a.queue.Forget(name)
				}
				a.queue.Done(name)
			}
		}()
	}
	<-ctx.Done()
	a.queue.Close()
	wg.Wait()
	a.stopAll()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = a.httpSrv.Shutdown(shutdownCtx)
	a.markNotReady()
	return nil
}

func detectCapacity() api.ResourceList {
	memMB := int64(2048)
	if data, err := os.ReadFile("/proc/meminfo"); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "MemTotal:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					if kb, err := strconv.ParseInt(fields[1], 10, 64); err == nil {
						memMB = kb / 1024
					}
				}
			}
		}
	}
	return api.ResourceList{MilliCPU: int64(runtime.NumCPU()) * 1000, MemoryMB: memMB, Pods: 110}
}

func (a *Agent) nodeObject(now time.Time) *api.Node {
	capacity := detectCapacity()
	labels := map[string]string{"skiff.io/node": a.cfg.NodeName}
	if a.cfg.Zone != "" {
		labels["topology.skiff.io/zone"] = a.cfg.Zone
	}
	return &api.Node{
		TypeMeta: api.TypeMeta{Kind: api.KindNode, APIVersion: api.APIVersion},
		Metadata: api.ObjectMeta{Name: a.cfg.NodeName, Labels: labels},
		Status: api.NodeStatus{
			Capacity:          capacity,
			Allocatable:       capacity,
			LastHeartbeatTime: now,
			Addresses:         map[string]string{"agent": a.cfg.Advertise},
			Conditions: []api.Condition{{
				Type: api.ConditionReady, Status: "True", Reason: "AgentStarted",
				Message: "agent is running", LastTransitionTime: now,
			}},
		},
	}
}

func (a *Agent) register(ctx context.Context) error {
	node := a.nodeObject(nowStamp())
	var created api.Node
	err := a.client.Create(ctx, "nodes", node, &created)
	if err == nil {
		return nil
	}
	if !client.IsConflict(err) {
		return err
	}
	return a.updateNodeStatus(ctx, node.Status)
}

func (a *Agent) updateNodeStatus(ctx context.Context, status api.NodeStatus) error {
	for i := 0; i < 20; i++ {
		var node api.Node
		if err := a.client.Get(ctx, "nodes", a.cfg.NodeName, &node); err != nil {
			return err
		}
		node.Status = status
		err := a.client.UpdateStatus(ctx, "nodes", a.cfg.NodeName, &node, nil)
		if client.IsConflict(err) {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		return err
	}
	return fmt.Errorf("node status update kept conflicting")
}

func (a *Agent) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(a.cfg.Heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			status := a.nodeObject(nowStamp()).Status
			var node api.Node
			if err := a.client.Get(ctx, "nodes", a.cfg.NodeName, &node); err == nil {
				status.Addresses = node.Status.Addresses
				status.Conditions = node.Status.Conditions
				status.Conditions = setReady(status.Conditions, "True", "AgentHeartbeat", "agent heartbeat")
			}
			status.LastHeartbeatTime = nowStamp()
			if err := a.updateNodeStatus(ctx, status); err != nil && ctx.Err() == nil {
				log.Printf("heartbeat failed: %v", err)
			}
		}
	}
}

func (a *Agent) markNotReady() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var node api.Node
	if err := a.client.Get(ctx, "nodes", a.cfg.NodeName, &node); err != nil {
		return
	}
	node.Status.LastHeartbeatTime = nowStamp()
	node.Status.Conditions = setReady(node.Status.Conditions, "False", "AgentStopped", "agent shut down")
	_ = a.updateNodeStatus(ctx, node.Status)
}

func setReady(conds []api.Condition, status, reason, message string) []api.Condition {
	now := nowStamp()
	for i := range conds {
		if conds[i].Type == api.ConditionReady {
			if conds[i].Status == status {
				conds[i].LastHeartbeatTime = &now
				return conds
			}
			conds[i].Status = status
			conds[i].Reason = reason
			conds[i].Message = message
			conds[i].LastTransitionTime = now
			conds[i].LastHeartbeatTime = &now
			return conds
		}
	}
	conds = append(conds, api.Condition{Type: api.ConditionReady, Status: status, Reason: reason, Message: message, LastTransitionTime: now, LastHeartbeatTime: &now})
	return conds
}

func (a *Agent) watchWorkloads(ctx context.Context) {
	for ctx.Err() == nil {
		err := a.client.ListAndWatch(ctx, "workloads", "", func(ev client.Event) error {
			var wl api.Workload
			if err := json.Unmarshal(ev.Object, &wl); err != nil {
				return nil
			}
			if wl.Spec.NodeName == a.cfg.NodeName {
				a.queue.Add(wl.Metadata.Name)
			} else if ev.Type == "DELETED" {
				a.queue.Add(wl.Metadata.Name)
			}
			return nil
		})
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			time.Sleep(200 * time.Millisecond)
		}
	}
}

func (a *Agent) resyncLoop(ctx context.Context) {
	ticker := time.NewTicker(a.cfg.Resync)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			var list struct {
				Items []json.RawMessage `json:"items"`
			}
			if err := a.client.List(ctx, "workloads", &list); err != nil {
				continue
			}
			for _, raw := range list.Items {
				var wl api.Workload
				if json.Unmarshal(raw, &wl) == nil && wl.Spec.NodeName == a.cfg.NodeName {
					a.queue.Add(wl.Metadata.Name)
				}
			}
		}
	}
}

func (a *Agent) reconcile(ctx context.Context, name string) error {
	var wl api.Workload
	if err := a.client.Get(ctx, "workloads", name, &wl); err != nil {
		if client.IsNotFound(err) {
			a.stopRun(ctx, name)
			return nil
		}
		return err
	}
	desired := wl.Spec.NodeName == a.cfg.NodeName && (wl.Status.Phase == api.PhaseScheduled || wl.Status.Phase == api.PhaseRunning)
	a.mu.Lock()
	r := a.runs[name]
	a.mu.Unlock()
	if !desired {
		if r != nil {
			a.stopRun(ctx, name)
		}
		return nil
	}
	if r == nil {
		return a.startRun(ctx, &wl, wl.Status.RestartCount)
	}
	if r.exitSeen {
		if r.intentional {
			a.removeRun(name)
			return a.startRun(ctx, &wl, r.restarts+1)
		}
		a.removeRun(name)
		return a.reportTerminal(ctx, &wl, r)
	}
	return nil
}

func (a *Agent) startRun(ctx context.Context, wl *api.Workload, restarts int32) error {
	dir := workloadDir(a.cfg.Root, wl.Metadata.Name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	var rt Runtime
	switch wl.Spec.Runtime {
	case "wasm":
		rt = newWasmRuntime(wl)
	default:
		p, err := newProcRuntime(wl, dir)
		if err != nil {
			return a.failStart(ctx, wl, err)
		}
		rt = p
	}
	if err := rt.Start(); err != nil {
		return a.failStart(ctx, wl, err)
	}
	grace := time.Duration(wl.Spec.TerminationGracePeriodSeconds) * time.Second
	if grace <= 0 {
		grace = 10 * time.Second
	}
	probes := StartProbes(wl, dir,
		func(ready bool) { a.updateReady(ctx, wl.Metadata.Name, ready) },
		func() { a.killForLiveness(wl.Metadata.Name) },
	)
	r := &run{runtime: rt, probes: probes, restarts: restarts, wl: wl}
	a.mu.Lock()
	a.runs[wl.Metadata.Name] = r
	a.mu.Unlock()
	a.reportRunning(ctx, wl, restarts)
	go func() {
		<-rt.Exited()
		a.mu.Lock()
		r.exitSeen = true
		a.mu.Unlock()
		a.queue.Add(wl.Metadata.Name)
	}()
	return nil
}

func (a *Agent) failStart(ctx context.Context, wl *api.Workload, cause error) error {
	log.Printf("workload %s failed to start: %v", wl.Metadata.Name, cause)
	return a.updateStatus(ctx, wl.Metadata.Name, func(w *api.Workload) {
		now := nowStamp()
		w.Status.Phase = api.PhaseFailed
		w.Status.Reason = "StartError"
		w.Status.Message = cause.Error()
		w.Status.CompletionTime = &now
		code := int32(127)
		w.Status.ExitCode = &code
		w.Status.Conditions = upsertCond(w.Status.Conditions, api.Condition{Type: api.ConditionReady, Status: "False", Reason: "StartError", Message: cause.Error()})
	})
}

func (a *Agent) reportRunning(ctx context.Context, wl *api.Workload, restarts int32) {
	_ = a.updateStatus(ctx, wl.Metadata.Name, func(w *api.Workload) {
		now := nowStamp()
		w.Status.Phase = api.PhaseRunning
		w.Status.NodeName = a.cfg.NodeName
		w.Status.StartedAt = &now
		w.Status.RestartCount = restarts
		w.Status.Reason = ""
		w.Status.Message = ""
		w.Status.ExitCode = nil
		w.Status.Conditions = upsertCond(w.Status.Conditions, api.Condition{Type: api.ConditionReady, Status: "True", Reason: "Started", Message: "process started"})
	})
}

func (a *Agent) reportTerminal(ctx context.Context, wl *api.Workload, r *run) error {
	code := int32(r.runtime.ExitCode())
	return a.updateStatus(ctx, wl.Metadata.Name, func(w *api.Workload) {
		now := nowStamp()
		w.Status.CompletionTime = &now
		w.Status.ExitCode = &code
		w.Status.RestartCount = r.restarts
		if code == 0 {
			w.Status.Phase = api.PhaseSucceeded
			w.Status.Reason = "Completed"
		} else {
			w.Status.Phase = api.PhaseFailed
			w.Status.Reason = "Error"
			w.Status.Message = fmt.Sprintf("process exited with code %d", code)
		}
		w.Status.Conditions = upsertCond(w.Status.Conditions, api.Condition{Type: api.ConditionReady, Status: "False", Reason: "Exited", Message: "process exited"})
	})
}

func (a *Agent) updateReady(ctx context.Context, name string, ready bool) {
	status := "False"
	reason := "ProbeFailed"
	if ready {
		status, reason = "True", "ProbeSucceeded"
	}
	_ = a.updateStatus(ctx, name, func(w *api.Workload) {
		w.Status.Conditions = upsertCond(w.Status.Conditions, api.Condition{Type: api.ConditionReady, Status: status, Reason: reason, Message: "readiness probe"})
	})
}

func (a *Agent) killForLiveness(name string) {
	a.mu.Lock()
	r := a.runs[name]
	if r != nil {
		r.intentional = true
		rt := r.runtime
		a.mu.Unlock()
		rt.Stop(2 * time.Second)
		a.queue.Add(name)
		return
	}
	a.mu.Unlock()
}

func (a *Agent) stopRun(ctx context.Context, name string) {
	a.mu.Lock()
	r := a.runs[name]
	delete(a.runs, name)
	a.mu.Unlock()
	if r == nil {
		return
	}
	r.intentional = true
	if r.probes != nil {
		r.probes.Stop()
	}
	grace := 10 * time.Second
	if r.wl != nil && r.wl.Spec.TerminationGracePeriodSeconds > 0 {
		grace = time.Duration(r.wl.Spec.TerminationGracePeriodSeconds) * time.Second
	}
	r.runtime.Stop(grace)
}

func (a *Agent) removeRun(name string) {
	a.mu.Lock()
	r := a.runs[name]
	delete(a.runs, name)
	a.mu.Unlock()
	if r != nil && r.probes != nil {
		r.probes.Stop()
	}
}

func (a *Agent) stopAll() {
	a.mu.Lock()
	names := make([]string, 0, len(a.runs))
	for name := range a.runs {
		names = append(names, name)
	}
	a.mu.Unlock()
	for _, name := range names {
		a.stopRun(context.Background(), name)
	}
}

func (a *Agent) updateStatus(ctx context.Context, name string, mutate func(*api.Workload)) error {
	for i := 0; i < 20; i++ {
		var wl api.Workload
		if err := a.client.Get(ctx, "workloads", name, &wl); err != nil {
			if client.IsNotFound(err) {
				return nil
			}
			return err
		}
		mutate(&wl)
		err := a.client.UpdateStatus(ctx, "workloads", name, &wl, nil)
		if client.IsConflict(err) {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		return err
	}
	return fmt.Errorf("workload %s status update kept conflicting", name)
}

func upsertCond(conds []api.Condition, c api.Condition) []api.Condition {
	now := nowStamp()
	c.LastTransitionTime = now
	for i := range conds {
		if conds[i].Type == c.Type {
			if conds[i].Status == c.Status {
				c.LastTransitionTime = conds[i].LastTransitionTime
			}
			conds[i] = c
			return conds
		}
	}
	return append(conds, c)
}

func nowStamp() time.Time { return time.Now().UTC().Truncate(time.Second) }
