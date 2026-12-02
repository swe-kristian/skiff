// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/swe-kristian/skiff/internal/api"
)

func open(t *testing.T) *Store {
	t.Helper()
	s, err := Open(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func workloadJSON(name string, cpu int64) []byte {
	w := api.Workload{
		TypeMeta: api.TypeMeta{Kind: api.KindWorkload, APIVersion: api.APIVersion},
		Metadata: api.ObjectMeta{Name: name},
		Spec:     api.WorkloadSpec{Command: []string{"sleep", "30"}, Resources: api.ResourceRequirements{MilliCPU: cpu}},
	}
	b, _ := json.Marshal(w)
	return b
}

func TestCreateGetUpdateDelete(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	created, err := s.Create(ctx, api.KindWorkload, workloadJSON("wl-a", 100))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	var w api.Workload
	if err := json.Unmarshal(created, &w); err != nil {
		t.Fatal(err)
	}
	if w.Metadata.ResourceVersion == 0 || w.Metadata.Generation != 1 {
		t.Fatalf("expected rv>0 and generation 1, got rv=%d gen=%d", w.Metadata.ResourceVersion, w.Metadata.Generation)
	}
	got, err := s.Get(ctx, api.KindWorkload, "wl-a")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if string(got) != string(created) {
		t.Fatal("stored document differs from created")
	}
	w.Spec.Resources.MilliCPU = 200
	updated, err := s.Update(ctx, api.KindWorkload, "wl-a", mustJSON(t, w))
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	var w2 api.Workload
	json.Unmarshal(updated, &w2)
	if w2.Metadata.Generation != 2 {
		t.Fatalf("spec change must bump generation, got %d", w2.Metadata.Generation)
	}
	if w2.Metadata.ResourceVersion <= w.Metadata.ResourceVersion {
		t.Fatal("update must increase resource version")
	}
	if _, err := s.Delete(ctx, api.KindWorkload, "wl-a"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := s.Get(ctx, api.KindWorkload, "wl-a"); !IsNotFound(err) {
		t.Fatalf("expected not found after delete, got %v", err)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestOptimisticConcurrency(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	created, err := s.Create(ctx, api.KindWorkload, workloadJSON("wl-cas", 100))
	if err != nil {
		t.Fatal(err)
	}
	var createdW api.Workload
	_ = json.Unmarshal(created, &createdW)
	stale := mustJSON(t, withRV(created, createdW.Metadata.ResourceVersion+1))
	if _, err := s.Update(ctx, api.KindWorkload, "wl-cas", stale); !IsConflict(err) {
		t.Fatalf("stale update must conflict, got %v", err)
	}
	if _, err := s.Create(ctx, api.KindWorkload, workloadJSON("wl-cas", 100)); !IsExists(err) {
		t.Fatalf("duplicate create must fail with exists, got %v", err)
	}
	if _, err := s.UpdateStatus(ctx, api.KindWorkload, "wl-cas", []byte(`{"phase":"Running"}`), 9999); !IsConflict(err) {
		t.Fatalf("stale status must conflict, got %v", err)
	}
}

func withRV(raw []byte, rv uint64) api.Workload {
	var w api.Workload
	_ = json.Unmarshal(raw, &w)
	w.Metadata.ResourceVersion = rv
	return w
}

func TestStatusUpdateKeepsSpec(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	created, err := s.Create(ctx, api.KindWorkload, workloadJSON("wl-status", 100))
	if err != nil {
		t.Fatal(err)
	}
	var cur api.Workload
	json.Unmarshal(created, &cur)
	stored, err := s.UpdateStatus(ctx, api.KindWorkload, "wl-status", []byte(`{"phase":"Running"}`), cur.Metadata.ResourceVersion)
	if err != nil {
		t.Fatalf("update status: %v", err)
	}
	var after api.Workload
	json.Unmarshal(stored, &after)
	if after.Spec.Resources.MilliCPU != 100 {
		t.Fatal("status update changed spec")
	}
	if after.Status.Phase != api.PhaseRunning || after.Metadata.Generation != cur.Metadata.Generation {
		t.Fatalf("status update wrong: phase=%s gen=%d", after.Status.Phase, after.Metadata.Generation)
	}
}

func TestWatchEvents(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	w := s.Watch(ctx, api.KindWorkload, 0)
	time.Sleep(10 * time.Millisecond)
	created, _ := s.Create(ctx, api.KindWorkload, workloadJSON("wl-watch", 100))
	var c api.Workload
	json.Unmarshal(created, &c)
	c.Spec.Resources.MilliCPU = 150
	s.Update(ctx, api.KindWorkload, "wl-watch", mustJSON(t, c))
	s.Delete(ctx, api.KindWorkload, "wl-watch")
	want := []string{EventAdded, EventModified, EventDeleted}
	var got []string
	deadline := time.After(2 * time.Second)
	for len(got) < len(want) {
		select {
		case ev := <-w.Events:
			if ev.Type == EventError {
				t.Fatalf("unexpected error event: %s", ev.Object)
			}
			got = append(got, ev.Type)
		case <-deadline:
			t.Fatalf("timed out waiting for events; got %v", got)
		}
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("event %d: got %s want %s", i, got[i], want[i])
		}
	}
	w.Stop()
}

func TestWatchReplayFromResourceVersion(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	created, _ := s.Create(ctx, api.KindWorkload, workloadJSON("wl-replay", 100))
	var c api.Workload
	json.Unmarshal(created, &c)
	w := s.Watch(ctx, api.KindWorkload, c.Metadata.ResourceVersion)
	c.Spec.Resources.MilliCPU = 42
	s.Update(ctx, api.KindWorkload, "wl-replay", mustJSON(t, c))
	select {
	case ev := <-w.Events:
		if ev.Type != EventModified {
			t.Fatalf("expected MODIFIED replay, got %s", ev.Type)
		}
		var wl api.Workload
		if json.Unmarshal(ev.Object, &wl) != nil || wl.Spec.Resources.MilliCPU != 42 {
			t.Fatal("replayed event has wrong object")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no replayed event")
	}
	w.Stop()
}

func TestListReturnsMaxResourceVersion(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	s.Create(ctx, api.KindNode, []byte(`{"kind":"Node","apiVersion":"skiff.io/v1","metadata":{"name":"n1"},"status":{"capacity":{"milliCpu":1000,"memoryMb":1000,"pods":10},"allocatable":{"milliCpu":1000,"memoryMb":1000,"pods":10}}}`))
	s.Create(ctx, api.KindNode, []byte(`{"kind":"Node","apiVersion":"skiff.io/v1","metadata":{"name":"n2"},"status":{"capacity":{"milliCpu":1000,"memoryMb":1000,"pods":10},"allocatable":{"milliCpu":1000,"memoryMb":1000,"pods":10}}}`))
	items, maxRV, err := s.List(ctx, api.KindNode)
	if err != nil || len(items) != 2 {
		t.Fatalf("list: %d items, err %v", len(items), err)
	}
	if maxRV == 0 {
		t.Fatal("max resource version must be non-zero")
	}
}

func TestBindAndEvict(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	if _, err := s.Create(ctx, api.KindNode, []byte(`{"kind":"Node","apiVersion":"skiff.io/v1","metadata":{"name":"node-1"},"status":{"capacity":{"milliCpu":4000,"memoryMb":8000,"pods":110},"allocatable":{"milliCpu":4000,"memoryMb":8000,"pods":110}}}`)); err != nil {
		t.Fatal(err)
	}
	created, err := s.Create(ctx, api.KindWorkload, workloadJSON("wl-bind", 100))
	if err != nil {
		t.Fatal(err)
	}
	var w api.Workload
	json.Unmarshal(created, &w)
	if _, err := s.Bind(ctx, "wl-bind", "node-1"); err != nil {
		t.Fatalf("bind: %v", err)
	}
	raw, _ := s.Get(ctx, api.KindWorkload, "wl-bind")
	json.Unmarshal(raw, &w)
	if w.Spec.NodeName != "node-1" || w.Status.Phase != api.PhaseScheduled {
		t.Fatalf("bind did not take effect: %+v", w)
	}
	if _, err := s.EvictWorkload(ctx, "wl-bind", "Test", "evicting"); err != nil {
		t.Fatalf("evict: %v", err)
	}
	raw, _ = s.Get(ctx, api.KindWorkload, "wl-bind")
	w = api.Workload{}
	json.Unmarshal(raw, &w)
	if w.Spec.NodeName != "" || w.Status.Phase != api.PhaseEvicted {
		t.Fatalf("evict did not take effect: %+v", w)
	}
}
