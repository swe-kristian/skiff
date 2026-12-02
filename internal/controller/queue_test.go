// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"testing"
	"time"
)

func TestQueueDeduplicatesAndRerunsDirtyKeys(t *testing.T) {
	q := NewQueue(NewItemExponentialFailureLimiter(time.Millisecond, 5*time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	q.Add("a")
	q.Add("a")
	q.Add("b")
	if got := q.Len(); got != 2 {
		t.Fatalf("queue must deduplicate, len=%d", got)
	}
	first, shutdown := q.Get(ctx)
	if shutdown || first != "a" {
		t.Fatalf("first get: %q shutdown=%v", first, shutdown)
	}
	// Re-adding a key while it is processed must mark it dirty, not queue it twice.
	q.Add("a")
	if got := q.Len(); got != 1 {
		t.Fatalf("processing key must not be queued, len=%d", got)
	}
	q.Done("a")
	second, shutdown := q.Get(ctx)
	if shutdown || second != "b" {
		t.Fatalf("second get: %q shutdown=%v", second, shutdown)
	}
	q.Done("b")
	third, shutdown := q.Get(ctx)
	if shutdown || third != "a" {
		t.Fatalf("dirty key must be requeued, got %q shutdown=%v", third, shutdown)
	}
	q.Done("a")
}

func TestQueueRateLimitedRetry(t *testing.T) {
	q := NewQueue(NewItemExponentialFailureLimiter(40*time.Millisecond, 100*time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	q.Add("k")
	key, _ := q.Get(ctx)
	if key != "k" {
		t.Fatalf("got %q", key)
	}
	q.AddRateLimited("k")
	q.Done("k")
	start := time.Now()
	key, _ = q.Get(ctx)
	if key != "k" {
		t.Fatalf("got %q", key)
	}
	if elapsed := time.Since(start); elapsed < 30*time.Millisecond {
		t.Fatalf("rate-limited retry fired too early: %v", elapsed)
	}
	if q.NumRequeues("k") != 1 {
		t.Fatalf("expected one requeue, got %d", q.NumRequeues("k"))
	}
	q.Forget("k")
	if q.NumRequeues("k") != 0 {
		t.Fatal("Forget must clear requeue count")
	}
	q.Done("k")
}

func TestQueueShutdownWakesGet(t *testing.T) {
	q := NewQueue(NewItemExponentialFailureLimiter(time.Millisecond, time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, shutdown := q.Get(ctx); !shutdown {
			t.Error("expected shutdown")
		}
	}()
	time.Sleep(20 * time.Millisecond)
	q.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close must wake blocked Get")
	}
	cancel()
}

func TestQueueContextCancelWakesGet(t *testing.T) {
	q := NewQueue(NewItemExponentialFailureLimiter(time.Millisecond, time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, shutdown := q.Get(ctx); !shutdown {
			t.Error("expected shutdown on context cancel")
		}
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("context cancel must wake blocked Get")
	}
}
