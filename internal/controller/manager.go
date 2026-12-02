// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"sync"
	"time"
)

// Reconciler brings one named object closer to its desired state. Returning
// an error re-queues the key with rate-limited backoff.
type Reconciler func(ctx context.Context, key string) error

// Manager runs informers and a pool of workers draining the work queue.
type Manager struct {
	queue     *Queue
	reconcile Reconciler
	workers   int
	informers []func(ctx context.Context)
	wg        sync.WaitGroup
}

func NewManager(reconcile Reconciler, workers int) *Manager {
	return &Manager{
		queue:     NewQueue(NewItemExponentialFailureLimiter(5*time.Millisecond, 1*time.Second)),
		reconcile: reconcile,
		workers:   workers,
	}
}

// SetRateLimiter overrides the default retry backoff, mainly for tests.
func (m *Manager) SetRateLimiter(l RateLimiter) { m.queue.limiter = l }

// SetReconciler installs the reconciliation entry point.
func (m *Manager) SetReconciler(r Reconciler) { m.reconcile = r }

func (m *Manager) Queue() *Queue { return m.queue }

func (m *Manager) Enqueue(key string) { m.queue.Add(key) }

// AddInformer registers an informer to run with the manager.
func (m *Manager) AddInformer(run func(ctx context.Context)) {
	m.informers = append(m.informers, run)
}

// Run blocks until ctx is canceled, then stops workers and waits for them.
func (m *Manager) Run(ctx context.Context) {
	for _, run := range m.informers {
		m.wg.Add(1)
		go func(run func(ctx context.Context)) {
			defer m.wg.Done()
			run(ctx)
		}(run)
	}
	for i := 0; i < m.workers; i++ {
		m.wg.Add(1)
		go m.worker(ctx)
	}
	<-ctx.Done()
	m.queue.Close()
	m.wg.Wait()
}

func (m *Manager) worker(ctx context.Context) {
	defer m.wg.Done()
	for {
		key, shutdown := m.queue.Get(ctx)
		if shutdown {
			return
		}
		err := m.reconcile(ctx, key)
		switch {
		case err != nil && ctx.Err() == nil:
			m.queue.AddRateLimited(key)
		case err != nil:
			m.queue.Done(key)
			return
		default:
			m.queue.Forget(key)
		}
		m.queue.Done(key)
	}
}
