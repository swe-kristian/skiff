// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"container/heap"
	"context"
	"sync"
	"time"
)

type pItem struct {
	name     string
	priority int32
	created  time.Time
	seq      uint64
	readyAt  time.Time
}

type pQueue []pItem

func (q pQueue) Len() int { return len(q) }
func (q pQueue) Less(i, j int) bool {
	if q[i].priority != q[j].priority {
		return q[i].priority > q[j].priority
	}
	if !q[i].created.Equal(q[j].created) {
		return q[i].created.Before(q[j].created)
	}
	return q[i].seq < q[j].seq
}
func (q pQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *pQueue) Push(x any)   { *q = append(*q, x.(pItem)) }
func (q *pQueue) Pop() any     { old := *q; n := len(old); it := old[n-1]; *q = old[:n-1]; return it }

// PriorityQueue orders pending workloads by priority, then age. Higher
// priority workloads are always attempted first, which is what makes
// preemption meaningful.
type PriorityQueue struct {
	mu      sync.Mutex
	h       pQueue
	members map[string]struct{}
	waiters []chan struct{}
	seq     uint64
	closed  bool
}

func NewPriorityQueue() *PriorityQueue {
	return &PriorityQueue{members: map[string]struct{}{}}
}

func (q *PriorityQueue) Add(name string, priority int32, created time.Time) {
	q.addDelayed(name, priority, created, time.Time{})
}

func (q *PriorityQueue) AddAfter(name string, priority int32, created time.Time, delay time.Duration) {
	q.addDelayed(name, priority, created, time.Now().Add(delay))
}

func (q *PriorityQueue) addDelayed(name string, priority int32, created, readyAt time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	if _, ok := q.members[name]; ok {
		return
	}
	q.seq++
	q.members[name] = struct{}{}
	heap.Push(&q.h, pItem{name: name, priority: priority, created: created, seq: q.seq, readyAt: readyAt})
	q.signalLocked()
}

func (q *PriorityQueue) Remove(name string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.members, name)
}

func (q *PriorityQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.members)
}

// Pop blocks until the highest priority ready workload is available.
func (q *PriorityQueue) Pop(ctx context.Context) (pItem, bool) {
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return pItem{}, true
		}
		now := time.Now()
		for len(q.h) > 0 {
			top := q.h[0]
			if _, ok := q.members[top.name]; !ok {
				heap.Pop(&q.h)
				continue
			}
			if top.readyAt.After(now) {
				break
			}
			heap.Pop(&q.h)
			delete(q.members, top.name)
			q.mu.Unlock()
			return top, false
		}
		ch := make(chan struct{}, 1)
		q.waiters = append(q.waiters, ch)
		delay := time.Hour
		if len(q.h) > 0 && q.h[0].readyAt.After(now) {
			delay = time.Until(q.h[0].readyAt)
		}
		q.mu.Unlock()
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			q.removeWaiter(ch)
			return pItem{}, true
		case <-ch:
		case <-timer.C:
		}
		timer.Stop()
		q.removeWaiter(ch)
	}
}

func (q *PriorityQueue) removeWaiter(ch chan struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, w := range q.waiters {
		if w == ch {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			return
		}
	}
}

func (q *PriorityQueue) signalLocked() {
	for _, ch := range q.waiters {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (q *PriorityQueue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	q.signalLocked()
}

func (i pItem) Name() string { return i.name }
