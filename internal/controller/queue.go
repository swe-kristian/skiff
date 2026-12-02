// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"container/heap"
	"context"
	"sync"
	"time"
)

// RateLimiter computes the delay before a failed key may be retried.
type RateLimiter interface {
	When(key string) time.Duration
	Forget(key string)
	NumRequeues(key string) int
}

// ItemExponentialFailureLimiter backs off per key from base up to max.
type ItemExponentialFailureLimiter struct {
	mu       sync.Mutex
	base     time.Duration
	max      time.Duration
	failures map[string]int
}

func NewItemExponentialFailureLimiter(base, max time.Duration) *ItemExponentialFailureLimiter {
	return &ItemExponentialFailureLimiter{base: base, max: max, failures: map[string]int{}}
}

func (l *ItemExponentialFailureLimiter) When(key string) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.failures[key]++
	f := l.failures[key]
	d := l.base
	for i := 1; i < f; i++ {
		d *= 2
		if d >= l.max {
			return l.max
		}
	}
	if d > l.max {
		d = l.max
	}
	return d
}

func (l *ItemExponentialFailureLimiter) Forget(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.failures, key)
}

func (l *ItemExponentialFailureLimiter) NumRequeues(key string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.failures[key]
}

type queueItem struct {
	key     string
	readyAt time.Time
	seq     uint64
}

type itemHeap []queueItem

func (h itemHeap) Len() int { return len(h) }
func (h itemHeap) Less(i, j int) bool {
	if !h[i].readyAt.Equal(h[j].readyAt) {
		return h[i].readyAt.Before(h[j].readyAt)
	}
	return h[i].seq < h[j].seq
}
func (h itemHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *itemHeap) Push(x any)   { *h = append(*h, x.(queueItem)) }
func (h *itemHeap) Pop() any     { old := *h; n := len(old); it := old[n-1]; *h = old[:n-1]; return it }

// Queue is a deduplicating work queue with delayed, rate-limited retries.
// A key added while it is being processed is remembered and re-queued when
// Done is called, so no event is lost and no key runs on two workers at once.
type Queue struct {
	mu         sync.Mutex
	h          itemHeap
	items      map[string]struct{}
	processing map[string]struct{}
	dirty      map[string]time.Time
	waiters    []chan struct{}
	seq        uint64
	closed     bool
	limiter    RateLimiter
}

func NewQueue(limiter RateLimiter) *Queue {
	return &Queue{
		items:      map[string]struct{}{},
		processing: map[string]struct{}{},
		dirty:      map[string]time.Time{},
		limiter:    limiter,
	}
}

func (q *Queue) Add(key string) { q.addAt(key, time.Time{}) }

func (q *Queue) AddAfter(key string, d time.Duration) {
	ready := time.Time{}
	if d > 0 {
		ready = time.Now().Add(d)
	}
	q.addAt(key, ready)
}

// AddRateLimited re-queues a failed key after the limiter delay.
func (q *Queue) AddRateLimited(key string) { q.AddAfter(key, q.limiter.When(key)) }

func (q *Queue) addAt(key string, ready time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	if _, busy := q.processing[key]; busy {
		q.dirty[key] = ready
		return
	}
	if _, queued := q.items[key]; queued {
		return
	}
	q.seq++
	q.items[key] = struct{}{}
	heap.Push(&q.h, queueItem{key: key, readyAt: ready, seq: q.seq})
	q.signalLocked()
}

// Done marks a key as finished processing. If it was re-added meanwhile it
// is queued again immediately.
func (q *Queue) Done(key string) {
	q.mu.Lock()
	if _, busy := q.processing[key]; busy {
		delete(q.processing, key)
		if readyAt, again := q.dirty[key]; again {
			delete(q.dirty, key)
			q.seq++
			q.items[key] = struct{}{}
			heap.Push(&q.h, queueItem{key: key, readyAt: readyAt, seq: q.seq})
			q.signalLocked()
		}
	}
	q.mu.Unlock()
}

func (q *Queue) Forget(key string) { q.limiter.Forget(key) }

func (q *Queue) NumRequeues(key string) int { return q.limiter.NumRequeues(key) }

// Get blocks until a key is ready or the context is canceled. The second
// return value is true when the queue is shut down.
func (q *Queue) Get(ctx context.Context) (string, bool) {
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return "", true
		}
		if len(q.h) > 0 && !q.h[0].readyAt.After(time.Now()) {
			it := heap.Pop(&q.h).(queueItem)
			delete(q.items, it.key)
			q.processing[it.key] = struct{}{}
			q.mu.Unlock()
			return it.key, false
		}
		ch := make(chan struct{}, 1)
		q.waiters = append(q.waiters, ch)
		delay := time.Hour
		if len(q.h) > 0 {
			delay = time.Until(q.h[0].readyAt)
			if delay < 0 {
				delay = 0
			}
		}
		q.mu.Unlock()
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			q.removeWaiter(ch)
			return "", true
		case <-ch:
		case <-timer.C:
		}
		timer.Stop()
		q.removeWaiter(ch)
	}
}

func (q *Queue) removeWaiter(ch chan struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, w := range q.waiters {
		if w == ch {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			return
		}
	}
}

func (q *Queue) signalLocked() {
	for _, ch := range q.waiters {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	q.signalLocked()
}

func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.h)
}
