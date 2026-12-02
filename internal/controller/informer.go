// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/store"
)

const (
	EventSync = "SYNC"
)

// Handler receives cache updates. It runs on the informer goroutine, so it
// must only enqueue work and never block.
type Handler[T api.Object] func(obj T, eventType string)

// Informer keeps a typed read cache of one kind in sync through list+watch
// and delivers events to handlers in watch order.
type Informer[T api.Object] struct {
	st       *store.Store
	kind     string
	newObj   func() T
	resync   time.Duration
	mu       sync.RWMutex
	cache    map[string]T
	handlers []Handler[T]
	synced   bool
}

func NewInformer[T api.Object](st *store.Store, kind string, newObj func() T, resync time.Duration) *Informer[T] {
	return &Informer[T]{st: st, kind: kind, newObj: newObj, resync: resync, cache: map[string]T{}}
}

func (i *Informer[T]) AddEventHandler(h Handler[T]) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.handlers = append(i.handlers, h)
}

func (i *Informer[T]) HasSynced() bool {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.synced
}

func (i *Informer[T]) Get(name string) (T, bool) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	obj, ok := i.cache[name]
	return obj, ok
}

func (i *Informer[T]) List() []T {
	i.mu.RLock()
	defer i.mu.RUnlock()
	out := make([]T, 0, len(i.cache))
	for _, v := range i.cache {
		out = append(out, v)
	}
	return out
}

func (i *Informer[T]) Run(ctx context.Context) {
	backoff := 50 * time.Millisecond
	for ctx.Err() == nil {
		if err := i.listAndWatch(ctx); err != nil && ctx.Err() == nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = minDuration(backoff*2, 2*time.Second)
			continue
		}
		backoff = 50 * time.Millisecond
	}
}

func (i *Informer[T]) listAndWatch(ctx context.Context) error {
	raw, maxRV, err := i.st.List(ctx, i.kind)
	if err != nil {
		return err
	}
	cache := make(map[string]T, len(raw))
	for _, r := range raw {
		obj, err := i.decode(r)
		if err != nil {
			continue
		}
		cache[obj.GetObjectMeta().Name] = obj
	}
	i.mu.Lock()
	i.cache = cache
	i.synced = true
	i.mu.Unlock()

	w := i.st.Watch(ctx, i.kind, maxRV)
	defer w.Stop()
	var resyncCh <-chan time.Time
	var ticker *time.Ticker
	if i.resync > 0 {
		ticker = time.NewTicker(i.resync)
		defer ticker.Stop()
		resyncCh = ticker.C
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-w.Events:
			if !ok {
				return nil
			}
			if ev.Type == store.EventError {
				return errResync
			}
			obj, err := i.decode(ev.Object)
			if err != nil {
				continue
			}
			name := obj.GetObjectMeta().Name
			i.mu.Lock()
			switch ev.Type {
			case store.EventDeleted:
				delete(i.cache, name)
			default:
				i.cache[name] = obj
			}
			i.mu.Unlock()
			i.dispatch(obj, ev.Type)
		case <-resyncCh:
			i.mu.RLock()
			all := make([]T, 0, len(i.cache))
			for _, v := range i.cache {
				all = append(all, v)
			}
			i.mu.RUnlock()
			for _, obj := range all {
				i.dispatch(obj, EventSync)
			}
		}
	}
}

type resyncError struct{}

func (resyncError) Error() string { return "watch too old; resync required" }

var errResync = resyncError{}

func (i *Informer[T]) decode(raw []byte) (T, error) {
	obj := i.newObj()
	if err := json.Unmarshal(raw, obj); err != nil {
		var zero T
		return zero, err
	}
	return obj, nil
}

func (i *Informer[T]) dispatch(obj T, eventType string) {
	i.mu.RLock()
	hs := make([]Handler[T], len(i.handlers))
	copy(hs, i.handlers)
	i.mu.RUnlock()
	for _, h := range hs {
		h(obj, eventType)
	}
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
