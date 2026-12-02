// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
)

const (
	EventAdded    = "ADDED"
	EventModified = "MODIFIED"
	EventDeleted  = "DELETED"
	EventError    = "ERROR"
)

const (
	watchBuffer   = 1024
	subscriberBuf = 256
)

// Event is one watch notification. Object is the full JSON document.
type Event struct {
	Type   string          `json:"type"`
	RV     uint64          `json:"resourceVersion"`
	Object json.RawMessage `json:"object"`
}

type StatusMessage struct {
	Message string `json:"message"`
}

type subscriber struct {
	ch     chan Event
	closed bool
	once   sync.Once
}

func (s *subscriber) close() { s.once.Do(func() { close(s.ch) }) }

type kindHub struct {
	mu   sync.Mutex
	buf  []Event
	next int
	full bool
	subs map[*subscriber]struct{}
}

func (h *kindHub) publish(ev Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.buf) < watchBuffer {
		h.buf = append(h.buf, ev)
	} else {
		h.buf[h.next] = ev
		h.next = (h.next + 1) % watchBuffer
		h.full = true
	}
	for sub := range h.subs {
		select {
		case sub.ch <- ev:
		default:
			msg, _ := json.Marshal(StatusMessage{Message: "watch client too slow; reconnect required"})
			select {
			case sub.ch <- Event{Type: EventError, RV: ev.RV, Object: msg}:
			default:
			}
			delete(h.subs, sub)
			sub.closed = true
			sub.close()
		}
	}
}

// eventsSince returns buffered events after rv and whether the buffer can
// satisfy the cursor without gaps.
func (h *kindHub) eventsSince(rv uint64) ([]Event, bool) {
	var ordered []Event
	if h.full {
		ordered = append(ordered, h.buf[h.next:]...)
		ordered = append(ordered, h.buf[:h.next]...)
	} else {
		ordered = h.buf
	}
	if len(ordered) == 0 {
		return nil, true
	}
	if h.full && ordered[0].RV > rv+1 {
		return nil, false
	}
	var out []Event
	for _, ev := range ordered {
		if ev.RV > rv {
			out = append(out, ev)
		}
	}
	return out, true
}

type hub struct {
	mu    sync.Mutex
	kinds map[string]*kindHub
}

func newHub() *hub { return &hub{kinds: map[string]*kindHub{}} }

func (h *hub) forKind(kind string) *kindHub {
	h.mu.Lock()
	defer h.mu.Unlock()
	k, ok := h.kinds[kind]
	if !ok {
		k = &kindHub{subs: map[*subscriber]struct{}{}}
		h.kinds[kind] = k
	}
	return k
}

func (h *hub) publish(kind string, ev Event) { h.forKind(kind).publish(ev) }

// Watcher delivers events until the context is canceled or the subscriber
// falls too far behind, in which case an ERROR event precedes close.
type Watcher struct {
	Events <-chan Event
	cancel context.CancelFunc
}

func (w *Watcher) Stop() { w.cancel() }

func (h *hub) watch(ctx context.Context, kind string, sinceRV uint64) *Watcher {
	k := h.forKind(kind)
	ctx, cancel := context.WithCancel(ctx)
	sub := &subscriber{ch: make(chan Event, subscriberBuf)}
	k.mu.Lock()
	replay, ok := k.eventsSince(sinceRV)
	if !ok {
		msg, _ := json.Marshal(StatusMessage{Message: "too old: resource version " + itoa(sinceRV) + " has been compacted; list again"})
		sub.ch <- Event{Type: EventError, RV: sinceRV, Object: msg}
	} else {
		for _, ev := range replay {
			sub.ch <- ev
		}
	}
	k.subs[sub] = struct{}{}
	k.mu.Unlock()
	go func() {
		<-ctx.Done()
		k.mu.Lock()
		if !sub.closed {
			delete(k.subs, sub)
			sub.closed = true
			sub.close()
		}
		k.mu.Unlock()
	}()
	return &Watcher{Events: sub.ch, cancel: cancel}
}

func itoa(v uint64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

var ErrClosed = errors.New("watch closed")
