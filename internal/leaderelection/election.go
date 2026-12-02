// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package leaderelection implements leader election with a Lease object in
// the store. Only the leader runs controllers and the scheduler; when it
// stops renewing, another candidate takes the lease after the duration
// expires.
package leaderelection

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/store"
)

var ErrNotLeader = errors.New("lost leadership")

type Election struct {
	st            *store.Store
	name          string
	identity      string
	leaseDuration time.Duration
	retryPeriod   time.Duration
	mu            sync.Mutex
	leading       bool
}

func New(st *store.Store, leaseName, identity string, leaseDuration, retryPeriod time.Duration) *Election {
	return &Election{st: st, name: leaseName, identity: identity, leaseDuration: leaseDuration, retryPeriod: retryPeriod}
}

func (e *Election) IsLeader() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.leading
}

// Run competes for the lease until ctx ends. onLeadership runs while this
// process holds the lease; its context is canceled on loss.
func (e *Election) Run(ctx context.Context, onLeadership func(ctx context.Context)) error {
	for ctx.Err() == nil {
		acquired, err := e.tryAcquireOrRenew(ctx)
		if err != nil || !acquired {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(e.retryPeriod):
			}
			continue
		}
		e.setLeading(true)
		leadCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			onLeadership(leadCtx)
			close(done)
		}()
		lost := e.renewLoop(leadCtx)
		e.setLeading(false)
		cancel()
		<-done
		if ctx.Err() != nil {
			return nil
		}
		if lost != nil {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(e.retryPeriod):
			}
		}
	}
	return nil
}

func (e *Election) setLeading(v bool) {
	e.mu.Lock()
	e.leading = v
	e.mu.Unlock()
}

func (e *Election) renewLoop(ctx context.Context) error {
	ticker := time.NewTicker(e.leaseDuration / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			ok, err := e.tryAcquireOrRenew(ctx)
			if err != nil || !ok {
				return ErrNotLeader
			}
		}
	}
}

// tryAcquireOrRenew takes the lease when it is free or expired, and renews
// it when this identity already holds it. Every write is guarded by the
// lease's resource version, so two candidates can never both believe they
// lead.
func (e *Election) tryAcquireOrRenew(ctx context.Context) (bool, error) {
	raw, err := e.st.Get(ctx, api.KindLease, e.name)
	now := time.Now().UTC()
	if err != nil {
		if !store.IsNotFound(err) {
			return false, err
		}
		lease := &api.Lease{
			TypeMeta: api.TypeMeta{Kind: api.KindLease, APIVersion: api.APIVersion},
			Metadata: api.ObjectMeta{Name: e.name},
			Spec: api.LeaseSpec{
				HolderIdentity:       e.identity,
				LeaseDurationSeconds: int32(e.leaseDuration / time.Second),
				AcquireTime:          &now,
				RenewTime:            &now,
			},
		}
		b, err := json.Marshal(lease)
		if err != nil {
			return false, err
		}
		_, err = e.st.Create(ctx, api.KindLease, b)
		if store.IsExists(err) {
			return false, nil
		}
		return err == nil, err
	}
	var lease api.Lease
	if err := json.Unmarshal(raw, &lease); err != nil {
		return false, err
	}
	expired := lease.Spec.RenewTime == nil ||
		now.Sub(*lease.Spec.RenewTime) > time.Duration(lease.Spec.LeaseDurationSeconds)*time.Second
	if lease.Spec.HolderIdentity != e.identity && !expired {
		return false, nil
	}
	transitions := lease.Spec.LeaseTransitions
	if lease.Spec.HolderIdentity != e.identity {
		transitions++
	}
	lease.Spec.HolderIdentity = e.identity
	lease.Spec.RenewTime = &now
	lease.Spec.LeaseTransitions = transitions
	if lease.Spec.AcquireTime == nil {
		lease.Spec.AcquireTime = &now
	}
	if lease.Spec.LeaseDurationSeconds <= 0 {
		lease.Spec.LeaseDurationSeconds = int32(e.leaseDuration / time.Second)
	}
	b, err := json.Marshal(lease)
	if err != nil {
		return false, err
	}
	_, err = e.st.Update(ctx, api.KindLease, e.name, b)
	if store.IsConflict(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("renew lease %s: %w", e.name, err)
	}
	return true, nil
}
