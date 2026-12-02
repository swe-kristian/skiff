// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package leaderelection

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/store"
)

func openStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(t.TempDir() + "/lease.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestAcquireAndRenew(t *testing.T) {
	st := openStore(t)
	e := New(st, "cp", "candidate-a", 2*time.Second, 50*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	leading := make(chan struct{})
	go func() {
		_ = e.Run(ctx, func(leadCtx context.Context) {
			close(leading)
			<-leadCtx.Done()
		})
	}()
	select {
	case <-leading:
	case <-time.After(2 * time.Second):
		t.Fatal("candidate did not acquire the lease")
	}
	if !e.IsLeader() {
		t.Fatal("IsLeader must be true after acquisition")
	}
	raw, err := st.Get(ctx, api.KindLease, "cp")
	if err != nil {
		t.Fatal(err)
	}
	var lease api.Lease
	json.Unmarshal(raw, &lease)
	if lease.Spec.HolderIdentity != "candidate-a" {
		t.Fatalf("holder is %q", lease.Spec.HolderIdentity)
	}
	renew := *lease.Spec.RenewTime
	time.Sleep(1200 * time.Millisecond)
	raw, _ = st.Get(ctx, api.KindLease, "cp")
	json.Unmarshal(raw, &lease)
	if lease.Spec.RenewTime == nil || !lease.Spec.RenewTime.After(renew) {
		t.Fatal("lease was not renewed")
	}
	cancel()
}

func TestFailoverAfterLeaderStops(t *testing.T) {
	st := openStore(t)
	a := New(st, "cp", "leader-a", 500*time.Millisecond, 50*time.Millisecond)
	ctxA, cancelA := context.WithCancel(context.Background())
	leadingA := make(chan struct{})
	go func() {
		_ = a.Run(ctxA, func(leadCtx context.Context) {
			close(leadingA)
			<-leadCtx.Done()
		})
	}()
	select {
	case <-leadingA:
	case <-time.After(2 * time.Second):
		t.Fatal("leader-a did not acquire")
	}
	// Stop the leader without releasing the lease, as a crash would.
	cancelA()
	time.Sleep(50 * time.Millisecond)

	b := New(st, "cp", "leader-b", 500*time.Millisecond, 50*time.Millisecond)
	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelB()
	leadingB := make(chan struct{})
	go func() {
		_ = b.Run(ctxB, func(leadCtx context.Context) {
			close(leadingB)
			<-leadCtx.Done()
		})
	}()
	select {
	case <-leadingB:
	case <-time.After(5 * time.Second):
		t.Fatal("leader-b did not take over after the lease expired")
	}
	raw, err := st.Get(ctxB, api.KindLease, "cp")
	if err != nil {
		t.Fatal(err)
	}
	var lease api.Lease
	json.Unmarshal(raw, &lease)
	if lease.Spec.HolderIdentity != "leader-b" {
		t.Fatalf("holder is %q, want leader-b", lease.Spec.HolderIdentity)
	}
	if lease.Spec.LeaseTransitions < 1 {
		t.Fatalf("expected at least 2 transitions, got %d", lease.Spec.LeaseTransitions)
	}
}

func TestSecondCandidateWaits(t *testing.T) {
	st := openStore(t)
	a := New(st, "cp", "leader-a", 2*time.Second, 50*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = a.Run(ctx, func(leadCtx context.Context) { <-leadCtx.Done() }) }()
	time.Sleep(150 * time.Millisecond)
	b := New(st, "cp", "leader-b", 2*time.Second, 50*time.Millisecond)
	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelB()
	leading := make(chan struct{})
	go func() {
		_ = b.Run(ctxB, func(leadCtx context.Context) {
			close(leading)
			<-leadCtx.Done()
		})
	}()
	select {
	case <-leading:
		t.Fatal("leader-b must not acquire a live lease")
	case <-time.After(600 * time.Millisecond):
	}
}
