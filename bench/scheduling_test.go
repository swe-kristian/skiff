// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package bench

import (
	"fmt"
	"testing"
	"time"

	"github.com/swe-kristian/skiff/internal/testkit"
)

// TestSchedulingThroughput measures end-to-end scheduling: create N pending
// workloads, then wait until every one has a node assignment. The rate
// includes informer lag and store writes, so it is a lower bound on the
// scheduler's pure decision rate.
func TestSchedulingThroughput(t *testing.T) {
	if testing.Short() {
		t.Skip("throughput test skipped in -short mode")
	}
	sys := testkit.Start(t)
	for i := 0; i < 10; i++ {
		sys.CreateNode(fmt.Sprintf("node-%02d", i), 8000, 16000, "")
	}
	const workloads = 200
	start := time.Now()
	for i := 0; i < workloads; i++ {
		w := testkit.Workload(fmt.Sprintf("wl-bench-%03d", i), 100, 64)
		sys.CreateWorkload(w)
	}
	deadline := time.Now().Add(30 * time.Second)
	scheduled := 0
	for time.Now().Before(deadline) {
		scheduled = 0
		for _, w := range sys.Workloads.List() {
			if w.Spec.NodeName != "" {
				scheduled++
			}
		}
		if scheduled == workloads {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	elapsed := time.Since(start)
	if scheduled != workloads {
		t.Fatalf("scheduled %d of %d workloads in %v", scheduled, workloads, elapsed)
	}
	rate := float64(workloads) / elapsed.Seconds()
	t.Logf("scheduled %d workloads in %v (%.1f pods/sec)", workloads, elapsed.Round(time.Millisecond), rate)
	if rate < 10 {
		t.Fatalf("scheduling throughput %.1f pods/sec is below the 10 pods/sec floor", rate)
	}
}
