// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Command skiff-scheduler runs the skiff control plane: the HTTP API, the
// controller manager, the scheduler, and leader election. Only the lease
// holder runs controllers and scheduling.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/apiserver"
	"github.com/swe-kristian/skiff/internal/controller"
	"github.com/swe-kristian/skiff/internal/leaderelection"
	"github.com/swe-kristian/skiff/internal/scheduler"
	"github.com/swe-kristian/skiff/internal/store"
)

func main() {
	var (
		dataDir       = flag.String("data", "./skiff-data", "directory holding the bbolt database")
		listen        = flag.String("listen", "127.0.0.1:7480", "HTTP API listen address")
		identity      = flag.String("identity", "", "leader election identity; defaults to hostname")
		leaseDuration = flag.Duration("lease-duration", 15*time.Second, "leader lease duration")
		retryPeriod   = flag.Duration("retry-period", 2*time.Second, "leader election retry period")
		policy        = flag.String("scoring", scheduler.PolicyLeastAllocated, "scoring policy: LeastAllocated or BinPacking")
		nodeGrace     = flag.Duration("node-grace", 30*time.Second, "heartbeat age before a node is marked not ready")
	)
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	if err := run(*dataDir, *listen, *identity, *leaseDuration, *retryPeriod, *policy, *nodeGrace); err != nil {
		log.Fatal(err)
	}
}

func run(dataDir, listen, identity string, leaseDuration, retryPeriod time.Duration, policy string, nodeGrace time.Duration) error {
	if identity == "" {
		identity = defaultIdentity()
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return fmt.Errorf("create data dir: %w", err)
	}
	st, err := store.Open(filepath.Join(dataDir, "skiff.db"))
	if err != nil {
		return err
	}
	defer st.Close()

	apiSrv := &http.Server{
		Addr:              listen,
		Handler:           apiserver.New(st).Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		log.Printf("api server listening on %s", listen)
		if err := apiSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("api server: %v", err)
		}
	}()

	nodes := controller.NewInformer[*api.Node](st, api.KindNode, func() *api.Node { return &api.Node{} }, 5*time.Second)
	workloads := controller.NewInformer[*api.Workload](st, api.KindWorkload, func() *api.Workload { return &api.Workload{} }, 2*time.Second)
	deployments := controller.NewInformer[*api.Deployment](st, api.KindDeployment, func() *api.Deployment { return &api.Deployment{} }, 5*time.Second)

	mgr := controller.NewManager(nil, 4)
	deploymentCtrl := controller.NewDeploymentController(st, deployments, workloads, mgr.Queue())
	nodeCtrl := controller.NewNodeController(st, nodes, workloads, mgr.Queue(), nodeGrace)
	deploymentCtrl.Setup()
	nodeCtrl.Setup()
	mgr.SetReconciler(func(ctx context.Context, key string) error {
		switch {
		case strings.HasPrefix(key, "d/"):
			return deploymentCtrl.Reconcile(ctx, strings.TrimPrefix(key, "d/"))
		case strings.HasPrefix(key, "n/"):
			return nodeCtrl.Reconcile(ctx, strings.TrimPrefix(key, "n/"))
		}
		return nil
	})
	mgr.AddInformer(nodes.Run)
	mgr.AddInformer(workloads.Run)
	mgr.AddInformer(deployments.Run)

	sched := scheduler.New(st, nodes, workloads, policy)
	sched.SetupHandlers()

	election := leaderelection.New(st, "skiff-control-plane", identity, leaseDuration, retryPeriod)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		errCh <- election.Run(ctx, func(leadCtx context.Context) {
			log.Printf("leadership acquired by %s", identity)
			go func() {
				if err := sched.Run(leadCtx); err != nil && leadCtx.Err() == nil {
					log.Printf("scheduler stopped: %v", err)
				}
			}()
			mgr.Run(leadCtx)
			log.Printf("leadership lost by %s", identity)
		})
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil {
			return err
		}
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = apiSrv.Shutdown(shutdownCtx)
	return nil
}

func defaultIdentity() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "skiff"
	}
	return fmt.Sprintf("%s_%d", host, os.Getpid())
}
