// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Command skiff-agent runs on every node. It registers the node, sends
// heartbeats, and runs assigned workloads as local processes or WASM
// modules.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/swe-kristian/skiff/internal/agent"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "__limit" {
		// The agent re-execs itself through this shim to drop resource
		// limits before exec'ing a workload.
		if len(os.Args) < 4 || os.Args[3] != "--" {
			log.Fatal("__limit usage: __limit <memMB> -- <command...>")
		}
		if err := agent.RunLimitShim(os.Args[2], os.Args[4:]); err != nil {
			log.Fatal(err)
		}
		return
	}
	var (
		nodeName  = flag.String("node", "", "node name (required)")
		server    = flag.String("server", "http://127.0.0.1:7480", "control plane URL")
		listen    = flag.String("listen", "127.0.0.1:7501", "agent HTTP listen address")
		advertise = flag.String("advertise", "", "agent URL reachable from skiffctl; defaults to http://<listen>")
		root      = flag.String("root", "", "directory for workload working dirs and logs")
		zone      = flag.String("zone", "zone-a", "topology zone label for spread scheduling")
		heartbeat = flag.Duration("heartbeat", 5*time.Second, "node heartbeat interval")
	)
	flag.Parse()
	if *nodeName == "" {
		log.Fatal("--node is required")
	}
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	cfg := agent.Config{
		NodeName:  *nodeName,
		Server:    *server,
		Listen:    *listen,
		Advertise: *advertise,
		Root:      *root,
		Zone:      *zone,
		Heartbeat: *heartbeat,
	}
	if cfg.Root == "" {
		cfg.Root = fmt.Sprintf("/tmp/skiff-agent-%s", cfg.NodeName)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Printf("agent %s starting against %s", cfg.NodeName, cfg.Server)
	if err := agent.New(cfg).Run(ctx); err != nil {
		log.Fatal(err)
	}
	log.Printf("agent %s stopped", cfg.NodeName)
}
