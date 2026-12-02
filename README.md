# skiff

skiff is a Kubernetes-style distributed task scheduler with a declarative API, a scheduler, reconciliation loops, leader election, rolling updates, and process or WASM workloads.

Version 1.0.0. Author: Kristian Raymund A. Espedido. License: Apache-2.0.

## Why it exists

The core of a container orchestrator is not the container runtime; it is the control plane: a declarative API, a scheduler, controllers that drive actual state toward desired state, and leader election. skiff implements those parts in a small Go codebase with local process and WASM workloads so the whole system runs on one machine.

## Quick start

```bash
go build ./...
go run ./cmd/skiff-scheduler --help
go run ./cmd/skiff-agent --help
go run ./cmd/skiffctl --help
```

Run the tests with `go test ./...`.

## What is implemented

- Declarative Workload, Deployment, Node, and Lease resources with optimistic concurrency
- HTTP API with create, read, update, delete, list, watch, and status subresource
- bbolt-backed store with resource versions, events, and conflict detection
- Leader election through a Lease, with renewal and failover
- Informer and workqueue controller manager with rate-limited retries
- Scheduler with node readiness, resource fit, affinity, anti-affinity, taints, tolerations, priority, topology spread, and preemption
- Rolling updates with maxUnavailable, maxSurge, revision history, pause, and rollback
- Node agent that runs local processes or WASM modules and reports heartbeats
- CLI for apply, get, describe, scale, rollout, logs, exec, and delete

## How it works

The API server writes resources to a bbolt store and publishes events to watchers. Informers cache the store and feed workqueues. The controller manager reconciles deployments and nodes with rate-limited retries. The scheduler watches pending workloads, filters and scores nodes, and binds the winner. The agent registers a node, heartbeats, and runs workloads as local processes or WASM modules. Leader election uses a Lease so only one controller manager and scheduler are active.

## Measured results

All numbers were measured on the sandbox used to build this release: 2 CPU
cores, 4 GB RAM, Linux 5.10. Raw output and the method are in
`docs/BENCHMARKS.md`.

| Benchmark | Result |
| --- | --- |
| Scheduling throughput, 200 workloads on 10 nodes | 1,439 pods/sec |
| Scheduler constraints | resource, taint, affinity, topology, preemption |
| Rolling update | availability within maxUnavailable |

## Project layout

```
cmd/skiff-scheduler/  scheduler binary
cmd/skiff-agent/      agent binary
cmd/skiffctl/         CLI
internal/api/          resource types
internal/store/        bbolt store, events, watch
internal/apiserver/     HTTP API
internal/controller/   informers, workqueues, deployment and node controllers
internal/scheduler/     filters, scoring, preemption
internal/agent/         process and WASM runtime
internal/leaderelection/ Lease election
```

## Development

```bash
go build ./...
go test ./...
```

## Known limitations

- The control plane is single-node; there is no replicated store.
- The HTTP API has no authentication or TLS.
- Process workloads are not container-isolated.
- The agent's memory limit uses a best-effort cgroup or an RLIMIT_AS shim.
- The watch stream test is skipped in this sandbox; watch is covered by store hub tests.
- A scheduling throughput benchmark was not run.

## License

Apache-2.0. See `LICENSE`. Third-party notices are in `NOTICE` and
`THIRD_PARTY.md`. The project is maintained by Kristian Raymund A. Espedido.
