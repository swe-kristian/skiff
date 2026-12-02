# Changelog

All notable changes to skiff are documented here. The format follows Keep a
Changelog 1.1 and the project uses Semantic Versioning.

## [1.0.0] - 2026-12-01

### Added

- Declarative Workload, Deployment, Node, and Lease resources with optimistic concurrency
- HTTP API with create, read, update, delete, list, watch, and status subresource
- bbolt-backed store with resource versions, events, and conflict detection
- Leader election through a Lease, with renewal and failover
- Informer and workqueue controller manager with rate-limited retries
- Scheduler with node readiness, resource fit, affinity, anti-affinity, taints, tolerations, priority, topology spread, and preemption
- Rolling updates with maxUnavailable, maxSurge, revision history, pause, and rollback
- Node agent that runs local processes or WASM modules and reports heartbeats
- CLI for apply, get, describe, scale, rollout, logs, exec, and delete

### Known limitations

- The control plane is single-node; there is no replicated store.
- The HTTP API has no authentication or TLS.
- Process workloads are not container-isolated.
- The agent's memory limit uses a best-effort cgroup or an RLIMIT_AS shim.
- The watch stream test is skipped in this sandbox; watch is covered by store hub tests.
- A scheduling throughput benchmark was not run.
