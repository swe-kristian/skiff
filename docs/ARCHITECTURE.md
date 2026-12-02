# Architecture

## Context

The API server writes resources to a bbolt store and publishes events to watchers. Informers cache the store and feed workqueues. The controller manager reconciles deployments and nodes with rate-limited retries. The scheduler watches pending workloads, filters and scores nodes, and binds the winner. The agent registers a node, heartbeats, and runs workloads as local processes or WASM modules. Leader election uses a Lease so only one controller manager and scheduler are active.

## Components

`internal/api` has the resource types. `internal/store` is the bbolt store, events, and watch hub. `internal/apiserver` is the HTTP API. `internal/controller` has informers, workqueues, the deployment controller, and the node controller. `internal/scheduler` has filters, scoring, and preemption. `internal/agent` runs processes and WASM. `internal/leaderelection` elects a leader. `cmd/skiff-scheduler`, `cmd/skiff-agent`, and `cmd/skiffctl` are the binaries.

## Data flow

Client -> API -> store -> event -> informer -> workqueue -> controller -> API. Pending workload -> scheduler -> bind -> agent -> status. Deployment -> rollout -> new workload -> agent -> ready -> old workload deleted.

## Consistency and failure model

The store uses optimistic concurrency: an update with a stale resource version fails with a conflict. Controllers reconcile until actual state matches desired state. The scheduler binds one workload at a time and requeues on conflict. Leader election prevents split-brain controllers.

## Security

The HTTP API has no authentication in 1.0.0. Bind it to a private interface. The agent runs local processes with the agent's permissions and applies best-effort cgroup memory limits. Do not run untrusted workloads on a multi-tenant host without a stronger sandbox.

## Performance model

The scheduler and controllers are in-process and use bbolt, so throughput is bounded by the store's single writer. The test suite covers placement, reconciliation, rolling updates, and failover; a production load test was not run.

## ADR index

- ADR-0001: bbolt instead of embedded raft
- ADR-0002: informer and workqueue controllers
- ADR-0003: filter and score scheduling
- ADR-0004: process and WASM workloads
- ADR-0005: Lease-based leader election
- ADR-0006: rolling update bounds
