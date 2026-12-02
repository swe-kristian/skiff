# Architecture decision records

## ADR-0001: bbolt instead of embedded raft

Status: accepted for 1.0.0.

Context. The control plane needs durable storage and watch events. Embedding raft would duplicate the scheduler's leader election.

Decision. Use bbolt for the resource store and a Lease for leader election.

Consequences. The control plane is single-node and simple. Multi-node persistence requires an external store or a replicated bbolt layer.

## ADR-0002: Informer and workqueue controllers

Status: accepted for 1.0.0.

Context. Controllers must react to changes and retry failures without hot-looping.

Decision. Use informers to cache resources and workqueues with rate-limited retries.

Consequences. Controllers are decoupled from the API server and retry transient errors. The cache can lag, so controllers read authoritative state when correctness matters.

## ADR-0003: Filter and score scheduling

Status: accepted for 1.0.0.

Context. The scheduler must respect hard constraints and then pick a good node.

Decision. Filter by readiness, resources, affinity, taints, and topology, then score by least-allocated and spread.

Consequences. Hard constraints are enforced. The scoring is simple and does not implement bin-packing or cost-aware placement.

## ADR-0004: Process and WASM workloads

Status: accepted for 1.0.0.

Context. Containers are not available in every environment; the agent still needs to run workloads.

Decision. Run local processes with resource limits, and WASM modules through wazero with WASI.

Consequences. The agent runs on a laptop and in CI. Process isolation is weaker than a container. WASM has no network access in 1.0.0.

## ADR-0005: Lease-based leader election

Status: accepted for 1.0.0.

Context. Only one scheduler and controller manager should be active.

Decision. Use a Lease resource with a renewable term and a transition on expiry.

Consequences. Failover is automatic when the leader stops renewing. Clock skew can cause a brief overlap.

## ADR-0006: Rolling update bounds

Status: accepted for 1.0.0.

Context. A rollout must not take down more than maxUnavailable pods and must not exceed maxSurge.

Decision. Scale up the new revision, wait for availability, then scale down the old revision while respecting the bounds.

Consequences. Rollouts preserve availability. A slow or unresponsive agent delays the rollout.
