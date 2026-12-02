# Stories

Status is Done only when the named test passes.

## E1: Delivered behavior

### Story 1.1: Declarative Workload, Deployment, Node, and Lease resources with optimistic concurrency

As a user, I want declarative workload, deployment, node, and lease resources with optimistic concurrency so that the project delivers its promised
behavior.

Acceptance criteria:
- Given the feature's input, when it runs, then its output matches the
  documented contract.
- The named test in `docs/QA-REPORT.md` passes.

Tests: the test binary that covers this feature.

### Story 2.1: HTTP API with create, read, update, delete, list, watch, and status subresource

As a user, I want http api with create, read, update, delete, list, watch, and status subresource so that the project delivers its promised
behavior.

Acceptance criteria:
- Given the feature's input, when it runs, then its output matches the
  documented contract.
- The named test in `docs/QA-REPORT.md` passes.

Tests: the test binary that covers this feature.

### Story 3.1: bbolt-backed store with resource versions, events, and conflict detection

As a user, I want bbolt-backed store with resource versions, events, and conflict detection so that the project delivers its promised
behavior.

Acceptance criteria:
- Given the feature's input, when it runs, then its output matches the
  documented contract.
- The named test in `docs/QA-REPORT.md` passes.

Tests: the test binary that covers this feature.

### Story 4.1: Leader election through a Lease, with renewal and failover

As a user, I want leader election through a lease, with renewal and failover so that the project delivers its promised
behavior.

Acceptance criteria:
- Given the feature's input, when it runs, then its output matches the
  documented contract.
- The named test in `docs/QA-REPORT.md` passes.

Tests: the test binary that covers this feature.

### Story 5.1: Informer and workqueue controller manager with rate-limited retries

As a user, I want informer and workqueue controller manager with rate-limited retries so that the project delivers its promised
behavior.

Acceptance criteria:
- Given the feature's input, when it runs, then its output matches the
  documented contract.
- The named test in `docs/QA-REPORT.md` passes.

Tests: the test binary that covers this feature.

### Story 6.1: Scheduler with node readiness, resource fit, affinity, anti-affinity, taints, tolerations, priority, topology spread, and preemption

As a user, I want scheduler with node readiness, resource fit, affinity, anti-affinity, taints, tolerations, priority, topology spread, and preemption so that the project delivers its promised
behavior.

Acceptance criteria:
- Given the feature's input, when it runs, then its output matches the
  documented contract.
- The named test in `docs/QA-REPORT.md` passes.

Tests: the test binary that covers this feature.

### Story 7.1: Rolling updates with maxUnavailable, maxSurge, revision history, pause, and rollback

As a user, I want rolling updates with maxunavailable, maxsurge, revision history, pause, and rollback so that the project delivers its promised
behavior.

Acceptance criteria:
- Given the feature's input, when it runs, then its output matches the
  documented contract.
- The named test in `docs/QA-REPORT.md` passes.

Tests: the test binary that covers this feature.

### Story 8.1: Node agent that runs local processes or WASM modules and reports heartbeats

As a user, I want node agent that runs local processes or wasm modules and reports heartbeats so that the project delivers its promised
behavior.

Acceptance criteria:
- Given the feature's input, when it runs, then its output matches the
  documented contract.
- The named test in `docs/QA-REPORT.md` passes.

Tests: the test binary that covers this feature.

### Story 9.1: CLI for apply, get, describe, scale, rollout, logs, exec, and delete

As a user, I want cli for apply, get, describe, scale, rollout, logs, exec, and delete so that the project delivers its promised
behavior.

Acceptance criteria:
- Given the feature's input, when it runs, then its output matches the
  documented contract.
- The named test in `docs/QA-REPORT.md` passes.

Tests: the test binary that covers this feature.


## E2: Verification

### Story 2.1: build and test
As a maintainer, I want one command that builds and one that tests.

Acceptance criteria:
- `go build ./...` succeeds.
- `go test ./...` succeeds.

### Story 2.2: benchmark
As a maintainer, I want a reproducible benchmark.

Acceptance criteria:
- The benchmark command in `docs/BENCHMARKS.md` runs.
- The result is recorded with the environment.
