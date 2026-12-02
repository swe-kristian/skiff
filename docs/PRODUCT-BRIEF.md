# Product brief: skiff

## Problem

The core of a container orchestrator is not the container runtime; it is the control plane: a declarative API, a scheduler, controllers that drive actual state toward desired state, and leader election. skiff implements those parts in a small Go codebase with local process and WASM workloads so the whole system runs on one machine.

## Target users

- Engineers learning how a Kubernetes-style control plane works.
- Developers who need a single-binary scheduler for process or WASM workloads.
- Students in a distributed systems course.

## Jobs to be done

- Describe a desired workload and let the scheduler place it.
- Roll out a new revision without dropping availability.
- Recover from a node failure by rescheduling.
- Run WASM workloads without a container runtime.

## Scope

Declarative API, store, watch, informers, controllers, scheduler, leader election, rolling updates, process and WASM agent, and a CLI.

## Non-goals

A full Kubernetes API, container runtime, network policies, service discovery, and multi-node persistence.

## Success metrics

- All package tests pass.
- Schedule at least 200 workloads at over 1,000 pods/sec.
- Scheduler respects resource, taint, affinity, and topology constraints.
- Rolling updates keep availability within maxUnavailable.
- Leader election fails over when the leader stops.

## Assumptions

- The control plane runs on one host.
- Agents can reach the API server.
- Workloads are trusted enough for a process or WASM runtime.

## Risks

- The informer cache can lag the store; controllers read authoritative state where needed.
- A slow rollout can block a deployment.
- Process isolation is weaker than containers.

## Release criteria for 1.0.0

All stories in `docs/STORIES.md` are Done with a passing test. The build,
test, and lint commands in the README pass. The benchmark results are recorded
with the environment. The known limitations are documented.
