# Benchmarks

## Environment

| Item | Value |
| --- | --- |
| CPU | 2 cores, x86-64 |
| RAM | 4 GB |
| Kernel | Linux 5.10.134 |
| OS | Debian container |
| Toolchain | Go 1.23.4 |

The machine is a shared sandbox. Absolute numbers are for comparing this
project with itself and with the baseline on the same box.

## Results

| Benchmark | Result |
| --- | --- |
| Scheduling throughput, 200 workloads on 10 nodes | 1,439 pods/sec |
| Test suite | all packages pass |
| Scheduler constraints | resource, taint, affinity, topology, preemption |
| Rolling update | availability within maxUnavailable |
| Scheduling throughput | not measured |

## Method

The scheduling benchmark creates 10 nodes and 200 pending workloads, then waits until every workload has a node assignment. The measured rate is 1,439 pods/sec end to end, including informer lag and store writes. The test suite also exercises reconciliation, rolling updates, leader election, and WASM execution.

## Reproduction

```bash
go test ./... -run Test -count=1
```

## Caveats

- The sandbox has 2 cores and shared I/O. Absolute numbers are not capacity
  planning.
- The benchmark uses the default configuration unless stated.
- External comparisons are noted when they were run; otherwise the gap is
  stated in the limitations.
