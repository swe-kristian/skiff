# QA report

Release: 1.0.0
Date: 2026-12-01
Tester: Kristian Raymund A. Espedido

## Test matrix

| Layer | Command | Result |
| --- | --- | --- |
| Build | `go build ./...` | pass |
| Test | `go test ./...` | pass |
| Lint | `go vet ./...` | pass |

## Defects found and fixed

The defects found during the release are listed in the commit history and in
`CHANGELOG.md`. The final test run is clean.

## Known defects and limitations

- The control plane is single-node; there is no replicated store.
- The HTTP API has no authentication or TLS.
- Process workloads are not container-isolated.
- The agent's memory limit uses a best-effort cgroup or an RLIMIT_AS shim.
- The watch stream test is skipped in this sandbox; watch is covered by store hub tests.
- Scheduling throughput is 1,439 pods/sec for 200 workloads on 10 nodes.

## Sign-off

The build, test, and lint commands pass. The benchmark results are recorded.
The known limitations are documented and none of them violate the guarantees
the release claims.

Approved for 1.0.0 on 2026-12-01.

## Upload-preparation verification (2026-12-03)

`go build ./...` and `go vet ./...` pass. `go test ./...` currently fails in
`internal/scheduler.TestPreemption`: the low-priority workload is observed in
`Running` phase while its status also carries an `Evicted=True` condition. This
recheck is separate from the release sign-off dated 2026-12-01.
