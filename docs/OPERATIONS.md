# Operations

## Build and install

```bash
go build ./...
```

## Run

```bash
go run ./cmd/skiff-scheduler --help
```

## Configuration

The scheduler and agent read flags for the API server URL, node name, listen address, data directory, heartbeat, and resync intervals. The CLI reads a kubeconfig-like context or explicit --server.

## Backup and recovery

Back up the bbolt database file while the control plane is stopped. A hot copy of bbolt is not consistent; stop the process or use bbolt's backup API.

## Monitoring

The API server exposes /healthz and /metrics. The scheduler and controller manager log reconciliation and scheduling decisions.

## Troubleshooting

If a workload stays Pending, check node readiness, resource fit, taints, and affinity. If a deployment does not progress, check the replica count, maxUnavailable, and the available replicas. If the scheduler is inactive, check the leader election Lease.

## Upgrade

Stop the process, replace the binary, and restart. The on-disk format is
versioned; a newer build refuses an incompatible format rather than guessing.
