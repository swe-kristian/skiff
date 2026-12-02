# Security policy

## Supported versions

| Version | Supported |
| --- | --- |
| 1.0.x | yes |
| older | no |

## Threat model

skiff is a Kubernetes-style distributed task scheduler with a declarative API, a scheduler, reconciliation loops, leader election, rolling updates, and process or WASM workloads.

The trust boundary is the process and the network listener. See
`docs/ARCHITECTURE.md` for the security boundaries and `docs/OPERATIONS.md`
for the deployment checklist.

## Reporting a vulnerability

Email security@kristian-espedido.github.io with a description, the affected
version, the reproduction steps, and the impact. Do not open a public issue.

You will receive an acknowledgement within three business days. If a fix is
warranted, a patch release will be issued and the reporter will be credited in
the changelog unless they prefer otherwise.
