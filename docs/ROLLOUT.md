# Rolling updates

## Strategy

A Deployment has a `RollingUpdate` strategy with `maxUnavailable` and
`maxSurge`. The controller creates new-revision workloads up to
`replicas + maxSurge`, waits for them to become available, then deletes
old-revision workloads while keeping availability at or above
`replicas - maxUnavailable`.

## Revision history

Every template change creates a new revision in the Deployment status. The
controller records the revision in the workload annotation
`skiff.io/revision`. A rollback sets the template to an earlier revision and
lets the normal rollout converge.

## Pause and resume

`spec.paused` stops the rollout. The controller still reports status but does
not create or delete workloads. Setting `paused` to false resumes.

## Status

- `replicas`: all owned workloads.
- `updatedReplicas`: workloads at the current revision.
- `readyReplicas`: workloads in the Running phase.
- `availableReplicas`: workloads that have been Running for at least
  `minReadySeconds`.
- `unavailableReplicas`: `replicas - availableReplicas`.

The `Available` condition is True when `availableReplicas >= replicas -
maxUnavailable`. The `Progressing` condition reports `RolloutComplete` when the
current revision has the desired replicas and no old workloads remain.

## Limits

- A slow agent delays the rollout; the controller does not force-delete a
  workload that is still starting.
- The rollout does not implement canary or blue-green strategies.
- A rollback is a new rollout to an old revision, not an instant switch.
