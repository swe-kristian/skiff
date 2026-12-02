# Scheduling

## Pipeline

1. A workload with an empty `spec.nodeName` is Pending.
2. The scheduler takes the pending workloads from its informer cache.
3. For each workload it builds a node snapshot from the node and workload
   caches, then runs the filter and score stages.
4. It binds the winner through the store and updates the workload status to
   Scheduled.
5. If no node fits, it tries preemption for a higher-priority workload.

## Filters

A node is feasible only if:

- it is Ready;
- the workload's node selector matches the node labels;
- node affinity terms match;
- the workload's resource request fits the allocatable capacity after the
  workloads already bound to the node;
- required pod anti-affinity does not conflict;
- a NoSchedule taint is tolerated;
- a topology spread constraint with `DoNotSchedule` is satisfied.

## Scoring

Feasible nodes are scored by least-allocated resources. A topology spread
constraint adds a penalty for increasing skew. Anti-affinity preferences add a
penalty for a matching pod on the same domain. The highest score wins; ties
break by node name.

## Preemption

When no node fits, the scheduler looks for a node where evicting lower-priority
workloads would make room. It prefers the node with the lowest-priority victims
and the fewest evictions. The victims are evicted with a `Preempted` reason, and
the high-priority workload is bound to the freed node.

## Limits

- The scheduler is single-active through leader election.
- It does not implement bin-packing, cost-aware placement, or pod topology
  spread across more than one constraint.
- The node snapshot can lag the store by a resync interval; filters read the
  authoritative workload list for topology and anti-affinity counts.
