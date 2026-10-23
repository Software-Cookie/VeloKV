# ADR-003: One event-loop thread per Raft group

- Status: Accepted
- Date: 2026-10-24

## Context

A Raft member reacts to many concurrent inputs: incoming RPCs, RPC responses, election and heartbeat timers, client proposals, and apply completions. Its state (term, vote, role, log, commit index, follower progress) must change atomically with respect to all of them. Bugs in this area are the classic source of Raft safety violations.

## Options

1. **One big lock** around the node. Simple, but every RPC handler blocks on it; I/O (fsync) inside the lock stalls everything, and lock ordering with the transport is error-prone.
2. **Fine-grained locks / atomics.** Fast, but reasoning about invariants that span several fields (term + role + votedFor) becomes very hard.
3. **Actor model: a single event-loop thread per group.** Every input becomes a task on one queue; tasks run one at a time.

## Decision

Option 3. `RaftScheduler` abstracts "run this on the node's thread", "run this later" and "what time is it". `EventLoop` implements it with a one-thread `ScheduledThreadPoolExecutor`. Handlers on gRPC threads only enqueue work and return a `CompletableFuture` that the loop completes. Applying committed entries to the state machine happens on a separate apply thread so a slow disk write never delays heartbeats.

## Consequences

- The algorithm code reads like the paper, with no locks.
- The same code runs in the deterministic simulator (ADR-010) by swapping the scheduler for a virtual clock.
- Throughput per group is bounded by one core; VeloKV runs several groups (shards) per process to use more cores.
- Fields read by status endpoints from other threads are `volatile` (written only on the loop), so status is approximate but never torn.
