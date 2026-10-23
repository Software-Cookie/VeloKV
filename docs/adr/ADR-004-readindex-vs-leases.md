# ADR-004: ReadIndex by default, leader leases as an option

- Status: Accepted
- Date: 2026-10-24

## Context

Reads must be linearizable: a read that starts after a write completed must see it. A leader cannot simply answer from local state, because it may have been deposed by a partition without knowing it (another leader may already be accepting writes on the majority side).

## Options

1. **Log every read** as a Raft entry. Always correct; costs a disk write and a replication round per read.
2. **ReadIndex** (Raft thesis 6.4): record `commitIndex`, confirm leadership with one heartbeat round acknowledged by a majority, wait until `lastApplied >= readIndex`, then read locally. No disk write; one network round trip, shared by every read waiting on the same round.
3. **Leader lease**: if a majority acknowledged a heartbeat sent less than a lease duration ago, no other leader can have been elected yet, so read locally with no round trip.

## Decision

- Default `read.mode=readindex`.
- Optional `read.mode=lease`. The lease lasts 90% of the minimum election timeout, measured from the *send* time of the heartbeat that a majority acknowledged. It requires pre-vote: followers refuse pre-votes while they still hear from a leader, so a rival cannot start a real election before the lease runs out.
- A new leader serves no reads until it has committed an entry of its own term (its no-op), because before that it does not know the true commit index.
- Each AppendEntries remembers the read round it was sent in; an older in-flight reply cannot confirm a newer read.

## Consequences

- ReadIndex is safe under any clock behaviour and costs one round trip per batch of reads.
- Leases depend on bounded clock drift between nodes. A paused process (long GC pause, VM freeze) or a clock running much faster on a follower can let an old leader serve a stale read. The 10% margin covers normal drift, not pauses; that is why leases are opt-in.
- `ReadIndexTest` shows a partitioned old leader cannot complete a read, and that lease reads send no extra messages while a fresh lease exists.
