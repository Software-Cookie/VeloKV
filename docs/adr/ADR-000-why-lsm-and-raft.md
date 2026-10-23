# ADR-000: Use an LSM-tree for storage and Raft for replication

- Status: Accepted
- Date: 2026-10-24

## Context

VeloKV is a key-value store that must be strongly consistent (linearizable), survive the loss of a minority of servers, and handle a write-heavy workload on commodity hardware (a laptop, a free cloud VM). Two independent choices drive the whole design:

1. How a single node stores data on disk.
2. How several nodes agree on the order of writes.

## Options

### Storage engine

| Option | Strengths | Weaknesses |
|---|---|---|
| B-tree (in-place updates) | Fast point reads, one copy of each key, mature | Random writes, page splits, write-ahead log plus page writes on every update, hard to do well from scratch |
| LSM-tree (log-structured merge) | All disk writes are sequential (WAL append, SSTable flush, compaction), simple immutable files, easy snapshots | Reads may touch several files (read amplification), background compaction, tombstones for deletes |
| Plain append-only log with in-memory hash index (Bitcask) | Very simple, fast writes | All keys must fit in RAM, no efficient range SCAN |

### Replication and agreement

| Option | Strengths | Weaknesses |
|---|---|---|
| Primary-backup with manual failover | Simple | Not fault-tolerant without an external coordinator; split brain on partitions |
| Multi-Paxos | Proven, flexible | Many variants, under-specified for a full system (leader election, log compaction, membership) |
| Raft | Equivalent safety to Multi-Paxos, one clear specification (the Raft paper and thesis), strong leader simplifies reasoning | Leader is a throughput bottleneck per group; needs a majority to make progress |

## Decision

- Use an **LSM-tree** written from scratch: WAL, skip-list memtable, immutable SSTables with Bloom filters and sparse indexes, size-tiered compaction.
- Use **Raft** written from scratch for each shard: leader election, log replication, snapshots, ReadIndex reads.
- Scale out by running **several Raft groups** (shards) and placing keys with a consistent-hash ring.

## Consequences

- Writes are cheap: one sequential log append plus an in-memory insert. This fits a replicated log well, because every node applies the same stream of writes.
- Reads may need to check several SSTables. Bloom filters, a block cache and compaction keep this bounded. We document read, write and space amplification in `docs/amplification.md`.
- Deletes are tombstones until compaction proves no older copy remains.
- SSTables are immutable, so a state-machine snapshot is just a consistent set of files, which makes Raft snapshots straightforward.
- Raft needs a majority: a 3-node group tolerates 1 failure, a 5-node group tolerates 2. A group without a majority stops accepting writes rather than risk inconsistency (CP in CAP terms).
- A single Raft leader limits write throughput per shard; sharding across multiple groups spreads leaders over all nodes.
