# ADR-008: Hash sharding with a consistent-hash ring

- Status: Accepted
- Date: 2026-10-24

## Context

One Raft group serializes all writes through one leader. To use every node, the key space is split into shards, each its own Raft group, with leaders spread across nodes.

## Options

1. **Range sharding** (Bigtable, Spanner, CockroachDB): contiguous key ranges per shard, split and merged as they grow. SCAN touches few shards. Needs a metadata service, split/merge logic and protection against hotspots on sequential keys.
2. **hash(key) mod N.** Even spread, trivial. Changing N moves almost every key.
3. **Consistent hashing with virtual nodes** (Dynamo, Cassandra): each shard owns many small arcs of a 64-bit ring. Even spread; adding a shard moves only about 1/(N+1) of the keys.

## Decision

Option 3: MurmurHash3 64-bit positions, 4 shards by default, 128 virtual nodes per shard, lookup with `TreeMap.ceilingEntry` (wrapping to the first entry).

Measured with 1,000,000 random keys (`ConsistentHashRingTest`):

| Virtual nodes per shard | Keys per shard | Std dev / mean |
|---|---|---|
| 128 | 233,911 / 253,862 / 255,489 / 256,738 | 3.74% |
| 1 | 691,999 / 69,272 / 14,384 / 224,345 | 106.62% |

Adding a fifth shard moves about 20% of the keys, all of them to the new shard.

## Consequences

- Load is even without any rebalancing logic.
- SCAN must ask every shard and merge (the smart client does this); a range query costs N round trips instead of one or two.
- Every node hosts a replica of every shard in this deployment; shard placement on a subset of nodes would need a placement table, which the ring makes straightforward to add later.
