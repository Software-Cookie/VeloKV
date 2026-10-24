# Benchmarks

All numbers below were measured on one laptop. They are reproducible with the commands shown; expect different absolute values on other hardware.

| | |
|---|---|
| CPU | AMD Ryzen 5 4600H (6 cores / 12 threads) |
| Memory | 16 GB |
| Disk | the drive reported by Windows as "HDD" (project on drive D:) |
| OS / JVM | Windows 11, JDK 21.0.12 (HotSpot), `-Xmx2g` |

## Results against the project targets

| Requirement | Target | Measured | Status |
|---|---|---|---|
| Single-node writes, 100-byte values (JMH) | >= 50,000 ops/s | **219,005 ops/s** (WAL group commit every 5 ms) | met (4.4x) |
| Single-node reads, 100-byte values, 4 threads (JMH) | >= 100,000 ops/s | **1,472,019 ops/s** (hits), 5,861,853 ops/s (misses) | met (14.7x) |
| 3-node cluster p99 write latency (localhost, Raft log fsynced) | < 20 ms | **14.62 ms** (workload A, 32 clients) | met |
| Leader failover | < 1 s | **325 / 362 / 726 ms** (3 rounds) | met |
| Acknowledged writes lost under crash + partition tests | 0 | **0** across 200 randomized fault seeds | met |
| Bloom filter false-positive rate | within 10% of theory | measured within 10% for n = 100,000, p = 1% (`BloomFilterTest`) | met |
| Line coverage, storage and raft | >= 80% | storage 91%, raft 92% | met |
| Largest class | <= 400 lines | enforced by Checkstyle `FileLength` | met |

## Storage engine (JMH)

`./gradlew :velokv-bench:jmh` (2 warm-up iterations of 3 s, 3 measured iterations of 5 s, 1 fork). Raw results: `velokv-bench/build/results/jmh/results.json`.

| Benchmark | What it measures | Throughput (ops/s) | 99.9% error |
|---|---|---|---|
| `LsmWriteBenchmark.put` (fsync `interval:5`) | put of a new key, WAL group commit, background flush + compaction | 219,005 | ± 78,286 |
| `LsmWriteBenchmark.put` (fsync `never`) | same without fsync | 231,514 | ± 31,241 |
| `LsmReadBenchmark.hit` (4 threads) | get of an existing key among 500,000 (SSTables, Bloom, block cache) | 1,472,019 | ± 2,103,833 |
| `LsmReadBenchmark.miss` (4 threads) | get of a missing key (Bloom filters reject without I/O) | 5,861,853 | ± 507,383 |
| `ComponentBenchmark.walAppend` | one WAL record append (no fsync) | 278,805 | ± 27,058 |
| `ComponentBenchmark.skipListGet` | lookup in a 1,000,000-entry skip list | 713,550 | ± 146,100 |
| `ComponentBenchmark.bloomProbe` | Bloom filter probe for an absent key | 1,905,879 | ± 245,304 |

Notes:
- Writes are serialized by one lock (single-writer skip list, ordered WAL), so they scale with the speed of one core; the 5 ms group-commit fsync costs only about 5% because the fsync runs on its own thread outside the write lock.
- The read "hit" error bar is wide because it is a 99.9% interval from only three iterations (1.54M, 1.54M and 1.34M ops/s); the slowest iteration was still 13x the target.
- Misses are about 4x faster than hits: the Bloom filters answer them from memory.

## 3-node cluster

`./gradlew :velokv-bench:clusterBenchmark` starts three nodes with four shards inside one JVM on localhost (clients run in the same JVM, so all of it shares 12 hardware threads), loads 10,000 records, warms up for 5 s, then runs YCSB-style workloads with 32 virtual-thread clients through the smart client. The Raft log is fsynced on every node (`raft.fsync=true`). Output: `velokv-bench/build/cluster-benchmark.txt`.

```
workload A, 32 client threads, 20.0 s
  throughput: 7,728 ops/s (154,571 ops, 0 errors)
  reads  p50 3.46 ms, p95 7.88 ms, p99 14.36 ms, max 86.21 ms (77,128 ops)
  writes p50 3.94 ms, p95 8.27 ms, p99 14.62 ms, max 82.62 ms (77,443 ops)

workload B, 32 client threads, 10.0 s
  throughput: 12,618 ops/s (126,205 ops, 0 errors)
  reads  p50 1.55 ms, p95 9.55 ms, p99 14.11 ms, max 32.38 ms (119,986 ops)
  writes p50 3.00 ms, p95 10.88 ms, p99 15.02 ms, max 32.66 ms (6,219 ops)

leader failover (write gap on shard 0 after killing its leader), 3 rounds: [362, 325, 726] ms
```

How to read it:
- A write is acknowledged after the leader and at least one follower have fsynced it, so write latency is dominated by two fsyncs plus two network hops.
- A linearizable read costs one ReadIndex heartbeat round (no disk write), which is why reads are faster than writes in workload B.
- Failover time is the longest gap between two successful writes to shard 0 while its leader is shut down. It includes the follower's election timeout (150-300 ms), pre-vote, the election, the new leader's no-op commit, and the client noticing and retrying. The 726 ms round hit a split pre-vote and needed a second timeout.

Run the same workloads against a real cluster (for example the Docker Compose one) with:

```bash
./gradlew :velokv-bench:run --args="--servers localhost:9091,localhost:9092,localhost:9093 --workload A --threads 32 --duration 30 --records 10000 --load"
```

## Correctness under faults

`./gradlew :velokv-raft:test --tests "*RandomizedFaultTest*"` writes `velokv-raft/build/fault-test-summary.txt`. Each of the 200 seeds runs a 5-node group with 5 clients for 20 s of virtual time while messages are dropped (up to 20%), delayed (up to 65 ms, which also reorders them), the network is partitioned, and nodes crash and restart; snapshots are taken every 40 entries so InstallSnapshot also runs under faults. The whole run takes about 20 seconds.

Every seed checks: the recorded history is linearizable (Wing & Gong checker), all replicas converge to identical data, and all logs agree on every committed entry.

```
Randomized fault test: 200 seeds passed
seed   1:  693 ops ok,  30 faults, PASS
seed   2:  512 ops ok,  30 faults, PASS
...
```

To check that the test can actually find bugs, two bugs were planted temporarily:

| Planted bug | Caught by |
|---|---|
| Leader answers reads without a ReadIndex round **and** never steps down when it loses its majority | `RandomizedFaultTest` (3 of 200 seeds fail with a stale read) |
| Leader answers reads without a ReadIndex round (check-quorum still on) | `ReadIndexTest.deposedLeaderCannotServeReadsWhilePartitioned`; the random test misses it because check-quorum shrinks the stale window to about 300 ms |

## Write, read and space amplification

See [amplification.md](amplification.md): write amplification 1.85 (2.85 including the WAL), space amplification 2.42, at most 7 SSTables per read before Bloom filtering, for an overwrite-heavy workload.

## Key distribution across shards

`./gradlew :velokv-proto:test --tests "*ConsistentHashRingTest*"` writes `velokv-proto/build/ring-distribution.txt`:

```
1,000,000 keys, 4 shards, 128 virtual nodes per shard
  shard 0 | #############################################      233,911
  shard 1 | #################################################  253,862
  shard 2 | #################################################  255,489
  shard 3 | ################################################## 256,738
  std dev = 3.74% of mean

1,000,000 keys, 4 shards, 1 virtual node per shard
  shard 0 | ################################################## 691,999
  shard 1 | #####                                              69,272
  shard 2 | #                                                  14,384
  shard 3 | ################                                   224,345
  std dev = 106.62% of mean
```
