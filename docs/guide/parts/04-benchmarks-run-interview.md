## 7. Benchmarks

Machine: AMD Ryzen 5 4600H (6 cores / 12 threads), 16 GB RAM, Windows 11, JDK 21.0.12, `-Xmx2g`. Absolute numbers will differ on other hardware; the commands make them reproducible.

### 7.1 Single node

![Single-node throughput](../images/chart-single-node.svg)

| Benchmark (JMH, 3 x 5 s after 2 x 3 s warm-up) | ops/s |
|---|---|
| put, 100-byte values, WAL group commit every 5 ms | 219,005 |
| put, no fsync | 231,514 |
| get, key exists, 4 threads, 500,000 keys in SSTables | 1,472,019 |
| get, key missing, 4 threads (Bloom filters answer) | 5,861,853 |
| WAL append (no fsync) | 278,805 |
| skip-list lookup among 1,000,000 keys | 713,550 |
| Bloom filter probe | 1,905,879 |

Reproduce: `./gradlew :velokv-bench:jmh` (results in `velokv-bench/build/results/jmh/results.json`).

### 7.2 Three-node cluster

![Cluster latency](../images/chart-cluster-latency.svg)

Three nodes with four shards inside one JVM on localhost, 32 virtual-thread clients through the smart client, Raft log fsynced on every node.

| Workload | Throughput | Write p50 / p95 / p99 | Read p50 / p95 / p99 |
|---|---|---|---|
| A (50% reads, 50% updates) | 7,728 ops/s | 3.94 / 8.27 / **14.62 ms** | 3.46 / 7.88 / 14.36 ms |
| B (95% reads, 5% updates) | 12,618 ops/s | 3.00 / 10.88 / 15.02 ms | 1.55 / 9.55 / 14.11 ms |

![Failover](../images/chart-failover.svg)

Failover is the longest gap between successful writes to shard 0 while its leader is shut down under load: 362, 325 and 726 ms. It includes the election timeout, pre-vote, the vote, the new leader's no-op commit and the client's retry; the 726 ms round needed a second election round.

Reproduce: `./gradlew :velokv-bench:clusterBenchmark` (report in `velokv-bench/build/cluster-benchmark.txt`).

### 7.3 Key distribution

![Ring distribution](../images/chart-ring.svg)

Reproduce: `./gradlew :velokv-proto:test --tests "*ConsistentHashRingTest*"`.

## 8. How to run locally and deploy for free

### 8.1 Docker (everything in one command)

```bash
git clone https://github.com/<you>/velokv.git && cd velokv
docker compose up -d --build                      # 3 nodes, dashboard, Prometheus, Grafana
docker compose run --rm cli put user:42 "Ada"     # CLI inside the cluster network
docker compose run --rm cli get user:42
docker compose run --rm cli cluster status
docker compose stop velokv-1                      # watch failover on http://localhost:8080
docker compose start velokv-1
docker compose down -v                            # stop and delete data
```

Dashboard http://localhost:8080, Grafana http://localhost:3000, Prometheus http://localhost:9090.

The dashboard during a test run (leaders, terms, commit and applied indexes per shard and replica):

![VeloKV dashboard](../images/dashboard.png)

The provisioned Grafana dashboard (throughput, latency by operation, Raft terms, leaders per node, commit lag, flushes, compaction):

![Grafana dashboard](../images/grafana.png)

### 8.2 From source (Windows PowerShell equivalents in brackets)

```bash
./gradlew build                                               # [.\gradlew.bat build]
./gradlew :velokv-server:installDist :velokv-client-cli:installDist
velokv-server/build/install/velokv-server/bin/velokv-server --config config/node1.properties
velokv-server/build/install/velokv-server/bin/velokv-server --config config/node2.properties
velokv-server/build/install/velokv-server/bin/velokv-server --config config/node3.properties
velokv-client-cli/build/install/velokv/bin/velokv put k v     # [...\bin\velokv.bat put k v]
```

### 8.3 Free deployment on Oracle Cloud

Full guide: `deploy/oracle/README.md`. In short:

1. Create an Always Free Ampere A1 VM (Ubuntu), open TCP 80 and 443 in the VCN security list **and** in the VM's iptables (`sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 443 -j ACCEPT`, then `sudo netfilter-persistent save`).
2. Install Docker (`curl -fsSL https://get.docker.com | sudo sh`), clone the repository, copy `deploy/oracle/.env.example` to `.env`.
3. Point a free DuckDNS subdomain at the VM; Caddy obtains HTTPS certificates automatically. gRPC stays inside the Docker network.
4. Tag a release (`git tag v1.0.0 && git push origin v1.0.0`): GitHub Actions tests, builds `amd64` + `arm64` images, pushes them to GHCR, and redeploys the VM over SSH using the `DEPLOY_HOST`, `DEPLOY_USER` and `DEPLOY_SSH_KEY` secrets.
5. Cron jobs: `keepalive.sh` hourly (Oracle may reclaim idle Always Free VMs) and `backup.sh` nightly to a block volume.

## 9. Interview preparation

### 9.1 The 60-second pitch

"I built VeloKV, a distributed key-value store in Java, with every core piece written from scratch. Each node stores data in an LSM-tree I implemented: a write-ahead log, a lock-free-read skip list, SSTables with Bloom filters and sparse indexes, and size-tiered compaction. Replication uses my own Raft implementation with pre-vote, fast log backup, snapshots and ReadIndex reads, so the store is linearizable and survives the loss of any minority of nodes. Keys are sharded across several Raft groups with a consistent-hash ring, and a smart client routes requests straight to each shard's leader. To prove it is correct I wrote a deterministic network simulator and a linearizability checker: 200 randomized fault scenarios with partitions, crashes and message loss pass with zero lost writes. A single node does 219,000 writes and 1.4 million reads per second, a 3-node cluster has a 14.6 ms p99 write latency with fsync, and failover takes about 350 ms. It runs on a free Oracle Cloud VM with Prometheus, Grafana and a live dashboard."

### 9.2 The 5-minute deep dive

1. **Problem (30 s).** A key-value store that stays correct (linearizable) and available when machines fail, on cheap hardware. CP in CAP terms: a shard without a majority stops accepting writes rather than diverging.
2. **Storage (60 s).** LSM-tree because Raft hands every replica a stream of writes, and LSM turns them into sequential I/O. Walk the write path (memtable, flush, SSTable layout, compaction) and the read path (memtable, Bloom filter, sparse index, block cache). Mention the age-adjacent compaction rule and the tombstone rule.
3. **Consensus (90 s).** Terms, randomized election timeouts, the up-to-date check, durable votes. AppendEntries with the log-matching check and fast backup. Figure 8: only current-term entries are committed by counting, so new leaders append a no-op. One event-loop thread per group, so the algorithm has no locks.
4. **Client semantics (45 s).** Exactly-once writes through (clientId, sequence) sessions stored in snapshots; linearizable reads through ReadIndex; leases as an option and why they depend on clocks.
5. **Scale-out (30 s).** Consistent hashing with 128 virtual nodes (3.7% imbalance), one Raft group per shard, smart client, scatter-gather scans.
6. **Proof (45 s).** Deterministic simulation, 200 fault seeds, the linearizability checker, and planted-bug runs showing the tests can fail. Benchmarks and what dominates latency (two fsyncs and two hops).

### 9.3 Whiteboard version

```
 client (hash ring + leader cache)
   |  put(k,v) -> shard = ring(k) -> leader of shard
   v
 +---------+    AppendEntries     +---------+
 | leader  | -------------------> |follower |   x3 replicas per shard
 | raft log|  <------ ack ------- |raft log |   commit = majority + current term
 +----+----+                      +----+----+
      | apply (in log order, exactly once via sessions)
      v
 +--------------------------------------------+
 | LSM: memtable(skip list) -> SSTables        |
 |      Bloom + sparse index + block cache     |
 |      size-tiered compaction, manifest       |
 +--------------------------------------------+
 reads: ReadIndex = commitIndex, heartbeat majority, wait applied, read local
```

### 9.4 Twenty likely questions with model answers

1. **Why an LSM-tree rather than a B-tree?** Writes become sequential appends and one sequential flush, ideal for a replicated write stream; SSTables are immutable, which makes snapshots and concurrency simple. The costs are read and space amplification, handled with Bloom filters, a block cache and compaction.

2. **What happens on a crash in the middle of a write?** The WAL (or Raft log) record has a length and CRC; replay stops at the first bad record, which can only be the torn tail, and truncates it. Nothing acknowledged is lost because acknowledgement waits for fsync (Raft log) on a majority.

3. **How do you size a Bloom filter?** m = -n ln p / (ln 2)^2 bits and k = (m/n) ln 2 hashes; 1% needs about 9.6 bits per key and 7 hashes. I derive the k probes from one 128-bit MurmurHash3 with double hashing and measured the false-positive rate within 10% of theory.

4. **Why can't the leader commit an old-term entry once it is on a majority?** Figure 8: a later leader that never saw it can still win and overwrite it. Counting is only safe for current-term entries; earlier ones are committed with them. A new leader appends a no-op so this happens immediately.

5. **How does a node decide whether to vote?** It has not voted for someone else in this term, and the candidate's log is at least as up to date: higher last term, or the same last term and an index at least as large. The vote is fsynced before the reply.

6. **What is pre-vote for?** A node partitioned away keeps timing out and would bump its term; when it returns, its huge term forces the healthy leader to step down. With pre-vote it first asks whether peers would vote; they refuse while they hear from a leader, so its term never runs away.

7. **How are reads linearizable without going through the log?** ReadIndex: record commitIndex, confirm leadership with a heartbeat round acknowledged by a majority (tagged with a round number so older replies do not count), wait until applied, read locally. The new leader also waits until its no-op is committed.

8. **When would you use leases instead?** When read latency matters more than tolerance for clock problems. The lease lasts 90% of the minimum election timeout after a majority-acknowledged heartbeat and is safe only with bounded drift and no long pauses; that is why it requires pre-vote and is off by default.

9. **How do you guarantee exactly-once writes?** Each client tags writes with (clientId, sequence) and reuses the tag on retries. The state machine keeps the result of recent sequences per client (a window, because a client can have several requests in flight) and returns the stored result for a duplicate. Sessions are part of snapshots and evicted deterministically.

10. **What happens to the log over time?** Every 10,000 applied entries a snapshot of the state machine is written (the immutable SSTables plus sessions) and the log prefix is discarded. Followers that fall behind the discarded prefix get the snapshot in chunks.

11. **How does a lagging follower catch up?** Its AppendEntries fails with a conflict hint; the leader jumps back a term at a time. If the needed entries are already compacted away, the leader sends InstallSnapshot, then resumes normal replication.

12. **Why one thread per Raft group?** Raft's invariants span several fields (term, vote, role, log). An event loop removes all locking from the algorithm and makes it deterministic so a simulator can replay failures from a seed. More shards use more cores.

13. **How do you test a distributed system?** Deterministic simulation: virtual time, seeded randomness, a network that drops, delays, reorders and partitions, crash/restart of nodes. Record client histories and check linearizability, convergence and log matching for 200 seeds. Then plant bugs to prove the test can fail.

14. **How does the linearizability checker work?** Split by key; DFS over operations that may legally go next (invoked before every pending response, output accepted by the register model); remove them from an event list, backtrack on dead ends; memoize (linearized set, state). Unknown-outcome writes may or may not take effect.

15. **Why consistent hashing with virtual nodes?** Even load (3.7% std dev with 128 vnodes vs 107% with one) and minimal movement when shards are added (about 1/(N+1) of keys). The downside is that range scans must ask every shard.

16. **Smart client or placement service?** The smart client saves a hop and a component; redirects carry the leader address so its cache self-corrects. A placement service would be needed for dynamic shard moves or many clients you do not control.

17. **What limits write throughput per shard?** The single leader and the per-batch fsync. Group commit amortizes fsync across concurrent writes; pipelining AppendEntries and more shards would raise it further.

18. **What dominates write latency in the cluster?** Two fsyncs (leader and one follower) plus two network hops, then the apply. That gives a median under 4 ms and a p99 of 14.6 ms on a laptop with three nodes in one JVM.

19. **How do compaction and reads interact safely?** Readers pin an immutable Version (lock-free reference count). Compaction installs a new Version and marks old tables obsolete; files are closed and deleted only when the last reader releases them.

20. **What would you change for production?** Membership changes (joint consensus), leadership balancing across nodes, leveled compaction for read-heavy data, prefix compression, TLS and authentication, per-shard placement on node subsets, and range sharding with splits for efficient scans.

### 9.5 Scaling to Google size

**10x (tens of nodes, about 1 TB).**
- Place each shard on 3 of N nodes instead of on every node (placement table, still driven by the ring), and add joint-consensus membership changes to move replicas.
- Balance leadership across nodes (leadership transfer), pipeline AppendEntries, batch across shards on the same node pair.
- Leveled compaction and prefix compression to cut read and space amplification; rate-limit compaction.

**100x (hundreds of nodes, about 100 TB, multiple zones).**
- Range sharding with automatic split and merge (like Bigtable tablets / CockroachDB ranges) and a highly available metadata service (itself a Raft group) instead of a fixed ring, so scans touch few shards and hot ranges can split.
- Replicas spread across failure domains (zones); follower reads with closed timestamps for read-heavy workloads.
- Separate storage on SSD and object storage for cold SSTables; snapshots streamed as files, not through one RPC.

**1000x (thousands of nodes, petabytes, global).**
- Spanner-style design: many Paxos/Raft groups placed by a placement driver, multi-region replicas, TrueTime-like bounded clock uncertainty to give external consistency and lock-free snapshot reads across shards.
- Distributed transactions across shards (two-phase commit over consensus groups).
- Disaggregated storage (Colossus-like) so replicas share durable storage and compute scales independently; automated rebalancing, quotas, multi-tenancy, and continuous fault injection in production.

## 10. Resume bullets and LinkedIn post

### 10.1 Resume bullets (pick one option)

**Option A: systems depth**
- Built VeloKV, a distributed linearizable key-value store in Java 21, implementing Raft (pre-vote, fast log backup, snapshots, ReadIndex) and an LSM-tree storage engine (WAL, skip list, SSTables, Bloom filters, compaction) from scratch.
- Sharded data across 4 Raft groups per node with a consistent-hash ring (128 virtual nodes, 3.7% load imbalance) and a smart client that routes directly to shard leaders.
- Reached 219K writes/s and 1.47M reads/s per node and 14.6 ms p99 write latency on a 3-node cluster with sub-second (325-726 ms) leader failover.

**Option B: correctness focus**
- Designed and implemented a fault-tolerant, strongly consistent key-value store (Raft + LSM-tree, Java 21, gRPC) with exactly-once writes via client sessions and linearizable reads via ReadIndex.
- Built a deterministic network simulator and a Wing & Gong linearizability checker; 200 randomized fault scenarios (loss, partitions, crashes) pass with zero lost acknowledged writes, and planted bugs are caught.
- Maintained 91-92% line coverage across 341 tests with property-based testing (jqwik), JMH benchmarks and CI quality gates.

**Option C: end-to-end ownership**
- Delivered VeloKV end to end: storage engine, consensus, sharding, gRPC API, CLI and Spring Boot dashboard, documented in 12 architecture decision records.
- Instrumented every layer with Micrometer and Prometheus (Raft term, commit lag, compaction bytes, latency histograms) and Grafana dashboards; shipped multi-arch (amd64/arm64) Docker images via GitHub Actions to GHCR.
- Deployed a 3-node cluster for free on Oracle Cloud with Docker Compose, Caddy automatic HTTPS and automated SSH deploys, backups and keep-alive.

### 10.2 LinkedIn post draft

> How does a database stay correct when servers crash in the middle of a write?
>
> I spent the last weeks finding out by building **VeloKV**, a distributed key-value store in Java 21, with every core piece written from scratch:
>
> - an **LSM-tree** storage engine: write-ahead log, skip list, SSTables, Bloom filters, compaction
> - the **Raft** consensus algorithm: elections with pre-vote, log replication, snapshots, linearizable reads
> - **sharding** with a consistent-hash ring and a smart client that talks straight to each shard's leader
>
> The part I learned most from was testing. I wrote a deterministic network simulator that drops, delays and reorders messages, partitions the network and crashes nodes, plus a linearizability checker for the recorded histories. 200 random fault scenarios pass with zero lost writes. Then I planted bugs on purpose, and found that my first fault test could not catch an obvious one; fixing the test mattered as much as fixing the code.
>
> Numbers on a laptop: 219K writes/s and 1.47M reads/s per node, 14.6 ms p99 write latency on a 3-node cluster with fsync, about 350 ms failover.
>
> It runs on a free Oracle Cloud VM with a live dashboard, Prometheus and Grafana. Code, design decisions and a full build guide: [link]
>
> #distributedsystems #java #raft #databases #softwareengineering

## 11. Glossary and further reading

### 11.1 Glossary

| Term | Meaning |
|---|---|
| Linearizability | every operation appears to happen at one instant between its call and its response, consistent with a single copy of the data |
| Raft term | a logical clock; at most one leader per term |
| Commit index | highest log index known to be stored on a majority (and safe to apply) |
| Quorum / majority | more than half of the voting members |
| Log Matching | if two logs agree on an index and term, they agree on all earlier entries |
| Pre-vote | a dry-run election that does not change terms |
| Check-quorum | a leader steps down if it cannot reach a majority |
| ReadIndex | linearizable read: confirm leadership with a heartbeat round, read once applied |
| Lease read | read without a round trip while a time-based leadership lease holds |
| Snapshot | a compact copy of the state machine at a log index, letting the log prefix be discarded |
| Memtable | in-memory sorted write buffer of the LSM-tree |
| SSTable | immutable sorted file of key-value entries |
| Tombstone | marker for a deleted key, kept until compaction can drop it |
| Compaction | merging SSTables to remove old versions and bound the number of files |
| Write / read / space amplification | disk bytes per user byte / files per read / disk bytes per live byte |
| Bloom filter | bit array answering "definitely not present" or "maybe present" |
| Sparse index | one index entry per data block, small enough to keep in memory |
| Consistent hashing | key placement on a hash ring so resizing moves few keys |
| Virtual node | one of many ring points belonging to the same shard |
| Group commit | one fsync covering many concurrent writes |
| Deterministic simulation | running a distributed system on virtual time with seeded randomness so failures replay exactly |

### 11.2 Further reading

- Diego Ongaro and John Ousterhout, "In Search of an Understandable Consensus Algorithm (Extended Version)", 2014. Figure 2 and Figure 8 especially.
- Diego Ongaro, "Consensus: Bridging Theory and Practice", PhD thesis, 2014. Pre-vote (9.6), client sessions (6.3), ReadIndex and leases (6.4).
- Fay Chang et al., "Bigtable: A Distributed Storage System for Structured Data", OSDI 2006.
- James C. Corbett et al., "Spanner: Google's Globally-Distributed Database", OSDI 2012.
- Patrick O'Neil et al., "The Log-Structured Merge-Tree (LSM-Tree)", Acta Informatica, 1996.
- Martin Kleppmann, *Designing Data-Intensive Applications*: chapter 3 (storage and retrieval), 5 (replication), 6 (partitioning), 9 (consistency and consensus).
- Maurice Herlihy and Jeannette Wing, "Linearizability: A Correctness Condition for Concurrent Objects", 1990; Gavin Lowe, "Testing for Linearizability", 2017.
- Burton Bloom, "Space/Time Trade-offs in Hash Coding with Allowable Errors", 1970.
- David Karger et al., "Consistent Hashing and Random Trees", STOC 1997; Giuseppe DeCandia et al., "Dynamo: Amazon's Highly Available Key-value Store", SOSP 2007.
- William Pugh, "Skip Lists: A Probabilistic Alternative to Balanced Trees", 1990.
