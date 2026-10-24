# VeloKV Build Guide

**A distributed, linearizable key-value store in Java 21: LSM-tree storage, Raft consensus and consistent-hash sharding, all written from scratch.**

## 1. Executive summary

### 1.1 What

VeloKV is a key-value database that runs as a cluster of nodes. Clients `PUT`, `GET`, `DELETE`, `SCAN` and `CAS` (compare-and-set) byte keys and values over gRPC or with the `velokv` command-line tool. Data is split into shards; every shard is replicated on three nodes with the Raft consensus algorithm; every replica stores its data in a log-structured merge-tree (LSM-tree).

### 1.2 Why

The project rebuilds, at small scale, the core ideas behind Google Bigtable and Spanner, Amazon DynamoDB, etcd and CockroachDB:

- how a single machine writes fast and survives crashes (write-ahead logging, LSM-trees, Bloom filters, compaction);
- how several machines agree on one order of writes and keep serving when some fail (Raft);
- how to stay strongly consistent (linearizable) instead of eventually consistent;
- how to spread load across machines (sharding with consistent hashing);
- how to prove all of that works under failures (deterministic simulation, linearizability checking).

Nothing in the storage engine, Raft, the hash ring or the checker comes from a library.

### 1.3 Results

Measured on one laptop (AMD Ryzen 5 4600H, 16 GB RAM, Windows 11, JDK 21). Section 7 shows how to reproduce every number.

| Requirement | Target | Measured | Status |
|---|---|---|---|
| Single-node writes, 100-byte values (JMH) | >= 50,000 /s | **219,005 /s** | 4.4x target |
| Single-node reads, 4 threads (JMH) | >= 100,000 /s | **1,472,019 /s** | 14.7x target |
| 3-node p99 write latency, localhost, fsync on | < 20 ms | **14.62 ms** | met |
| Leader failover | < 1 s | **325 / 362 / 726 ms** | met |
| Acknowledged writes lost under crashes and partitions | 0 | **0** in 200 randomized seeds | met |
| Bloom filter false-positive rate vs theory | within 10% | **within 10%** (n = 100,000, p = 1%) | met |
| Line coverage of storage and raft | >= 80% | **91% / 92%** | met |
| Largest class | <= 400 lines | enforced by Checkstyle | met |
| Automated tests | | **341**, all passing | |

### 1.4 What is in the repository

| Module | Contents |
|---|---|
| `velokv-storage` | WAL, skip-list memtable, SSTables, Bloom filter, LRU block cache, size-tiered compaction, manifest, LSM engine |
| `velokv-raft` | Raft: election with pre-vote, replication with fast backup, commit rule, ReadIndex and leases, snapshots; test fixtures: deterministic simulator and linearizability checker |
| `velokv-proto` | gRPC/protobuf contract and the consistent-hash ring shared by client and server |
| `velokv-server` | gRPC server, KV state machine with exactly-once sessions, multi-Raft sharding, metrics |
| `velokv-client-cli` | `velokv` CLI and the smart client library |
| `velokv-dashboard` | Spring Boot dashboard with live leader, term, commit index, health, ops/s and p99 |
| `velokv-bench` | JMH benchmarks, YCSB-style load generator, cluster benchmark |
| `deploy/`, `docker-compose.yml`, `.github/` | Docker images, Prometheus, Grafana, Caddy, CI and release pipelines, Oracle Cloud guide |

## 2. Architecture

### 2.1 Component view

![Component view](images/component.png)

A client hashes each key onto a consistent-hash ring to find its shard, and sends the request straight to that shard's leader. Every node runs one Raft group per shard (by default 4 shards on 3 nodes, so each node hosts 4 replicas). Each Raft group owns its own log, its own KV state machine and its own LSM engine. Raft RPCs between nodes share one gRPC channel per peer.

| Component | Responsibility |
|---|---|
| Smart client | Downloads shard count, virtual nodes, node addresses and leader hints once; routes each key to its shard leader; follows `NOT_LEADER` redirects; retries with the same client id and sequence. |
| gRPC server | Validates input, enforces deadlines, maps errors to status codes with routing hints in trailers. Handlers run on virtual threads. |
| RaftBackend | Maps a key to its shard with the hash ring; rejects requests that name the wrong shard. |
| RaftNode | Leader election, replication, commit, snapshots, ReadIndex. One event-loop thread per group, plus an apply thread. |
| KV state machine | Applies committed `PUT` / `DELETE` / `CAS` commands; drops duplicate retries via client sessions; snapshots itself as SSTable files. |
| LsmEngine | Memtable, SSTables with Bloom filters and sparse indexes, LRU block cache, size-tiered compaction, manifest. |
| Metrics | Micrometer meters exported at `/metrics`; `/health` for containers; node metrics in `ClusterStatus` for the dashboard. |

### 2.2 Write path

![Write path](images/write-path.png)

1. The leader batches concurrent proposals, appends them to its Raft log and fsyncs once for the whole batch (group commit).
2. It sends `AppendEntries` to the followers; each checks that its log matches the leader's at `prevLogIndex`, appends, fsyncs and answers.
3. When a majority holds an entry **from the leader's current term**, the leader advances `commitIndex` (the Figure 8 rule).
4. The apply thread hands the command to the KV state machine, which consults the client's session (duplicate retries return the stored result) and writes to the LSM engine.
5. The client gets its answer only after its command was applied.

### 2.3 Read path

![Read path](images/read-path.png)

Reads never touch the Raft log. The leader records `readIndex = commitIndex`, confirms with a heartbeat round that a majority still follows it, waits until its state machine has applied up to `readIndex`, then reads locally. Inside the LSM engine the read checks the active memtable, the immutable memtable, then SSTables newest to oldest; per SSTable it checks the key range and the Bloom filter (no I/O), binary-searches the sparse index (no I/O) and reads at most one 4 KB block (or hits the block cache).

### 2.4 Raft roles

![Raft roles](images/raft-states.png)

A follower that hears nothing from a leader for a random 150-300 ms first runs a **pre-vote**: it asks whether peers would vote for it, without anyone changing their term. Peers refuse while they still hear from a live leader. Only with a majority of pre-votes does it become a candidate, increment its term and request real votes. A leader sends heartbeats every 50 ms and steps down if it sees a higher term or loses contact with a majority (check-quorum).

### 2.5 Inside the LSM engine

![LSM engine](images/lsm.png)

Writes go to a skip-list memtable (and, in standalone mode, to a WAL first; in cluster mode the Raft log plays that role). A full memtable is frozen and flushed to an immutable SSTable by a background thread. A second background thread merges runs of similar-sized SSTables with a k-way merge. The manifest records which SSTables are live, so every flush and compaction is atomic across crashes.

## 3. Step-by-step build log

Each phase ended with a full build, all tests green, an entry in `docs/LEARNING_LOG.md` and one conventional commit. Run any phase's tests with the command in its "How to test" line; `./gradlew build` runs everything.

### 3.1 Phase 0: project setup

**Goal:** an empty multi-module build that formats, checks, tests and runs in CI.

**Files:** `settings.gradle.kts`, `build.gradle.kts`, `gradle/libs.versions.toml`, one `build.gradle.kts` per module, `config/checkstyle/checkstyle.xml`, `.github/workflows/ci.yml`, `docs/architecture.md`, `docs/adr/ADR-000-why-lsm-and-raft.md`.

**How it works:** the root build applies Java 21, Spotless (google-java-format), Checkstyle and JaCoCo to every module. Hand-written modules compile with `-Werror`. Checkstyle enforces a 400-line file limit and has no Javadoc rules, because every method carries a one-line `//` comment instead. Storage and raft fail the build below 80% line coverage.

```kotlin
// Modules that must keep at least 80% line coverage.
val coveredModules = setOf("velokv-storage", "velokv-raft")
...
violationRules { rule { limit { counter = "LINE"; minimum = "0.80".toBigDecimal() } } }
```

**How to test:** `./gradlew build`.

**What can go wrong:** the version-catalog accessor `libs` is not visible inside `subprojects {}` (keep a top-level reference); Spotless on Windows wants CRLF unless line endings are pinned to LF; a pipe in a shell script can hide Gradle's exit code (`scripts/verify.sh` uses `pipefail`).

### 3.2 Phase 1: write-ahead log and skip-list memtable

**Goal:** single-node put / get / delete that survives a crash.

**Files:** `storage/wal/{WalRecord, WalSegment, WriteAheadLog, FsyncPolicy}`, `storage/memtable/{SkipList, MemTable}`, `storage/engine/LsmEngine`.

**How it works:** every record is `[length][crc32c][type, sequence, key, value]`. Replay reads records in order and stops at the first torn or corrupt one, which can only be at the tail of the newest segment (older segments were fsynced when rotated), so it is truncated there; damage anywhere else is reported as corruption. Three fsync policies trade durability for speed: `Always`, `EveryInterval(ms)` (group commit) and `Never` (ADR-001).

The skip list gives readers lock-free access while one writer (serialized by the engine's lock) inserts: a node is fully built before it is published, bottom level first, through volatile writes.

```java
Node<V> node = new Node<>(key, value, lvl);
for (int i = 0; i < lvl; i++) {
  node.next.set(i, update[i].next.get(i));   // fill the new node's pointers first
}
for (int i = 0; i < lvl; i++) {
  update[i].next.set(i, node);               // then publish it, level 0 first
}
```

**How to test:** `./gradlew :velokv-storage:test --tests "*WriteAheadLogTest*" --tests "*SkipList*" --tests "*CrashReplay*"`. Includes a jqwik property test comparing the skip list with `TreeMap`, a torn-tail test and a crash-without-close test.

**What can go wrong:** comparing keys as signed bytes (0xFF sorts before 0x01); closing a stream from `Channels.newInputStream` also closes the channel; silently skipping a bad record in an older segment would lose data.

### 3.3 Phase 2: SSTables, Bloom filters and flushing

**Goal:** data larger than memory, with fast negative lookups.

**Files:** `storage/common/MurmurHash3`, `storage/bloom/BloomFilter`, `storage/sstable/{BlockBuilder, BlockReader, SparseIndex, Footer, SSTableWriter, SSTableReader}`, `storage/engine/MemTableFlusher`.

**How it works:** an SSTable is `[4 KB data blocks][index block][bloom block][meta block][48-byte footer]`; every block ends with a CRC32C (ADR-002). It is written to a temp file, fsynced and renamed atomically. The Bloom filter is sized from the expected key count n and false-positive rate p, and uses double hashing over one MurmurHash3 call:

```java
long m = -n * ln(p) / (ln 2)^2;     // optimalBits
int k = round(m / n * ln 2);        // optimalHashes
long combined = h[0];
for (int i = 0; i < k; i++) {       // probe i = h1 + i * h2 (mod m)
  long bit = (combined & Long.MAX_VALUE) % m;
  ...
  combined += h[1];
}
```

A full memtable is frozen (writes go to a fresh one) and flushed by a background thread; if a second memtable fills before the first is flushed, writers wait (back-pressure).

**How to test:** `./gradlew :velokv-storage:test --tests "*BloomFilterTest*" --tests "*SSTableTest*" --tests "*FlushTest*"`. The Bloom test inserts 100,000 keys, probes 1,000,000 others and checks the measured rate is within 10% of `(1 - e^(-kn/m))^k`.

**What can go wrong:** trimming the WAL before the SSTable is durable and listed; a reader seeing a half-written SSTable (prevented by temp file + rename).

### 3.4 Phase 3: compaction, block cache and manifest

**Goal:** keep the number of files bounded, reclaim space, cache hot blocks, and make multi-file changes atomic.

**Files:** `storage/iterator/{KvIterator, MergingIterator, TombstoneFilteringIterator}`, `storage/compaction/{SizeTieredStrategy, Compactor}`, `storage/cache/LruBlockCache`, `storage/manifest/{Manifest, VersionEdit}`, `storage/engine/{Version, StateHolder, BackgroundJobs, Recovery}`.

**How it works:** the k-way merge keeps one cursor per source in a min-heap ordered by key and then by source age; when a key is emitted, older copies in other sources are skipped. Compaction merges a contiguous (age-adjacent) run of similar-sized tables (ADR-007) and drops tombstones only when the run includes the oldest table. The manifest is an append-only log of edits; an edit is fsynced before the new table set becomes visible, and anything the manifest does not list is deleted at startup. Readers pin the current `Version` with a lock-free reference count so compaction never deletes a file under them.

```java
boolean tryRef() {                    // "increment unless zero"
  while (true) {
    int r = refs.get();
    if (r == 0) return false;         // a dead Version can never be revived
    if (refs.compareAndSet(r, r + 1)) return true;
  }
}
```

**How to test:** `./gradlew :velokv-storage:test`. `LsmEnginePropertyTest` runs random puts, deletes, CAS, scans, flushes, compactions and restarts against a `TreeMap` model.

**What can go wrong:** merging non-adjacent tables lets stale data shadow newer data; dropping a tombstone too early resurrects deleted keys; deleting a file while a scan still reads it.

### 3.5 Phase 4: gRPC API and CLI on one node

**Goal:** talk to the engine over the network and from a terminal.

**Files:** `velokv-proto/src/main/proto/{kv, raft, admin, command}.proto`, `server/api/{KvServiceImpl, AdminServiceImpl, GrpcErrors, DeadlineInterceptor, RoutingException}`, `server/VeloKvServer`, `client-cli/cli/**`.

**How it works:** handlers run on virtual threads (ADR-009). Every call gets a deadline (a default one if the client sets none; expired calls are rejected before any work). Errors become status codes; routing hints travel in trailers (`velokv-error`, `velokv-leader`, `velokv-shard`). Shutdown stops accepting calls, waits for in-flight calls, then closes storage.

**How to test:** `./gradlew :velokv-server:test --tests "*KvServiceImplTest*" --tests "*GracefulShutdown*"` and `./gradlew :velokv-client-cli:test`.

**What can go wrong:** requests without deadlines hanging forever; tests that match coloured CLI output exactly.

### 3.6 Phase 5: Raft leader election

**Goal:** exactly one leader per term; a new leader after a crash.

**Files:** `raft/{RaftNode, ElectionHandler, RaftConfig}`, `raft/log/{RaftLog, LogFile, HardStateStore}`, `raft/time/{RaftScheduler, EventLoop}`, test fixtures `raft/sim/{SimClock, SimNetwork, SimCluster}`.

**How it works:** term and vote are saved atomically (temp file, fsync, rename) before any reply. A vote is granted only to a candidate whose log is at least as up to date:

```java
boolean isCandidateLogUpToDate(long lastLogTerm, long lastLogIndex) {
  long myTerm = node.log.lastTerm();
  return lastLogTerm > myTerm || (lastLogTerm == myTerm && lastLogIndex >= node.log.lastIndex());
}
```

All of a group's state changes run on one event-loop thread (ADR-003), which also lets the deterministic simulator run whole clusters from a seed (ADR-010).

**How to test:** `./gradlew :velokv-raft:test --tests "*LeaderElectionTest*"` (one leader for 1, 3 and 5 nodes; re-election; stale logs cannot win; no two leaders in one term over 100 crash-heavy seeds; pre-vote protects a healthy leader from a returning partitioned node).

**What can go wrong:** replying before the vote is durable (double voting after a crash); comparing logs by length instead of last term first.

### 3.7 Phase 6: log replication, exactly-once and ReadIndex

**Goal:** replicate commands, commit safely, apply in order, deduplicate retries, serve linearizable reads.

**Files:** `raft/{ReplicationHandler, ProposalBatcher, Applier, ReadIndexHandler, FollowerProgress}`, `server/statemachine/{KvStateMachine, SessionTable}`, `server/transport/{GrpcRaftTransport, RaftServiceImpl, PeerChannels}`, `server/cluster/{RaftGroup, RaftBackend}`.

**How it works:** followers that reject `AppendEntries` return the conflicting term and its first index, so the leader skips a whole term per round trip (fast backup). The commit rule:

```java
long majorityIndex = matches[matches.length - quorum];     // sorted match indexes
if (majorityIndex > commitIndex
    && log.termAt(majorityIndex) == currentTerm) {          // Figure 8: current term only
  commitIndex = majorityIndex;
}
```

Every write carries `(clientId, sequence)`; the session table returns the stored result for a retry. ReadIndex tags heartbeats with a round number so an older in-flight reply cannot confirm a newer read (ADR-004). In cluster mode the LSM engine runs without its WAL: the Raft log is the write-ahead log (ADR-005).

**How to test:** `./gradlew :velokv-raft:test --tests "*ReplicationTest*" --tests "*CommitRuleTest*" --tests "*ReadIndexTest*"` and `./gradlew :velokv-server:test --tests "*ClusterIntegrationTest*"` (three real gRPC nodes, redirects, leader failover).

**What can go wrong:** committing an old-term entry by counting replicas; a follower setting `commitIndex` past the entries it actually received from this leader; gRPC reconnect backoff keeping a restarted peer unreachable for seconds (fixed with `resetConnectBackoff`).

### 3.8 Phase 7: snapshots and recovery

**Goal:** bound the log, catch up lagging followers, restart quickly.

**Files:** `raft/snapshot/{SnapshotStore, FileSnapshotStore, MemorySnapshotStore}`, `raft/SnapshotHandler`, `server/statemachine/SnapshotArchive`, `LsmEngine.withCheckpoint / ingest`.

**How it works:** every `snapshot.threshold` applied entries, the apply thread flushes the memtable, pins the immutable SSTables and streams them plus the session table into a snapshot; the event thread then discards the log prefix. A follower whose `nextIndex` falls inside the discarded prefix receives the snapshot in 512 KB `InstallSnapshot` chunks. On restart, a node restores its newest snapshot and replays the log after it. The snapshot is labelled on the apply thread with the index the state machine actually holds, because several apply batches can be queued at once.

**How to test:** `./gradlew :velokv-raft:test --tests "*SnapshotTest*"` and `./gradlew :velokv-server:test --tests "*SnapshotRecoveryTest*"` (lagging follower over real gRPC, then a full-cluster restart).

**What can go wrong:** forgetting the session table in the snapshot (a retry after an install would be applied twice); labelling a snapshot with the event loop's `lastApplied` instead of the state machine's real index.

### 3.9 Phase 8: sharding

**Goal:** split the key space so leadership and load spread across nodes.

**Files:** `velokv-proto/.../routing/ConsistentHashRing`, `RaftBackend` (one group per shard), `client-cli/client/{ShardRouter, VeloKvClient}`.

**How it works:**

```java
public int shardFor(byte[] key) {
  Map.Entry<Long, Integer> e = ring.ceilingEntry(MurmurHash3.hash64(key));
  return (e != null ? e : ring.firstEntry()).getValue();   // wrap around the ring
}
```

Each shard sits at 128 points on the ring. The smart client builds the same ring from `ClusterConfig` (ADR-006), caches leaders, follows `NOT_LEADER` hints, refreshes on `WRONG_SHARD`, and fans `SCAN` out to every shard (hash sharding destroys key order, ADR-008).

**How to test:** `./gradlew :velokv-proto:test` (distribution histogram, 1/(N+1) movement on resize) and `./gradlew :velokv-client-cli:test --tests "*ShardedClusterTest*"` (3 nodes x 4 shards, node loss).

**What can go wrong:** client and server building different rings (keep the ring in the shared contract module); expecting range scans to stay cheap.

### 3.10 Phase 9: correctness testing and benchmarks

**Goal:** show the system stays correct under faults, and measure it.

**Files:** test fixtures `raft/check/{LinearizabilityChecker, History, RegisterModel, Operation}`, `raft/sim/SimClient`, `raft/RandomizedFaultTest`, `velokv-bench/**`.

**How it works:** 200 seeds each run a 5-node group with 5 clients for 20 virtual seconds under message loss, delay, reordering, partitions, crashes and frequent snapshots. Each history is checked with the Wing & Gong search plus memoization; replicas must converge and logs must agree on committed entries. Benchmarks use JMH for the engine and a YCSB-style generator for the cluster.

**How to test:** `./gradlew :velokv-raft:test --tests "*RandomizedFaultTest*"`, `./gradlew :velokv-bench:jmh`, `./gradlew :velokv-bench:clusterBenchmark`.

**What can go wrong:** a fault test that cannot fail. The first version did not catch a planted stale-read bug because a simulated proposal to a stuck leader never timed out; per-attempt virtual timeouts fixed it. Many "unknown outcome" operations blow up the checker's search; retrying until success keeps them rare.

### 3.11 Phase 10: production readiness

**Goal:** observable, containerized, deployable for free.

**Files:** `server/metrics/{VeloKvMetrics, MetricsHttpServer, HealthProbe}`, `velokv-dashboard/**`, `velokv-server/Dockerfile`, `velokv-dashboard/Dockerfile`, `docker-compose.yml`, `deploy/{prometheus, grafana, caddy, oracle}`, `.github/workflows/release.yml`.

**How it works:** Micrometer meters (`raft_term`, `raft_commit_lag`, `flush_count`, `compaction_bytes`, `velokv_request_seconds` histograms, ...) are served at `/metrics`; Prometheus scrapes them and a provisioned Grafana dashboard shows them. The dashboard polls `ClusterStatus` every second and pushes updates to the browser over server-sent events. Images are multi-stage: the build stage runs on the builder's native platform (`--platform=$BUILDPLATFORM`), only the JRE stage is per-architecture, so `linux/amd64` and `linux/arm64` builds never run Gradle under emulation.

**How to test:** `./gradlew :velokv-server:test --tests "*MetricsEndpointTest*"`, `docker compose up -d --build`, then open http://localhost:8080 and http://localhost:3000.

**What can go wrong:** two test servers in one JVM fighting over the metrics port (tests use port 0); node addresses inside Docker not resolving from the host (use `docker compose run --rm cli`); a compaction queued just before shutdown failing with "engine is closed" (found by the JMH run and fixed: background jobs stop scheduling once shutdown begins). Recreating containers in the Docker end-to-end test swapped two nodes' IPs; cached channels and the JVM's 30 s DNS cache then sent one node's traffic to another, which the dashboard showed as mislabelled nodes and which, for Raft, could credit an acknowledgement to the wrong follower. Every Raft RPC now names its target node and a mismatch is refused (ADR-011).

### 3.12 Phase 11: documentation

`docs/guide/VeloKV_Build_Guide.md` (this file) is assembled from `docs/guide/parts/`, diagrams are rendered from `docs/guide/diagrams/*.mmd` with `npx @mermaid-js/mermaid-cli`, charts are drawn by `scripts/charts.py`, and `scripts/build_guide_pdf.py` converts everything to `docs/guide/VeloKV_Build_Guide.pdf` with headless Chrome.

## 4. Concept deep dives

### 4.1 LSM-tree

A B-tree updates pages in place, so every write is a random disk write. A log-structured merge-tree turns writes into sequential I/O: writes go to an in-memory sorted buffer (the memtable); a full memtable is written out once, sequentially, as an immutable sorted file (an SSTable); background compaction merges SSTables. The price is paid on reads (several files may need checking) and in space (old versions linger until compaction). Bloom filters, sparse indexes and a block cache make reads cheap again.

The three costs, measured for VeloKV on an overwrite-heavy workload (`docs/amplification.md`):

| Cost | Definition | VeloKV |
|---|---|---|
| Write amplification | disk bytes written / user bytes written | 1.85 (2.85 including the WAL) |
| Read amplification | files examined per point read | at most 7 SSTables before Bloom filtering; about 1 block read for a hit |
| Space amplification | disk bytes / live data bytes | 2.42 |

### 4.2 Write-ahead log

A change is appended to a log and made durable before it is applied in memory, so a crash can be undone by replaying the log. Two subtleties matter:

- **Durability is about fsync, not write.** `write()` only reaches the OS page cache. VeloKV offers `Always` (fsync per write), `EveryInterval(5 ms)` (group commit; the fsync runs on its own thread outside the write lock, which is why it costs only about 5% in JMH) and `Never`.
- **Torn writes.** A crash in the middle of an append leaves a partial record at the tail. Each record has a length and a CRC32C; replay stops at the first record that fails, and truncates there. Because segments are fsynced when they rotate, a bad record in an older segment cannot be a torn write; it is real corruption and is reported.

In cluster mode the Raft log is the write-ahead log of the replicated state machine, so the LSM engine runs without its own WAL (ADR-005).

### 4.3 Skip list

A sorted linked list with "express lanes": every node is on level 0; with probability p = 0.25 it is also on level 1, with p^2 on level 2, and so on (capped at 16). Search starts at the top level and drops down when the next node would overshoot.

- Expected cost: O(log n) per search and insert, about log base 4 of n levels with about 4/3 nodes visited per level. Space: about 1.33 pointers per node.
- Why not a balanced tree? Inserts touch only a few neighbouring pointers and never rebalance, which makes concurrent access simple. VeloKV has one writer (the engine's write lock orders writes anyway) and lock-free readers: a new node is fully built before it is linked in, bottom level first, through volatile writes in an `AtomicReferenceArray`.

### 4.4 Bloom filter math

A bit array of m bits and k hash functions. `add` sets k bits; `mightContain` answers "definitely not" if any of the k bits is 0, otherwise "maybe". There are no false negatives.

After inserting n keys, the probability that a given bit is still 0 is (1 - 1/m)^(kn), approximately e^(-kn/m). A false positive needs all k probed bits set:

&nbsp;&nbsp;&nbsp;&nbsp;p = (1 - e^(-kn/m))^k

For fixed m and n, p is smallest at k = (m/n) ln 2. Substituting gives the sizing formula:

&nbsp;&nbsp;&nbsp;&nbsp;m = -n ln p / (ln 2)^2 &nbsp;&nbsp;&nbsp;&nbsp; k = (m/n) ln 2

For p = 1% that is 9.59 bits per key and k = 7. VeloKV derives k probes from one MurmurHash3 call with double hashing (h1 + i*h2), which is asymptotically as good as k independent hashes. Measured on 1,000,000 non-members after inserting 100,000 keys: within 10% of the formula.

### 4.5 Compaction strategies

| | Size-tiered (VeloKV) | Leveled (LevelDB, RocksDB) |
|---|---|---|
| Rule | merge 4+ tables of similar size | level L+1 is 10x level L; tables within a level do not overlap |
| Write amplification | low (about once per tier) | high (10-30x) |
| Read amplification | higher (overlapping tables) | low (one table per level for a point read) |
| Space amplification | higher (up to about 2x) | about 1.1x |
| Good for | write-heavy, time series | read-heavy, tight disks |

VeloKV orders tables by age instead of storing a sequence number per entry, so it only merges **age-adjacent** runs; merging non-adjacent tables could let a stale value shadow a newer one (ADR-007). A tombstone is dropped only if the merge includes the oldest table, otherwise an older copy outside the merge would reappear.

### 4.6 Raft

**Election.** Terms are logical clocks. A follower that hears nothing for a random 150-300 ms (randomized so candidates rarely collide) becomes a candidate, increments its term, votes for itself and asks for votes. A node grants at most one vote per term (saved to disk before replying), and only to a candidate whose log is at least as up to date: higher last term, or same last term and at least as long. Any message with a higher term makes the receiver a follower.

**Pre-vote and check-quorum.** Pre-vote asks "would you vote for me?" without changing any term; peers refuse while they hear from a live leader, so a node that was partitioned away cannot force a healthy leader out by returning with a large term. Check-quorum makes a leader step down when it has not heard from a majority for an election timeout, so a deposed leader stops serving quickly.

**Replication.** The leader sends `AppendEntries(prevLogIndex, prevLogTerm, entries, leaderCommit)`. A follower accepts only if its log has `prevLogTerm` at `prevLogIndex` (the Log Matching property: if two logs agree on an index and term, they agree on everything before it). On a mismatch it returns the conflicting term and that term's first index, so the leader can skip a whole term per round trip (fast backup). Conflicting suffixes are truncated; a committed entry is never truncated (VeloKV throws if a leader ever tries).

**Safety and Figure 8.** An entry is committed once stored on a majority, but the leader may only conclude that by counting replicas for entries **from its own term**. Figure 8 of the paper shows why: an entry from term 2 can be on a majority, the leader crashes, a server elected in term 3 that never saw it overwrites it, and it was never safe. If instead the term-4 leader also replicates an entry of term 4 to a majority, no server without both entries can win again, so both are committed. VeloKV appends a no-op as soon as a node becomes leader so earlier entries commit immediately.

**Snapshots.** Applied entries are summarized by a state-machine snapshot labelled with its last index and term; the log prefix is discarded. Followers too far behind receive the snapshot through `InstallSnapshot`. The label must be the index the state machine actually reflects.

### 4.7 Linearizability

A system is linearizable if every operation appears to take effect at one instant between its invocation and its response, and those instants are consistent with a single sequential register. In practice: once a write is acknowledged, every read that starts afterwards sees it (or a later write), on every node.

Checking it is NP-complete in general. VeloKV's checker splits the history by key (keys are independent), then searches for a valid order (Wing & Gong): repeatedly pick an operation whose invocation came before every pending response and whose observed output the model accepts, remove it, continue; backtrack on a dead end. Memoizing (set of linearized operations, register value) pairs, as in Lowe's improvement used by Knossos and Porcupine, prunes repeated work. Operations whose outcome is unknown (the client timed out) may take effect or not.

### 4.8 ReadIndex versus leases

Reading the leader's local state is not enough: a leader cut off by a partition does not know it was replaced, and would return stale data.

- **ReadIndex** (default): record `commitIndex`, confirm leadership with one heartbeat round acknowledged by a majority, wait until `lastApplied >= readIndex`, then read. One network round trip, no disk write, shared by all reads waiting on the same round. Correct under any clock behaviour.
- **Lease** (`read.mode=lease`): if a majority acknowledged a heartbeat sent less than 90% of the minimum election timeout ago, no other leader can exist yet, because followers refuse pre-votes while they hear from a leader. No round trip, but it relies on bounded clock drift: a long GC pause or a VM freeze on the leader can let it serve a stale read. That is why it is opt-in.

### 4.9 Consistent hashing

`hash(key) mod N` spreads keys evenly but moves almost every key when N changes. Consistent hashing places shards on a ring of 64-bit hash values; a key belongs to the first shard point clockwise from its hash. Adding a shard takes over only the arcs just before its points, about 1/(N+1) of the keys. With one point per shard the arcs are wildly uneven (107% standard deviation in VeloKV's test); with 128 virtual nodes per shard it drops to 3.7%. Lookup is `TreeMap.ceilingEntry`, O(log(N V)).

The cost is range queries: hashing destroys key order, so `SCAN` must ask every shard and merge.

## 5. Design decisions and trade-offs

| ADR | Decision | Main trade-off |
|---|---|---|
| 000 | LSM-tree for storage, Raft for replication | sequential writes and simple snapshots vs read amplification; majority needed to make progress |
| 001 | Configurable WAL fsync with group commit | `interval:5` loses at most 5 ms of writes on power loss in standalone mode; clusters fsync the Raft log |
| 002 | Single-file SSTable: 4 KB CRC'd blocks, sparse index, Bloom, meta, footer | no prefix compression (simplicity over size) |
| 003 | One event-loop thread per Raft group | no locks in the algorithm and deterministic simulation vs one core per group (more shards use more cores) |
| 004 | ReadIndex by default, leases optional | one round trip per read batch vs dependence on bounded clock drift |
| 005 | Raft log is the WAL; engine rebuilt from snapshot + log | one fsync per write vs restart time bounded by the snapshot threshold |
| 006 | Smart client instead of a placement service | one hop and no extra service vs VeloKV-aware clients |
| 007 | Size-tiered compaction over age-adjacent runs | low write amplification and no per-entry sequence numbers vs higher space amplification |
| 008 | Hash sharding, 128 virtual nodes per shard | even load without rebalancing vs scatter-gather range scans |
| 009 | Virtual threads for gRPC handlers and load clients | no pool tuning vs pinning risk in `synchronized` I/O (avoided with `ReentrantLock`) |
| 010 | Deterministic simulation for fault testing | reproducible seeds, thousands of faults per second vs not covering gRPC and real fsync (integration tests do) |
| 011 | Every Raft RPC names its target node; a mismatch is refused and the channel rebuilt | a moved node (new IP) can never have its acknowledgements credited to another peer, at the cost of one header per RPC |

Full text: `docs/adr/`.

## 6. Testing strategy and fault-injection results

| Layer | Technique | Examples |
|---|---|---|
| Algorithms | unit tests written first, edge cases | WAL torn tails and corruption, SSTable corruption, Bloom FP rate, Figure 8 rule, conflict hints |
| Data structures | jqwik property tests against a model | skip list vs `TreeMap`, k-way merge vs `TreeMap`, whole engine (put / delete / CAS / scan / flush / compact / restart) vs `TreeMap` |
| Raft | deterministic simulation on virtual time | election safety over 100 crash-heavy seeds, divergent logs converge, lagging follower installs a snapshot |
| Whole system | 200-seed randomized fault test + linearizability checker | loss up to 20%, delays up to 65 ms (reordering), random partitions, crashes and restarts, snapshots every 40 entries |
| Integration | real gRPC servers on localhost | redirects, failover, InstallSnapshot over the network, full-cluster restart, metrics endpoints, 3 nodes x 4 shards via the smart client |
| Benchmarks | JMH, YCSB-style load, cluster benchmark | Section 7 |
| Quality gates | Spotless, Checkstyle (400-line files), `-Werror`, JaCoCo 80%, `//` comment checker | `scripts/verify.sh` |

**Fault-injection results.** All 200 seeds pass in about 20 seconds: every history is linearizable, every replica ends with identical data, and all logs agree on every committed entry. Zero acknowledged writes were lost.

**Does the fault test find bugs?** It was checked against planted bugs:

| Planted bug | Result |
|---|---|
| Reads served without a ReadIndex round and leaders never step down | caught: 3 of 200 seeds fail with a concrete stale read |
| Reads served without a ReadIndex round (check-quorum still on) | missed by the random test (the stale window is about 300 ms) but caught by `ReadIndexTest.deposedLeaderCannotServeReadsWhilePartitioned` |

Total: 341 automated tests (storage 69, raft 238, server 20 including a Testcontainers test of the real Docker image, client and CLI 4, proto 4, dashboard 3, bench 3).

## 7. Benchmarks

Machine: AMD Ryzen 5 4600H (6 cores / 12 threads), 16 GB RAM, Windows 11, JDK 21.0.12, `-Xmx2g`. Absolute numbers will differ on other hardware; the commands make them reproducible.

### 7.1 Single node

![Single-node throughput](images/chart-single-node.svg)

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

![Cluster latency](images/chart-cluster-latency.svg)

Three nodes with four shards inside one JVM on localhost, 32 virtual-thread clients through the smart client, Raft log fsynced on every node.

| Workload | Throughput | Write p50 / p95 / p99 | Read p50 / p95 / p99 |
|---|---|---|---|
| A (50% reads, 50% updates) | 7,728 ops/s | 3.94 / 8.27 / **14.62 ms** | 3.46 / 7.88 / 14.36 ms |
| B (95% reads, 5% updates) | 12,618 ops/s | 3.00 / 10.88 / 15.02 ms | 1.55 / 9.55 / 14.11 ms |

![Failover](images/chart-failover.svg)

Failover is the longest gap between successful writes to shard 0 while its leader is shut down under load: 362, 325 and 726 ms. It includes the election timeout, pre-vote, the vote, the new leader's no-op commit and the client's retry; the 726 ms round needed a second election round.

Reproduce: `./gradlew :velokv-bench:clusterBenchmark` (report in `velokv-bench/build/cluster-benchmark.txt`).

### 7.3 Key distribution

![Ring distribution](images/chart-ring.svg)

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

![VeloKV dashboard](images/dashboard.png)

The provisioned Grafana dashboard (throughput, latency by operation, Raft terms, leaders per node, commit lag, flushes, compaction):

![Grafana dashboard](images/grafana.png)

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
