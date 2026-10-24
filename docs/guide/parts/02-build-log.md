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
