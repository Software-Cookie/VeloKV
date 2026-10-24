# VeloKV Learning Log

A dated diary of what was built in each phase, what was learned, and the bugs hit along the way.

## 2026-10-24 — Phase 0: Project setup

**Built:** Gradle 8.14 multi-module build (Kotlin DSL, version catalog), seven modules, Spotless with google-java-format, Checkstyle (400-line file limit, no Javadoc rules so `//` method comments are allowed), JaCoCo with an 80% line-coverage gate on storage and raft, GitHub Actions CI, ADR-000 and the architecture document.

**Learned:**
- A version catalog (`gradle/libs.versions.toml`) keeps every dependency version in one place; modules refer to `libs.xxx`.
- `-Werror` is applied only to hand-written modules; generated gRPC code produces deprecation warnings we do not control.
- The Gradle wrapper pins the Gradle version so the build is reproducible on any machine without installing Gradle.

**Bug hit:** Gradle was not installed on the machine, so the wrapper was generated from a downloaded Gradle distribution.

## 2026-10-24 — Phase 1: WAL and skip-list memtable

**Built:** `WriteAheadLog` with rotating segments, CRC32C per record, three fsync policies and torn-tail truncation on replay; a from-scratch `SkipList` (p = 0.25, 16 levels) with lock-free readers; `MemTable` with tombstones and size tracking; the first `LsmEngine` (put, get, delete, crash recovery by WAL replay).

**Learned:**
- Byte keys must be compared unsigned (`Arrays.compareUnsigned`), otherwise 0xFF sorts before 0x01.
- A torn write can only happen at the tail of the newest segment. Anywhere else, a bad checksum is real corruption and must not be silently skipped.
- A single-writer skip list can give readers lock-free access if each node is fully built before it is linked in, bottom level first, through volatile writes (`AtomicReferenceArray.set`).
- `Channels.newInputStream(channel)` closes the channel when the stream closes; replay must open its own stream.

**Bug hit:** the first replay implementation closed the live segment's channel after reading it, because closing the wrapping stream closes the channel. Fixed by reading with a separate `Files.newInputStream`.

## 2026-10-24 — Phase 2: SSTables, Bloom filters, flushing

**Built:** MurmurHash3 x64-128 (verified against reference vectors), a Bloom filter sized from n and p with double hashing, the SSTable writer and reader (4 KB blocks with CRC32C, sparse index, meta block, footer), and background flushing with an immutable memtable and back-pressure.

**Learned:**
- Bloom math: m = -n ln p / (ln 2)^2 and k = (m/n) ln 2. For p = 1% that is about 9.6 bits per key and 7 hash functions. Measured false-positive rate for n = 100,000: within 10% of `(1 - e^(-kn/m))^k`.
- Double hashing (h1 + i*h2) gives k probes from one hash call.
- Writing to a temp file and renaming atomically means a crash can never expose a half-written SSTable.
- After a flush, WAL segments holding only flushed sequence numbers can be deleted; rotating the WAL at memtable-switch time makes those segment boundaries line up exactly.

**Bug hit:** none in tests, but Spotless reformatted the with-methods of `EngineOptions` into very long blocks, a sign the record needs a builder once more options arrive (done in Phase 3).

## 2026-10-24 — Phase 3: compaction, block cache, manifest

**Built:** k-way `MergingIterator` (min-heap), `TombstoneFilteringIterator`, size-tiered compaction over contiguous runs with the tombstone-purge rule, a 16-segment LRU block cache (HashMap + hand-written doubly linked list), the manifest (append-only edit log + CURRENT pointer, rewritten on open), reference-counted Versions so compaction never deletes a file under a reader, SCAN, CAS, and engine stats.

**Learned:**
- Classic STCS merges tables regardless of age; that is only safe with a sequence number per entry. Restricting merges to age-adjacent runs keeps whole-table age ordering correct.
- A tombstone can be dropped only if the merge includes the oldest table; otherwise an older copy outside the merge would reappear.
- The manifest makes multi-file changes atomic: log the edit (fsync), then make it visible. On restart, any SSTable the manifest does not list is an orphan and is deleted.
- A lock-free "increment unless zero" CAS loop (`tryRef`) prevents reviving a Version whose last reference was just dropped.
- Measured: write amplification 1.85 (2.85 with the WAL), space amplification 2.42 for an overwrite-heavy workload.

**Bug hit:** `flush()` returned after the new table was installed but before old WAL segments were trimmed, so a test that counted WAL files right after `flush()` was flaky. Trimming the WAL before installing the table fixes the ordering and is equally safe.

## 2026-10-24 — Phase 4: protobuf, gRPC server, CLI

**Built:** protobuf definitions for the KV, Raft and admin services plus the replicated command format; the gRPC server (virtual-thread handlers, deadline interceptor, graceful shutdown, error mapping with routing trailers); a standalone backend over one LSM engine; the `velokv` picocli CLI (put, get, del, scan, cas, cluster status) and a client library.

**Learned:**
- Routing hints (leader address, shard id) belong in gRPC trailing metadata so every RPC can carry them without changing its response message.
- A server-side default deadline guarantees no request can hang forever even if a client forgets to set one; a call that arrives already expired is rejected before doing any work.
- `shutdown()` then `awaitTermination()` lets in-flight calls finish; only after the grace period does `shutdownNow()` cancel them. Storage closes last.
- picocli prints ANSI colours when it thinks the terminal supports them; tests should not depend on exact formatting.

**Bug hit:** large shell heredocs failed to parse in the tool environment, so files were written directly instead. A unit-test assertion matched on "Usage: velokv" and failed because the help text contains colour escape codes.

## 2026-10-24 — Phase 5: Raft leader election

**Built:** durable hard state (term + vote, atomic temp-file rename), a file-backed Raft log (append / truncate / base records with CRC, torn-tail recovery), `RaftNode` on a single event-loop thread, randomized 150-300 ms election timers, RequestVote with the log up-to-date check, pre-vote, step-down on higher terms, check-quorum, 50 ms heartbeats, and a deterministic simulator (virtual clock, lossy reordering network, crash/restart harness).

**Learned:**
- The vote must be on disk before the reply leaves the node; otherwise a crash and restart lets the node vote twice in one term and two leaders can win.
- Election restriction: compare last log term first, then last log index. A longer log with an older last term is *less* up to date.
- Pre-vote stops a partitioned node from inflating its term and forcing a healthy leader to step down when it rejoins. Peers refuse a pre-vote while they still hear from a leader.
- Randomized timeouts make split votes rare; a split vote just costs one more timeout.

**Bug hit:** the pre-vote test isolated a follower immediately after the election finished, before that follower had received the first heartbeat, so its term was still 0 instead of 1. The fix was to let the cluster settle before partitioning.

## 2026-10-24 — Phase 6: log replication, dedup, ReadIndex

**Built:** group-committed proposals (one fsync and one AppendEntries round for many writes), fast backup with conflict term/index, the Figure 8 commit rule, an apply pipeline on its own thread, client sessions for exactly-once writes, ReadIndex and lease reads, the KV state machine over the LSM engine, gRPC Raft transport and service, and the Raft-backed server (redirects carry the leader's address).

**Learned:**
- Figure 8: an entry from an older term can sit on a majority and still be overwritten. Only entries of the leader's current term are committed by counting; older ones commit with them. The new leader's no-op makes this happen immediately.
- A follower must set `commitIndex = min(leaderCommit, index of the last entry in this request)`, not its own last index, because entries after that may be stale.
- Sessions need a window of results, not just the last one, when one client has several requests in flight.
- gRPC's exponential reconnect backoff can keep a restarted peer unreachable for seconds; `resetConnectBackoff()` after failures fixes it.
- A divergent-log test must keep each node's stored term at least as high as its newest log term, or it builds states real Raft can never reach.

**Bugs hit:** (1) the divergent-log test assumed one particular node had to win, but with no committed entries any sufficiently up-to-date node may win; (2) the restarted node in the integration test was blocked by gRPC reconnect backoff.

## 2026-10-24 — Phase 7: snapshots and recovery

**Built:** file and in-memory snapshot stores (temp file + fsync + atomic rename), snapshot taking on the apply thread, log compaction, chunked InstallSnapshot (512 KB chunks) with restart-from-zero on any mismatch, restore on startup, LSM checkpoint (flush + pinned immutable SSTables) and ingest, and a snapshot archive of SSTables plus the session table.

**Learned:**
- A snapshot must be labelled with the index the state machine *actually* reflects. Several apply batches can be queued at once, so the label is taken on the apply thread, not from the event loop's `lastApplied`.
- Immutable SSTables make checkpoints cheap and consistent: flush the memtable, pin the current table set, copy the files.
- The session table must be part of the snapshot, otherwise a retry arriving after a snapshot install would be applied twice.
- A follower that already holds the snapshot's last entry keeps the log suffix after it; otherwise it discards its whole log.

**Bug hit:** a test waited for the follower's data to appear and then checked its log, but the restore (apply thread) finishes before the log is reset (event thread). Waiting for both conditions fixed it.

## 2026-10-24 — Phase 8: sharding

**Built:** a consistent-hash ring (MurmurHash3, 128 virtual nodes per shard) shared by client and server, one Raft group per shard on every node, WRONG_SHARD checks, and a smart client that caches the layout and leaders, follows NOT_LEADER hints, refreshes on WRONG_SHARD, backs off on UNAVAILABLE, and fans SCAN out to every shard.

**Learned:**
- With one point per shard, the ring is wildly uneven (107% standard deviation); 128 virtual nodes bring it to 3.7%.
- Adding a fifth shard moves about 20% of keys, and only to the new shard, which is the whole point of consistent hashing.
- Hash sharding makes range scans expensive: every shard must be asked, and the client merges and truncates.
- A smart client removes the routing hop; trailers on errors are enough to keep its cache correct.

**Bug hit:** none in the end; the CLI test's fake server had to learn the `ClusterConfig` call that the smart client now makes first.

## 2026-10-24 — Phase 9: correctness testing and benchmarks

**Built:** a linearizability checker (Wing & Gong search with Lowe's memoization, unknown-outcome operations), simulated clients that record histories, a 200-seed randomized fault test (loss, delay, reordering, partitions, crashes, frequent snapshots) that checks linearizability, replica convergence and log matching, JMH benchmarks for the storage engine, a YCSB-style load generator (Zipfian keys, HdrHistogram, virtual-thread clients) and an in-process 3-node cluster benchmark.

**Measured:** 219k writes/s and 1.47M reads/s on one node; 14.6 ms p99 write latency and 325-726 ms failover on a 3-node cluster with fsync; 200/200 fault seeds pass.

**Learned:**
- Operations with unknown outcomes double the checker's search space each; because retries are de-duplicated, clients can retry until success and keep them rare.
- A fault test must be checked against planted bugs. The first version could not catch even a blatant stale-read bug, because a simulated proposal to a stuck leader never timed out, so that client stopped producing traffic. Adding a virtual-time timeout per attempt fixed it.
- Check-quorum shrinks the window in which a deposed leader can serve stale reads to about 300 ms, so random testing rarely hits it; a targeted test covers that case.

**Bugs hit:** (1) the checker ran out of memory on long histories with many unknown outcomes; (2) the simulated client hung on stuck proposals; (3) the JMH run exposed a shutdown race: a compaction queued just before `close()` failed with "engine is closed" and was recorded as a background error. Background jobs now stop scheduling when shutdown begins.

## 2026-10-24 — Phase 10: production readiness

**Built:** Micrometer metrics exported at `/metrics` (Raft term, leadership, commit index, commit lag, flushes, compaction bytes, SSTable counts, cache hit rate, per-operation latency histograms) and a `/health` endpoint; node metrics in `ClusterStatus`; a Spring Boot dashboard with server-sent events and hand-drawn SVG sparklines; multi-stage Docker images whose build stage runs on the builder's native platform; Docker Compose with 3 nodes, dashboard, Prometheus and a provisioned Grafana dashboard; a release workflow that builds amd64 and arm64 images, pushes to GHCR and redeploys over SSH; an Oracle Cloud guide with Caddy HTTPS, DuckDNS, keep-alive and nightly backups.

**Learned:**
- Building multi-arch Java images is cheap if only the runtime stage is per-architecture: `FROM --platform=$BUILDPLATFORM` keeps Gradle off QEMU.
- A BuildKit cache mount for `~/.gradle` makes container builds survive flaky downloads and speeds up rebuilds.
- Several servers in one test JVM must not share fixed ports, including the metrics port.
- Node addresses advertised inside Docker do not resolve from the host; a `cli` service inside the Compose network is the clean way to use the CLI.

**Bug hit:** the first image build timed out downloading the Gradle distribution inside the container; a longer wrapper timeout and a cache mount fixed it.

## 2026-10-24 — Phase 11: documentation

**Built:** `docs/guide/VeloKV_Build_Guide.md` and its PDF (architecture diagrams rendered from Mermaid, benchmark charts drawn as SVG, build log per phase, concept deep dives, ADR summary, testing results, benchmarks, run and deploy instructions, interview preparation, resume bullets, glossary), plus a final README with measured results.

**Learned:** auto-laid-out diagrams need a second look; the first component diagram crossed most of its edges and had to be redrawn left to right.

**Phase 10 follow-up bug (found in the Docker end-to-end test):** after recreating two containers their IPs swapped, and the dashboard showed `n3` under `velokv-1`'s address. gRPC channels and the JVM's 30-second DNS cache kept using old IPs. For Raft this could credit one follower's acknowledgement to another. Fix (ADR-011): every Raft RPC carries the target node id and a receiver refuses requests meant for someone else; the sender rebuilds its channel; DNS caching is cut to 5 s; the smart client checks node identity too. Recovery after an IP swap is now about 2 seconds.

**Two more findings from running the real image with Testcontainers:**
- Proto3 has no "unset" for plain `int32`: an unset `shard_id` reads as 0, a valid shard. A plain gRPC client that never sets it got `WRONG_SHARD` for keys outside shard 0. `shard_id` is now `optional` (field presence), and the server treats "unset" as "decide for me".
- Testcontainers 1.20.3 could not talk to Docker Engine 29 (HTTP 400: its default API version is no longer accepted); 1.21.4 negotiates the version. `DockerImageTest` starts the real `velokv-server` image, waits for `/health`, and does a put/get over gRPC; it skips when Docker or the image is missing (as in CI).
