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
