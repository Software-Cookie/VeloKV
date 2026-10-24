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

![Component view](../images/component.png)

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

![Write path](../images/write-path.png)

1. The leader batches concurrent proposals, appends them to its Raft log and fsyncs once for the whole batch (group commit).
2. It sends `AppendEntries` to the followers; each checks that its log matches the leader's at `prevLogIndex`, appends, fsyncs and answers.
3. When a majority holds an entry **from the leader's current term**, the leader advances `commitIndex` (the Figure 8 rule).
4. The apply thread hands the command to the KV state machine, which consults the client's session (duplicate retries return the stored result) and writes to the LSM engine.
5. The client gets its answer only after its command was applied.

### 2.3 Read path

![Read path](../images/read-path.png)

Reads never touch the Raft log. The leader records `readIndex = commitIndex`, confirms with a heartbeat round that a majority still follows it, waits until its state machine has applied up to `readIndex`, then reads locally. Inside the LSM engine the read checks the active memtable, the immutable memtable, then SSTables newest to oldest; per SSTable it checks the key range and the Bloom filter (no I/O), binary-searches the sparse index (no I/O) and reads at most one 4 KB block (or hits the block cache).

### 2.4 Raft roles

![Raft roles](../images/raft-states.png)

A follower that hears nothing from a leader for a random 150-300 ms first runs a **pre-vote**: it asks whether peers would vote for it, without anyone changing their term. Peers refuse while they still hear from a live leader. Only with a majority of pre-votes does it become a candidate, increment its term and request real votes. A leader sends heartbeats every 50 ms and steps down if it sees a higher term or loses contact with a majority (check-quorum).

### 2.5 Inside the LSM engine

![LSM engine](../images/lsm.png)

Writes go to a skip-list memtable (and, in standalone mode, to a WAL first; in cluster mode the Raft log plays that role). A full memtable is frozen and flushed to an immutable SSTable by a background thread. A second background thread merges runs of similar-sized SSTables with a k-way merge. The manifest records which SSTables are live, so every flush and compaction is atomic across crashes.
