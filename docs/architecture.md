# VeloKV Architecture

VeloKV is a distributed key-value store. Keys are split into shards with a consistent-hash ring; each shard is a Raft group replicated on three (or five) nodes; each replica stores its data in an LSM-tree.

## Component view

```mermaid
flowchart LR
    CLI[velokv CLI / app<br/>smart client] -- gRPC --> N1
    CLI -- gRPC --> N2
    CLI -- gRPC --> N3
    subgraph N1[Node 1]
        G1[gRPC server] --> SM1[RaftBackend]
        SM1 --> R1a[RaftNode shard 0]
        SM1 --> R1b[RaftNode shard 1..N]
        R1a --> KV1[KV state machine]
        KV1 --> L1[LsmEngine]
        M1[Metrics registry]
    end
    subgraph N2[Node 2]
        G2[gRPC server] --> R2[RaftNodes]
        R2 --> L2[LsmEngine per shard]
    end
    subgraph N3[Node 3]
        G3[gRPC server] --> R3[RaftNodes]
        R3 --> L3[LsmEngine per shard]
    end
    R1a <-- RequestVote / AppendEntries / InstallSnapshot --> R2
    R1a <-- Raft RPCs --> R3
    DASH[Dashboard] -- AdminService --> G1
    PROM[Prometheus] -- /metrics --> M1
```

| Component | Responsibility |
|---|---|
| Smart client | Fetches the ring and leader hints once, hashes each key to a shard, sends the request straight to that shard's leader, follows redirects. |
| gRPC server | Validates requests, enforces deadlines, maps errors to gRPC status codes. |
| RaftBackend | Hosts one Raft group per shard in the same process (each a `RaftGroup`), routes requests by the hash ring and Raft messages by group id. |
| RaftNode | Leader election, log replication, commit, snapshots, ReadIndex. One event-loop thread per group. |
| KV state machine | Applies committed commands (PUT, DELETE, CAS) to the LSM engine, de-duplicates retries by client id and sequence number. |
| LsmEngine | WAL, skip-list memtable, SSTables with Bloom filters and sparse index, LRU block cache, size-tiered compaction, manifest. |
| Metrics | Micrometer meters exported to Prometheus, shown in Grafana and the dashboard. |

## Write path

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader (shard k)
    participant F1 as Follower 1
    participant F2 as Follower 2
    participant SM as KV state machine
    participant E as LsmEngine
    C->>L: Put(key, value, clientId, seq)
    L->>L: append to Raft log + fsync
    par replicate
        L->>F1: AppendEntries
        L->>F2: AppendEntries
    end
    F1-->>L: success (after fsync)
    L->>L: majority stored, advance commitIndex
    L->>SM: apply(index, command)
    SM->>E: put(key, value) -> memtable (skip list)
    SM-->>L: result
    L-->>C: OK
    Note over E: memtable full -> freeze -> background flush to SSTable -> compaction
```

## Read path

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader
    participant P as Peers
    participant E as LsmEngine
    C->>L: Get(key)
    L->>L: readIndex = commitIndex
    L->>P: heartbeat round
    P-->>L: majority acknowledges (still leader)
    L->>L: wait until lastApplied >= readIndex
    L->>E: get(key)
    E->>E: active memtable -> immutable memtable -> SSTables newest to oldest (Bloom filter check, sparse index, block cache)
    E-->>L: value / not found
    L-->>C: response
```

## Raft flow

```mermaid
stateDiagram-v2
    [*] --> Follower
    Follower --> Candidate: election timeout (150-300 ms), pre-vote granted
    Candidate --> Candidate: split vote, new timeout
    Candidate --> Leader: votes from majority
    Candidate --> Follower: sees current leader or higher term
    Leader --> Follower: sees higher term or loses quorum
    Leader --> Leader: heartbeat every 50 ms, replicate, commit
```

## Module map

| Gradle module | Packages |
|---|---|
| velokv-storage | `io.velokv.storage.{common,wal,memtable,bloom,sstable,iterator,cache,compaction,manifest,engine}` |
| velokv-raft | `io.velokv.raft`, `.log`, `.message`, `.snapshot`, `.transport`, `.time`; test fixtures `io.velokv.raft.sim`, `io.velokv.raft.check` |
| velokv-proto | generated `io.velokv.proto`, `io.velokv.routing` (consistent-hash ring shared by client and server) |
| velokv-server | `io.velokv.server.{api,config,cluster,statemachine,transport,metrics,standalone}` |
| velokv-client-cli | `io.velokv.client`, `io.velokv.cli` |
| velokv-dashboard | `io.velokv.dashboard` |
| velokv-bench | `io.velokv.bench` (JMH), `io.velokv.bench.load` (YCSB-style load generator) |

## Design decisions

All decisions are recorded as ADRs in [docs/adr](adr/README.md).
