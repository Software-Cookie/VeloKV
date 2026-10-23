# VeloKV

VeloKV is a distributed key-value database written in Java 21. You can store, read, delete and scan keys from a command-line tool or over gRPC, and the data stays correct and available even when a server crashes.

Everything inside is built from scratch: the storage engine (an LSM-tree), the consensus algorithm (Raft) and the sharding layer (consistent hashing). It runs on a laptop or for free in the cloud.

## What It Does

- **Stores keys and values** as raw bytes (keys up to 1 KB, values up to 1 MB).
- **Supports five operations:** `PUT`, `GET`, `DELETE`, `SCAN` (a key range with a limit) and `CAS` (compare-and-set).
- **Never loses an acknowledged write.** Every write is copied to a majority of servers before you get an "OK".
- **Keeps running when a server fails.** A 3-node cluster survives 1 failure; a 5-node cluster survives 2. A new leader is elected in under a second.
- **Gives strongly consistent (linearizable) results.** A read always sees the latest completed write.
- **Spreads data across shards** (4 by default) so load is shared between servers.
- **Comes with a web dashboard** that shows the leader, term, commit index, node health, ops per second and p99 latency, plus Prometheus metrics and a Grafana dashboard.

## How It Works

```
           velokv CLI / your app (smart client)
                       |
                       |  gRPC  (client hashes the key -> shard -> leader)
                       v
   +-------------------+-------------------+-------------------+
   |      Node 1       |      Node 2       |      Node 3       |
   |  shard 0 (leader) |  shard 0          |  shard 0          |
   |  shard 1          |  shard 1 (leader) |  shard 1          |
   |  shard 2          |  shard 2          |  shard 2 (leader) |
   |  shard 3 (leader) |  shard 3          |  shard 3          |
   +-------------------+-------------------+-------------------+
        each shard = one Raft group replicated on all 3 nodes

   Inside each shard replica:
   Raft log -> KV state machine -> LSM engine
   LSM engine: WAL -> MemTable (skip list) -> SSTables (+ Bloom filter, index, block cache) -> compaction
```

1. The client hashes the key to find its shard, and sends the request to that shard's leader.
2. The leader appends the command to its Raft log and replicates it to the other nodes.
3. When a majority has saved it, the command is committed and applied to the storage engine on every node.
4. Reads are confirmed with the ReadIndex protocol, so a server that lost leadership cannot return stale data.

## Requirements

| Tool | Version | Needed for |
|---|---|---|
| JDK | 21 | Building and running from source |
| Git | any recent | Cloning the repository |
| Docker Desktop (or Docker Engine + Compose plugin) | any recent | Running the 3-node cluster with dashboard and monitoring |

You do not need to install Gradle; the repository includes the Gradle wrapper.

## Quick Start (Docker, recommended)

This starts a 3-node cluster, the dashboard, Prometheus and Grafana.

```bash
git clone https://github.com/<your-username>/velokv.git
cd velokv
docker compose up -d
```

Then open:

| Service | URL |
|---|---|
| Dashboard | http://localhost:8080 |
| Grafana (login admin / admin) | http://localhost:3000 |
| Prometheus | http://localhost:9090 |

To stop everything: `docker compose down`. To also delete stored data: `docker compose down -v`.

## Build From Source

**Windows (PowerShell):**

```powershell
git clone https://github.com/<your-username>/velokv.git
cd velokv
.\gradlew.bat build
```

**macOS / Linux:**

```bash
git clone https://github.com/<your-username>/velokv.git
cd velokv
./gradlew build
```

`build` compiles every module and runs all tests. The CLI and server are packaged with:

```bash
./gradlew :velokv-server:installDist :velokv-client-cli:installDist
```

The start scripts are then in `velokv-server/build/install/velokv-server/bin/` and `velokv-client-cli/build/install/velokv-client-cli/bin/` (use the `.bat` files on Windows).

## Run a Cluster Without Docker

Open three terminals and start one node in each. Each node reads its settings from a properties file; sample files are in `config/`.

```bash
velokv-server --config config/node1.properties
velokv-server --config config/node2.properties
velokv-server --config config/node3.properties
```

For a single node for quick experiments:

```bash
velokv-server --config config/single-node.properties
```

## Use the CLI

```bash
velokv put user:42 "Ada Lovelace"
velokv get user:42
velokv del user:42
velokv scan user:00 user:99 --limit 10
velokv cas user:42 "Ada Lovelace" "Ada King"
velokv cluster status
```

By default the CLI connects to `localhost:9091`. Use `--server host:port` (you can pass several, comma separated) to point it somewhere else. Any node works; the client finds the right leader by itself.

## Configuration

Settings come from the properties file and can be overridden with environment variables (useful in Docker).

| Property | Environment variable | Default | Meaning |
|---|---|---|---|
| `node.id` | `VELOKV_NODE_ID` | `1` | Unique id of this node |
| `grpc.port` | `VELOKV_GRPC_PORT` | `9091` | Port for client and Raft traffic |
| `metrics.port` | `VELOKV_METRICS_PORT` | `9100` | Port for `/metrics` and `/health` |
| `data.dir` | `VELOKV_DATA_DIR` | `./data` | Folder for logs, SSTables and snapshots |
| `peers` | `VELOKV_PEERS` | none | Other nodes as `id@host:port`, comma separated |
| `shards` | `VELOKV_SHARDS` | `4` | Number of shards (Raft groups) |
| `wal.fsync` | `VELOKV_WAL_FSYNC` | `interval:5` | `always`, `interval:<ms>` or `never` |
| `memtable.size.mb` | `VELOKV_MEMTABLE_MB` | `4` | Memtable size before it is flushed to disk |
| `read.mode` | `VELOKV_READ_MODE` | `readindex` | `readindex` (always safe) or `lease` (faster, relies on clocks) |

## Project Layout

| Module | What it contains |
|---|---|
| `velokv-proto` | Protobuf and gRPC definitions |
| `velokv-storage` | LSM-tree engine: WAL, skip list, SSTables, Bloom filter, compaction, block cache |
| `velokv-raft` | Raft consensus: election, replication, snapshots, plus the test simulator |
| `velokv-server` | gRPC server, KV state machine, sharding, metrics |
| `velokv-client-cli` | `velokv` command-line tool and client library |
| `velokv-dashboard` | Spring Boot web dashboard |
| `velokv-bench` | JMH benchmarks and a YCSB-style load generator |
| `deploy/` | Caddy, Prometheus, Grafana and Oracle Cloud deployment files |
| `docs/` | Architecture, design decisions (ADRs), benchmarks, learning log |

## Run the Tests

```bash
./gradlew test                      # all unit and integration tests
./gradlew :velokv-raft:test --tests "*RandomizedFaultTest*"   # 200 fault-injection seeds
./gradlew jacocoTestReport          # coverage report in build/reports/jacoco
```

The fault tests run a simulated network that drops, delays and reorders messages, partitions nodes and crashes them, then checks every recorded history with a linearizability checker.

## Benchmarks

```bash
./gradlew :velokv-bench:jmh                                   # storage microbenchmarks
./gradlew :velokv-bench:run --args="--workload A --threads 64 --duration 60s"
```

| Metric | Target | Measured |
|---|---|---|
| Single-node writes/sec (100-byte values) | 50,000+ | see `docs/benchmarks.md` |
| Single-node reads/sec | 100,000+ | see `docs/benchmarks.md` |
| 3-node p99 write latency (localhost) | < 20 ms | see `docs/benchmarks.md` |
| Leader failover time | < 1 s | see `docs/benchmarks.md` |
| Acknowledged writes lost under faults | 0 | see `docs/benchmarks.md` |

## Deploy for Free

`deploy/oracle/README.md` explains how to run VeloKV on an Oracle Cloud Always Free Arm VM with Docker Compose, a free DuckDNS domain and automatic HTTPS through Caddy. Pushing a tag such as `v1.0.0` makes GitHub Actions build multi-architecture images, push them to GitHub Container Registry and redeploy the VM.

## Troubleshooting

| Problem | Fix |
|---|---|
| `NOT_LEADER` errors in the CLI | Normal during an election; the client retries automatically. If it persists, run `velokv cluster status` and check that a majority of nodes is up. |
| Port already in use | Change `grpc.port` or `metrics.port`, or stop the other program using it. |
| `gradlew` permission denied on Linux | Run `chmod +x gradlew`. |
| Docker containers keep restarting | Run `docker compose logs velokv-1` and check the data folder is writable. |
| Cluster has no leader | At least 2 of 3 nodes must be running and able to reach each other. |

## Learn More

- `docs/architecture.md` for diagrams of the write path, read path and Raft flow.
- `docs/adr/` for every design decision and its trade-offs.
- Raft paper: "In Search of an Understandable Consensus Algorithm" (Ongaro and Ousterhout).
- Bigtable paper (Chang et al.) and *Designing Data-Intensive Applications* (Kleppmann), chapters 3, 5, 6 and 9.

## License

MIT. See `LICENSE`.
