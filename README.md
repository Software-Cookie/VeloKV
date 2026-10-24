# VeloKV

VeloKV is a distributed key-value database written in Java 21. You can store, read, delete, scan and compare-and-set keys from a command-line tool or over gRPC, and the data stays correct and available when a server crashes.

Everything inside is built from scratch: the storage engine (an LSM-tree), the consensus algorithm (Raft), the sharding layer (consistent hashing) and the linearizability checker that tests it. It runs on a laptop or for free in the cloud.

![VeloKV dashboard](docs/guide/images/dashboard.png)

## What it does

- **Stores keys and values** as raw bytes (keys up to 1 KB, values up to 1 MB).
- **Five operations:** `PUT`, `GET`, `DELETE`, `SCAN` (a key range with a limit) and `CAS` (compare-and-set).
- **Never loses an acknowledged write.** A write is acknowledged only after a majority of servers has it on disk.
- **Keeps running when a server fails.** A 3-node cluster survives 1 failure, a 5-node cluster 2. A new leader takes over in well under a second.
- **Strongly consistent (linearizable).** A read always sees every write that finished before it started.
- **Exactly-once writes.** Clients can retry safely; a retried write is applied once.
- **Spreads data across shards** (4 by default), each with its own leader, so all nodes share the work.
- **Observable:** a live web dashboard, Prometheus metrics and a ready-made Grafana dashboard.

## Measured results

On a laptop (AMD Ryzen 5 4600H, 16 GB, Windows 11, JDK 21). Details and how to reproduce: [docs/benchmarks.md](docs/benchmarks.md).

| Requirement | Target | Measured |
|---|---|---|
| Single-node writes (100-byte values, JMH) | >= 50,000 /s | **219,005 /s** |
| Single-node reads (4 threads, JMH) | >= 100,000 /s | **1,472,019 /s** |
| 3-node cluster p99 write latency (localhost, fsync on) | < 20 ms | **14.6 ms** |
| Leader failover | < 1 s | **325-726 ms** |
| Acknowledged writes lost in fault tests | 0 | **0** (200 randomized seeds) |
| Bloom filter false-positive rate vs theory | within 10% | **within 10%** |
| Line coverage, storage and raft modules | >= 80% | **91% / 92%** |

## How it works

```
             velokv CLI / your app (smart client)
                         |
                         |  gRPC: hash(key) -> shard -> that shard's leader
                         v
   +---------------------+---------------------+---------------------+
   |       Node n1       |       Node n2       |       Node n3       |
   |  shard 0 (leader)   |  shard 0            |  shard 0            |
   |  shard 1            |  shard 1 (leader)   |  shard 1            |
   |  shard 2            |  shard 2            |  shard 2 (leader)   |
   |  shard 3 (leader)   |  shard 3            |  shard 3            |
   +---------------------+---------------------+---------------------+
          each shard is one Raft group replicated on all three nodes

   Inside one shard replica:
     Raft log (fsynced) -> KV state machine (exactly-once sessions) -> LSM engine
     LSM engine: memtable (skip list) -> SSTables (Bloom filter, sparse index, block cache)
                 -> size-tiered compaction; snapshots = the immutable SSTable files
```

1. The client hashes the key onto a consistent-hash ring to find its shard, and sends the request straight to that shard's leader.
2. The leader appends the command to its Raft log and replicates it to the other nodes.
3. Once a majority has it on disk, the command is committed and every node applies it to its storage engine.
4. Reads use the ReadIndex protocol: the leader confirms with one heartbeat round that it is still the leader, so a server cut off from the others can never return stale data.

More detail: [docs/architecture.md](docs/architecture.md) and the design decisions in [docs/adr/](docs/adr/README.md).

## Requirements

| Tool | Version | Needed for |
|---|---|---|
| JDK | 21 | building and running from source |
| Git | any recent | cloning the repository |
| Docker Desktop (or Docker Engine with the Compose plugin) | any recent | the one-command cluster with dashboard and monitoring |

You do not need to install Gradle; the repository includes the Gradle wrapper.

## Quick start with Docker (recommended)

Starts 3 nodes, the dashboard, Prometheus and Grafana. The first build downloads dependencies and takes a few minutes.

```bash
git clone https://github.com/<your-username>/velokv.git
cd velokv
docker compose up -d --build
```

| Service | URL |
|---|---|
| Dashboard | http://localhost:8080 |
| Grafana (anonymous view; admin login admin / admin) | http://localhost:3000 |
| Prometheus | http://localhost:9090 |

Use the CLI inside the cluster network:

```bash
docker compose run --rm cli put user:42 "Ada Lovelace"
docker compose run --rm cli get user:42
docker compose run --rm cli cluster status
```

Try a failure: `docker compose stop velokv-1`, keep writing with the CLI, watch the dashboard elect new leaders, then `docker compose start velokv-1`.

Stop everything with `docker compose down` (add `-v` to delete the data too).

## Build from source

**Windows (PowerShell):**

```powershell
git clone https://github.com/<your-username>/velokv.git
cd velokv
.\gradlew.bat build
.\gradlew.bat :velokv-server:installDist :velokv-client-cli:installDist
```

**macOS / Linux:**

```bash
git clone https://github.com/<your-username>/velokv.git
cd velokv
./gradlew build
./gradlew :velokv-server:installDist :velokv-client-cli:installDist
```

`build` compiles every module, checks formatting and style, and runs all tests (about 3 minutes). The start scripts are then in `velokv-server/build/install/velokv-server/bin/` and `velokv-client-cli/build/install/velokv/bin/` (use the `.bat` files on Windows). The commands below assume those folders are on your `PATH`.

## Run a cluster without Docker

Open three terminals in the repository folder and start one node in each:

```bash
velokv-server --config config/node1.properties
velokv-server --config config/node2.properties
velokv-server --config config/node3.properties
```

Or a single node (one Raft group per shard with no peers; same code path, commits immediately):

```bash
velokv-server --config config/single-node.properties
```

## Use the CLI

```bash
velokv put user:42 "Ada Lovelace"
velokv get user:42
velokv scan user: user:~ --limit 10
velokv cas user:42 "Ada Lovelace" "Ada King"      # only if the current value matches
velokv cas lock --absent me                        # only if the key does not exist yet
velokv del user:42
velokv cluster status
```

By default the CLI connects to `localhost:9091`. Use `--server host:port,host:port` to give one or more nodes; any node works, the client finds each shard's leader by itself and follows redirects. `--timeout` sets the per-request timeout in milliseconds.

## Configuration

Settings come from the properties file passed with `--config`; any setting can be overridden by an environment variable (useful in Docker).

| Property | Environment variable | Default | Meaning |
|---|---|---|---|
| `node.id` | `VELOKV_NODE_ID` | `n1` | Unique id of this node |
| `advertise.host` | `VELOKV_ADVERTISE_HOST` | `localhost` | Host name other nodes and clients use to reach this node |
| `grpc.port` | `VELOKV_GRPC_PORT` | `9091` | Port for client and Raft traffic |
| `metrics.port` | `VELOKV_METRICS_PORT` | `9100` | Port for `/metrics` (Prometheus) and `/health` |
| `data.dir` | `VELOKV_DATA_DIR` | `./data/<node.id>` | Folder for Raft logs, snapshots and SSTables |
| `peers` | `VELOKV_PEERS` | none | All cluster members as `id@host:port`, comma separated |
| `shards` | `VELOKV_SHARDS` | `4` | Number of shards (Raft groups); must be the same on every node |
| `vnodes` | `VELOKV_VNODES` | `128` | Virtual nodes per shard on the hash ring |
| `raft.fsync` | `VELOKV_RAFT_FSYNC` | `true` | fsync the Raft log before acknowledging (turn off only for tests) |
| `read.mode` | `VELOKV_READ_MODE` | `readindex` | `readindex` (always safe) or `lease` (faster reads, assumes bounded clock drift) |
| `memtable.size.mb` | `VELOKV_MEMTABLE_SIZE_MB` | `4` | Memtable size before it is flushed to an SSTable |
| `snapshot.threshold` | `VELOKV_SNAPSHOT_THRESHOLD` | `10000` | Raft entries between snapshots |
| `raft.election.min.ms` / `raft.election.max.ms` | `VELOKV_RAFT_ELECTION_MIN_MS` / `..._MAX_MS` | `150` / `300` | Election timeout range |
| `raft.heartbeat.ms` | `VELOKV_RAFT_HEARTBEAT_MS` | `50` | Leader heartbeat interval |
| `standalone` | `VELOKV_STANDALONE` | `false` | Development mode: one engine with its own WAL, no Raft |

## Project layout

| Module | What it contains |
|---|---|
| `velokv-storage` | LSM-tree engine: WAL, skip list, SSTables, Bloom filter, compaction, block cache, manifest |
| `velokv-raft` | Raft: election, replication, snapshots, ReadIndex; test fixtures with the deterministic simulator and linearizability checker |
| `velokv-proto` | Protobuf/gRPC definitions and the consistent-hash ring shared by client and server |
| `velokv-server` | gRPC server, KV state machine, sharding, metrics |
| `velokv-client-cli` | `velokv` command-line tool and the smart client library |
| `velokv-dashboard` | Spring Boot web dashboard |
| `velokv-bench` | JMH benchmarks, YCSB-style load generator, cluster benchmark |
| `deploy/` | Prometheus, Grafana, Caddy and Oracle Cloud deployment files |
| `docs/` | Architecture, ADRs, benchmarks, amplification analysis, learning log, build guide |

## Tests

```bash
./gradlew test                                                  # every test (about 3 minutes)
./gradlew :velokv-raft:test --tests "*RandomizedFaultTest*"     # 200 fault-injection seeds (~20 s)
./gradlew jacocoTestReport                                      # coverage in */build/reports/jacoco
```

The fault test runs a 5-node cluster on virtual time while messages are dropped, delayed and reordered, the network is partitioned and nodes crash and restart. Every run's history must pass the linearizability checker, all replicas must end with identical data, and all logs must agree on committed entries. A failing seed replays exactly.

## Benchmarks

```bash
./gradlew :velokv-bench:jmh                 # storage engine microbenchmarks
./gradlew :velokv-bench:clusterBenchmark    # in-process 3-node cluster: p99 latency and failover
./gradlew :velokv-bench:run --args="--servers localhost:9091 --workload A --threads 32 --duration 30 --records 10000 --load"
```

## Deploy for free

[deploy/oracle/README.md](deploy/oracle/README.md) walks through running the stack on an Oracle Cloud Always Free Arm VM with Docker Compose, a free DuckDNS domain and automatic HTTPS through Caddy. Pushing a tag such as `v1.0.0` makes GitHub Actions test the code, build `amd64` and `arm64` images, push them to the GitHub Container Registry and redeploy the VM.

## Troubleshooting

| Problem | Fix |
|---|---|
| `NO_LEADER` or `UNAVAILABLE` errors | Normal for a moment during an election; the client retries automatically. If it persists, check `velokv cluster status`: at least 2 of 3 nodes must be up and able to reach each other. |
| CLI on your machine cannot reach the Docker cluster | Use `docker compose run --rm cli ...`; node addresses (`velokv-1:9091`, ...) only resolve inside the Docker network. |
| Port already in use | Change `grpc.port` / `metrics.port`, or stop the program using it. |
| `./gradlew: Permission denied` | `chmod +x gradlew` |
| A container keeps restarting | `docker compose logs velokv-1`; on small machines limit memory with `JAVA_OPTS=-Xmx512m`. |

## Learn more

- [docs/guide/VeloKV_Build_Guide.pdf](docs/guide/VeloKV_Build_Guide.pdf): the complete build guide, concept deep dives and interview preparation.
- Raft paper: "In Search of an Understandable Consensus Algorithm" (Ongaro and Ousterhout, 2014).
- Bigtable paper (Chang et al., 2006) and *Designing Data-Intensive Applications* (Kleppmann), chapters 3, 5, 6 and 9.

## License

MIT. See [LICENSE](LICENSE).
