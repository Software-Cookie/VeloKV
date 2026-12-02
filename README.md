<div align="center">

<img src=".github/assets/banner.svg" alt="VeloKV: a distributed, strongly consistent key-value database" width="100%">

<br>

[![CI](https://img.shields.io/github/actions/workflow/status/Software-Cookie/VeloKV/ci.yml?branch=main&style=for-the-badge&label=CI&logo=githubactions&logoColor=white)](https://github.com/Software-Cookie/VeloKV/actions/workflows/ci.yml)
![Java 21](https://img.shields.io/badge/Java_21-1c2a4a?style=for-the-badge&logo=openjdk&logoColor=white)
![Raft consensus](https://img.shields.io/badge/Raft_consensus-1c2a4a?style=for-the-badge)
![LSM-tree](https://img.shields.io/badge/LSM--tree-1c2a4a?style=for-the-badge)
![gRPC](https://img.shields.io/badge/gRPC-1c2a4a?style=for-the-badge&logo=grpc&logoColor=4285F4)
![219k writes/s](https://img.shields.io/badge/219k_writes/s-22d3ee?style=for-the-badge)
[![License](https://img.shields.io/badge/License-4f8cff?style=for-the-badge)](LICENSE)

**[Features](#features) · [Performance](#performance) · [How it works](#how-it-works) · [Quick start](#quick-start-with-docker) · [CLI](#command-line-tool-reference) · [Deploy](#deploy-for-free)**

</div>

<br>

VeloKV stores keys and values across a cluster of servers. It keeps every acknowledged write and keeps answering when a server crashes. You use it from a command-line tool, from Java with the included client library, or from any language over gRPC.

Everything that matters is written by hand: the storage engine (an LSM-tree), the consensus algorithm (Raft), the sharding layer (consistent hashing) and the linearizability checker used to test it. The whole stack runs on a laptop with one command, or for free in the cloud.

![VeloKV dashboard](docs/guide/images/dashboard.png)

---

## Contents

1. [Features](#features)
2. [Performance](#performance)
3. [How it works](#how-it-works)
4. [Requirements](#requirements)
5. [Quick start with Docker](#quick-start-with-docker)
6. [Build from source](#build-from-source)
7. [Run a cluster without Docker](#run-a-cluster-without-docker)
8. [Command-line tool reference](#command-line-tool-reference)
9. [Java client library](#java-client-library)
10. [gRPC API](#grpc-api)
11. [Configuration reference](#configuration-reference)
12. [Monitoring](#monitoring)
13. [Operations](#operations)
14. [Testing](#testing)
15. [Benchmarks](#benchmarks)
16. [Deploy for free](#deploy-for-free)
17. [Troubleshooting](#troubleshooting)
18. [FAQ](#faq)
19. [Project layout](#project-layout)
20. [Documentation](#documentation)
21. [License](#license)

---

## Features

| Feature | What it means for you |
|---|---|
| **Five operations** | `PUT`, `GET`, `DELETE`, `SCAN` (a key range with a limit) and `CAS` (compare-and-set). |
| **Durable** | A write is acknowledged only after a majority of servers has saved it to disk. An acknowledged write is never lost. |
| **Highly available** | A 3-node cluster keeps working with 1 node down; a 5-node cluster with 2 down. A new leader takes over in well under a second. |
| **Strongly consistent** | Reads are linearizable: a read always sees every write that finished before it started, whichever node answers. |
| **Exactly-once writes** | The client can retry a write as often as it needs to. The cluster applies it once. |
| **Sharded** | Keys are spread over shards (4 by default). Each shard has its own leader, so all nodes share the work. |
| **Smart client** | The client finds the right node for each key by itself and follows redirects after a failover. You can give it any node's address. |
| **Observable** | A live web dashboard, Prometheus metrics and a ready-made Grafana dashboard. |
| **Free to run** | Docker Compose locally; an Oracle Cloud Always Free VM with HTTPS for a public demo. |

**Limits:** keys up to 1 KB, values up to 1 MB, and at most 10,000 entries in one `SCAN`. Keys and values are raw bytes; the CLI treats them as UTF-8 text.

---

## Performance

Measured on one laptop (AMD Ryzen 5 4600H, 16 GB RAM, Windows 11, JDK 21). [docs/benchmarks.md](docs/benchmarks.md) explains how each number was measured and how to reproduce it.

| Measurement | Target | Result |
|---|---|---|
| Single-node writes, 100-byte values (JMH) | ≥ 50,000 /s | **219,005 /s** |
| Single-node reads, 4 threads (JMH) | ≥ 100,000 /s | **1,472,019 /s** |
| 3-node cluster p99 write latency (localhost, fsync on) | < 20 ms | **14.6 ms** |
| Leader failover time | < 1 s | **325–726 ms** |
| Acknowledged writes lost in fault-injection tests | 0 | **0** across 200 randomized runs |
| Bloom filter false-positive rate vs theory | within 10% | **within 10%** |
| Test line coverage (storage, raft) | ≥ 80% | **91% / 92%** |

---

## How it works

```
                velokv CLI  /  your application (smart client)
                                   |
                                   |  gRPC: hash(key) -> shard -> that shard's leader
                                   v
   +----------------------+----------------------+----------------------+
   |       Node n1        |       Node n2        |       Node n3        |
   |  shard 0  (leader)   |  shard 0             |  shard 0             |
   |  shard 1             |  shard 1  (leader)   |  shard 1             |
   |  shard 2             |  shard 2             |  shard 2  (leader)   |
   |  shard 3  (leader)   |  shard 3             |  shard 3             |
   +----------------------+----------------------+----------------------+
               each shard is one Raft group, replicated on every node

   Inside one shard replica:
     Raft log (fsynced) -> KV state machine (exactly-once sessions) -> LSM storage engine
     LSM engine: memtable (skip list) -> SSTables (Bloom filter, sparse index, block cache)
                 -> background compaction; snapshots are the immutable SSTable files
```

**A write:**

1. The client hashes the key onto a consistent-hash ring to find its shard, and sends the request straight to that shard's leader.
2. The leader appends the command to its Raft log and sends it to the other nodes.
3. Once a majority has the command on disk, it is committed. Every node applies it to its storage engine.
4. The client gets its answer after the command has been applied.

**A read:** the leader checks with one heartbeat round that a majority still follows it (the ReadIndex protocol), waits until its storage has caught up, then reads locally. A leader that has been cut off from the others cannot confirm this, so it never returns stale data.

**When a node fails:** the remaining nodes notice within 150–300 ms, elect a new leader for every shard the failed node led, and carry on. The client sees a short retry and continues. When the node comes back, it catches up from the leader's log or from a snapshot.

More detail: [docs/architecture.md](docs/architecture.md). The reasons behind each design choice are in the [architecture decision records](docs/adr/README.md).

---

## Requirements

| Tool | Version | Needed for |
|---|---|---|
| [Docker Desktop](https://www.docker.com/products/docker-desktop/) (or Docker Engine with the Compose plugin) | recent | The quick start: cluster, dashboard and monitoring with one command |
| JDK | **21** (for example [Eclipse Temurin](https://adoptium.net/)) | Building and running from source |
| Git | recent | Cloning the repository |

You do not need to install Gradle. The repository includes the Gradle wrapper (`gradlew` / `gradlew.bat`), which downloads the right version on first use.

**Hardware:** about 2 GB of free RAM for the full Docker stack. It runs on x86-64 and on ARM (Apple Silicon, Raspberry Pi 4/5, Oracle Arm VMs).

---

## Quick start with Docker

This starts a 3-node cluster plus the dashboard, Prometheus and Grafana. The first build downloads dependencies and takes a few minutes; later starts take seconds.

### 1. Start the stack

```bash
git clone https://github.com/<your-username>/velokv.git
cd velokv
docker compose up -d --build
```

Check that everything is running:

```bash
docker compose ps
```

All three `velokv-*` containers should show `healthy` after about 20 seconds.

### 2. Open the web interfaces

| Service | Address | Notes |
|---|---|---|
| VeloKV dashboard | http://localhost:8080 | Live leader, term, commit index, health, ops/s and p99 latency per node and shard |
| Grafana | http://localhost:3000 | Opens the VeloKV dashboard without login. Admin login: `admin` / `admin` |
| Prometheus | http://localhost:9090 | Raw metrics and queries |

### 3. Store and read data

The `cli` service runs the `velokv` tool inside the cluster's network:

```bash
docker compose run --rm cli put user:42 "Ada Lovelace"
docker compose run --rm cli get user:42
docker compose run --rm cli scan user: user:~ --limit 10
docker compose run --rm cli cluster status
```

### 4. Watch it survive a failure

```bash
docker compose stop velokv-1                              # crash one node
docker compose run --rm cli put user:43 "Grace Hopper"    # writes keep working
docker compose run --rm cli get user:42                   # old data is still there
docker compose start velokv-1                             # the node rejoins and catches up
```

On the dashboard, the shards that `velokv-1` led get a new leader within a second, and the node turns green again after it restarts.

### 5. Stop the stack

```bash
docker compose down        # stop and remove containers; data is kept in Docker volumes
docker compose down -v     # also delete all stored data
```

---

## Build from source

### Windows (PowerShell)

```powershell
git clone https://github.com/<your-username>/velokv.git
cd velokv
.\gradlew.bat build
.\gradlew.bat :velokv-server:installDist :velokv-client-cli:installDist
```

### macOS / Linux

```bash
git clone https://github.com/<your-username>/velokv.git
cd velokv
./gradlew build
./gradlew :velokv-server:installDist :velokv-client-cli:installDist
```

`build` compiles every module, checks formatting and code style, and runs all 341 tests (about 3 minutes). To build without running the tests, add `-x test`.

`installDist` creates ready-to-run programs:

| Program | Location (use the `.bat` file on Windows) |
|---|---|
| Server | `velokv-server/build/install/velokv-server/bin/velokv-server` |
| CLI | `velokv-client-cli/build/install/velokv/bin/velokv` |

Add both `bin` folders to your `PATH` so you can type `velokv-server` and `velokv` from any folder.

**Windows, current PowerShell session only:**

```powershell
$env:Path = "$PWD\velokv-server\build\install\velokv-server\bin;$PWD\velokv-client-cli\build\install\velokv\bin;$env:Path"
```

**macOS / Linux, current shell only:**

```bash
export PATH="$PWD/velokv-server/build/install/velokv-server/bin:$PWD/velokv-client-cli/build/install/velokv/bin:$PATH"
```

---

## Run a cluster without Docker

### Three-node cluster on one machine

Open three terminals in the repository folder and start one node in each:

```bash
velokv-server --config config/node1.properties
velokv-server --config config/node2.properties
velokv-server --config config/node3.properties
```

The nodes use these ports:

| Node | Client and Raft port (gRPC) | Metrics port | Data folder |
|---|---|---|---|
| n1 | 9091 | 9100 | `./data/n1` |
| n2 | 9092 | 9101 | `./data/n2` |
| n3 | 9093 | 9102 | `./data/n3` |

Leaders are elected about one second after a majority of nodes is up. Then, in a fourth terminal:

```bash
velokv --server localhost:9091,localhost:9092,localhost:9093 put hello world
velokv get hello
```

Press `Ctrl+C` in a node's terminal to stop it. It shuts down gracefully: requests in flight finish first, then storage is closed.

### Single node

For local development, one node is enough. It uses the same code path as a cluster, with one replica per shard:

```bash
velokv-server --config config/single-node.properties
```

### Cluster on several machines

1. Copy `config/node1.properties` to each machine and give every node a unique `node.id`.
2. Set `advertise.host` to an address the other machines can reach (an IP address or DNS name, not `localhost`).
3. Set `peers` to the same full list on every node, for example `n1@10.0.0.1:9091,n2@10.0.0.2:9091,n3@10.0.0.3:9091`.
4. Keep `shards` and `vnodes` identical on all nodes.
5. Open the gRPC port (and the metrics port, if Prometheus scrapes it) in the firewall between the machines.

Use an odd number of nodes. A cluster of N nodes needs a majority, (N / 2) + 1, to be up:

| Nodes | Majority | Failures tolerated |
|---|---|---|
| 1 | 1 | 0 |
| 3 | 2 | 1 |
| 5 | 3 | 2 |

---

## Command-line tool reference

```
velokv [--server <host:port,...>] [--timeout <ms>] <command> [arguments]
```

### Global options

| Option | Default | Meaning |
|---|---|---|
| `--server` | `localhost:9091` | One or more node addresses, comma separated. Any node works; the client discovers the rest. Listing several lets it start even when one node is down. |
| `--timeout` | `5000` | Timeout per request, in milliseconds. |
| `--help` | | Shows help for the tool or for a command (`velokv cas --help`). |

### Commands

| Command | What it does | Output |
|---|---|---|
| `velokv put <key> <value>` | Stores a value, replacing any existing one | `OK` |
| `velokv get <key>` | Reads a value | the value, or `(nil)` if the key does not exist |
| `velokv del <key>` | Deletes a key (deleting a missing key is not an error) | `OK` |
| `velokv scan <start> [<end>] [--limit N]` | Lists keys with `start <= key < end`, in key order. Without `end` there is no upper bound. Default limit 10, maximum 10,000. | one `key = value` line per entry, then `(N entries)` |
| `velokv cas <key> <expected> <new>` | Sets `new` only if the current value equals `expected` | `OK` or `FAILED (current value did not match)` |
| `velokv cas <key> --absent <new>` | Creates the key only if it does not exist yet | same |
| `velokv cas <key> <expected> --delete` | Deletes the key only if its value equals `expected` | same |
| `velokv cluster status` | Shows each shard on the node you connect to: role, term, leader, commit index, applied index, SSTable count | a table |

### Examples

```bash
# Basic reads and writes
velokv put user:42 "Ada Lovelace"
velokv get user:42                         # Ada Lovelace
velokv del user:42
velokv get user:42                         # (nil)

# Range scan: every key that starts with "user:"
# ("~" sorts after letters and digits, so "user:~" is a handy end key)
velokv scan user: user:~ --limit 100

# Compare-and-set
velokv put counter 1
velokv cas counter 1 2                     # OK
velokv cas counter 1 3                     # FAILED: value is now 2

# A simple lock: only the first caller gets it
velokv cas lock:report --absent worker-7   # OK
velokv cas lock:report --absent worker-9   # FAILED
velokv cas lock:report worker-7 --delete   # release it

# Talk to a specific cluster
velokv --server 10.0.0.1:9091,10.0.0.2:9091 cluster status
```

### Exit codes

| Code | Meaning |
|---|---|
| `0` | Success |
| `1` | Request failed (unreachable cluster, timeout, rejected input). The message is printed to stderr. |
| `2` | `cas` ran but the comparison failed, or the command line was invalid (usage is printed) |

Use the exit codes in scripts, for example `if velokv cas lock --absent me; then ...; fi`.

---

## Java client library

The CLI is built on `io.velokv.client.VeloKvClient`, which you can use in your own Java 21 application. It is thread-safe, so create one client and share it.

```java
import io.velokv.client.VeloKvClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

try (VeloKvClient client =
    VeloKvClient.connect("localhost:9091,localhost:9092,localhost:9093", Duration.ofSeconds(5))) {

  byte[] key = "user:42".getBytes(StandardCharsets.UTF_8);
  client.put(key, "Ada Lovelace".getBytes(StandardCharsets.UTF_8));

  client.get(key).ifPresent(v -> System.out.println(new String(v, StandardCharsets.UTF_8)));

  // start inclusive, end exclusive; an empty end means "no upper bound"
  var page = client.scan("user:".getBytes(StandardCharsets.UTF_8), new byte[0], 100);

  // expected == null means "key must be absent"; newValue == null means "delete"
  boolean changed = client.cas(key, "Ada Lovelace".getBytes(StandardCharsets.UTF_8),
      "Ada King".getBytes(StandardCharsets.UTF_8));

  client.delete(key);
}
```

| Method | Description |
|---|---|
| `connect(addresses, timeout)` | Connects using one or more seed addresses (`host:port`, comma separated) |
| `put(key, value)` | Stores a value |
| `get(key)` | Returns `Optional<byte[]>` |
| `delete(key)` | Deletes a key |
| `scan(start, end, limit)` | Returns up to `limit` entries in key order, merged from all shards |
| `cas(key, expected, newValue)` | Compare-and-set; returns `true` if the change was applied |
| `status()` / `status(address)` | Cluster status of a node (used by `velokv cluster status`) |
| `close()` | Closes all connections |

What the client does for you:

- **Routing:** it downloads the cluster layout (shard count, nodes, current leaders) once, hashes each key to its shard and sends the request straight to that shard's leader.
- **Redirects:** a `NOT_LEADER` answer carries the new leader's address, and the client retries there.
- **Retries:** it retries elections, timeouts and unreachable nodes (up to 25 attempts within the timeout).
- **Exactly-once:** every write carries the client's id and a sequence number that stays the same across retries, so a retried write is applied once.

**Using it in your project:** run `./gradlew :velokv-client-cli:installDist` and put the jars from `velokv-client-cli/build/install/velokv/lib/` on your classpath. Inside this repository, depend on it with `implementation(project(":velokv-client-cli"))`.

---

## gRPC API

The contract lives in [velokv-proto/src/main/proto/](velokv-proto/src/main/proto/) (package `velokv.v1`). You can generate a client in any language that gRPC supports.

| Service | Methods | Used by |
|---|---|---|
| `KvService` (`kv.proto`) | `Put`, `Get`, `Delete`, `Scan`, `Cas` | applications |
| `AdminService` (`admin.proto`) | `ClusterStatus`, `ClusterConfig` | clients, CLI and dashboard |
| `RaftService` (`raft.proto`) | `RequestVote`, `AppendEntries`, `InstallSnapshot` | nodes only |

### Request rules

- **Writes** (`Put`, `Delete`, `Cas`) carry a `RequestHeader` with a `client_id` and a `sequence` number. Use a new sequence number for each logical write and reuse it when you retry that write; the server then applies it only once. The server remembers the last 1,024 results per client and up to 10,000 clients.
- **`shard_id` is optional.** Leave it unset and the server works out the shard from the key. Set it only if your client computes shards itself; a wrong value is refused with `WRONG_SHARD`.
- **`Scan`** reads one shard. To scan the whole keyspace, ask every shard (shard ids `0` to `shards - 1`, from `ClusterConfig`) and merge the results, as the Java client does.
- **Deadlines:** a request without a deadline gets a 10-second default on the server.

### Errors and redirects

Errors use standard gRPC status codes. Routing hints travel in the trailing metadata:

| Status code | `velokv-error` trailer | Meaning and what to do |
|---|---|---|
| `FAILED_PRECONDITION` | `NOT_LEADER` | This node does not lead the shard. Retry at the address in the `velokv-leader` trailer. |
| `FAILED_PRECONDITION` | `WRONG_SHARD` | The key does not belong to the shard in the request (the correct one is in `velokv-shard`). Refresh the layout and retry. |
| `UNAVAILABLE` | `NO_LEADER` | An election is in progress. Retry after a short pause. |
| `INVALID_ARGUMENT` | | Bad input, for example an empty key, a key over 1 KB, a value over 1 MB or a scan limit over 10,000. Do not retry. |
| `DEADLINE_EXCEEDED` | | Timed out. Retry with the same sequence number. |

### Try it with grpcurl

The server does not enable gRPC reflection, so pass the proto files to [grpcurl](https://github.com/fullstorydev/grpcurl). Bytes fields are base64 in JSON (`dXNlcjo0Mg==` is `user:42`, `QWRhIExvdmVsYWNl` is `Ada Lovelace`). The easiest target is a single node started with `config/single-node.properties`, because every shard has its leader there.

```bash
grpcurl -plaintext -import-path velokv-proto/src/main/proto -proto kv.proto \
  -d '{"header":{"clientId":"demo","sequence":1},"key":"dXNlcjo0Mg==","value":"QWRhIExvdmVsYWNl"}' \
  localhost:9091 velokv.v1.KvService/Put

grpcurl -plaintext -import-path velokv-proto/src/main/proto -proto kv.proto \
  -d '{"key":"dXNlcjo0Mg=="}' localhost:9091 velokv.v1.KvService/Get

grpcurl -plaintext -import-path velokv-proto/src/main/proto -proto admin.proto \
  localhost:9091 velokv.v1.AdminService/ClusterStatus
```

---

## Configuration reference

A node reads its settings from the properties file given with `--config`. Every setting can be overridden by an environment variable, which is how the Docker images are configured. Example files are in [config/](config/).

| Property | Environment variable | Default | Meaning |
|---|---|---|---|
| `node.id` | `VELOKV_NODE_ID` | `n1` | Unique id of this node; must appear in `peers` |
| `advertise.host` | `VELOKV_ADVERTISE_HOST` | `localhost` | Host name or IP that other nodes and clients use to reach this node |
| `grpc.port` | `VELOKV_GRPC_PORT` | `9091` | Port for client and Raft traffic |
| `metrics.port` | `VELOKV_METRICS_PORT` | `9100` | Port for `/metrics` and `/health` |
| `data.dir` | `VELOKV_DATA_DIR` | `./data/<node.id>` | Folder for Raft logs, snapshots and SSTables |
| `peers` | `VELOKV_PEERS` | none | All cluster members as `id@host:port`, comma separated, including this node |
| `shards` | `VELOKV_SHARDS` | `4` | Number of shards (Raft groups). Must be the same on every node and must not change after data is written. |
| `vnodes` | `VELOKV_VNODES` | `128` | Virtual nodes per shard on the hash ring. Same rules as `shards`. |
| `raft.fsync` | `VELOKV_RAFT_FSYNC` | `true` | fsync the Raft log before acknowledging. Turn off only for tests; with `false` a power cut can lose acknowledged writes. |
| `read.mode` | `VELOKV_READ_MODE` | `readindex` | `readindex` is always safe. `lease` skips a network round trip per read but assumes clocks do not drift badly and the process is never paused for long. |
| `memtable.size.mb` | `VELOKV_MEMTABLE_SIZE_MB` | `4` | In-memory buffer size per shard before it is flushed to an SSTable |
| `snapshot.threshold` | `VELOKV_SNAPSHOT_THRESHOLD` | `10000` | Raft entries between snapshots. Lower means faster restarts and less log on disk. |
| `raft.election.min.ms` | `VELOKV_RAFT_ELECTION_MIN_MS` | `150` | Lower bound of the random election timeout |
| `raft.election.max.ms` | `VELOKV_RAFT_ELECTION_MAX_MS` | `300` | Upper bound of the random election timeout |
| `raft.heartbeat.ms` | `VELOKV_RAFT_HEARTBEAT_MS` | `50` | Leader heartbeat interval; keep it well below the election timeout |
| `standalone` | `VELOKV_STANDALONE` | `false` | Development mode: one storage engine with its own write-ahead log and no Raft |

**JVM options:** set `JAVA_OPTS`, for example `JAVA_OPTS=-Xmx512m`. The Docker image defaults to `-XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError`.

**Example** (`config/node1.properties`):

```properties
node.id=n1
grpc.port=9091
metrics.port=9100
data.dir=./data/n1
peers=n1@localhost:9091,n2@localhost:9092,n3@localhost:9093
shards=4
```

---

## Monitoring

### Web dashboard

http://localhost:8080 (Docker) shows every node and shard live: role, leader, term, commit and applied index, health, operations per second and p99 latency. It updates about once per second and shows a node in red as soon as it stops answering.

### Health check

`GET http://<node>:9100/health` returns `200` when storage is open and every shard knows its leader, and `503` otherwise. Docker uses it for the container health status, and you can use it for load balancers and uptime monitors.

### Prometheus metrics

`GET http://<node>:9100/metrics` returns Prometheus text format. Every metric has a `node` label, and per-shard metrics have a `shard` label.

| Metric | Meaning |
|---|---|
| `velokv_request_seconds{op}` | Latency histogram per operation (`put`, `get`, `delete`, `scan`, `cas`) |
| `velokv_requests_all_seconds` | Latency of all requests, with p50 and p99 |
| `velokv_requests_reads_total`, `velokv_requests_writes_total` | Request counts |
| `velokv_requests_errors_total` | Failed requests |
| `raft_term`, `raft_is_leader` | Current term, and `1` if this node leads the shard |
| `raft_commit_index`, `raft_last_applied`, `raft_commit_lag` | Replication progress; a growing lag means the node is falling behind |
| `raft_snapshot_index` | Index covered by the latest snapshot |
| `flush_count`, `compaction_count`, `compaction_bytes` | Storage background work |
| `sstable_count`, `sstable_bytes`, `block_cache_hit_rate` | Storage size and cache efficiency |

Useful queries:

```promql
sum(rate(velokv_request_seconds_count[1m])) by (op)                                   # ops/s per operation
histogram_quantile(0.99, sum(rate(velokv_request_seconds_bucket[1m])) by (le, op))    # p99 per operation
sum(raft_is_leader) by (node)                                                         # leaders per node
```

### Grafana

http://localhost:3000 opens a provisioned VeloKV dashboard with 14 panels: throughput, p50 and p99 latency, errors, leaders per node, terms, commit lag, SSTables, compactions and cache hit rate. Its definition is in [deploy/grafana/dashboards/velokv.json](deploy/grafana/dashboards/velokv.json).

---

## Operations

### What is stored on disk

Each node keeps one folder per shard inside `data.dir`:

```
data/n1/
  shard-0/
    raft/        Raft log segments and the durable term/vote
    snapshots/   state-machine snapshots (SSTables plus client sessions)
    lsm/         SSTables and the manifest of the storage engine
  shard-1/
  ...
```

In cluster mode the Raft log is the write-ahead log, so the storage engine has no separate one. After a crash, a node loads its latest snapshot, replays the Raft log after it, and fetches anything newer from the leader.

### Restarting and upgrading

- **Restart one node at a time** and wait until `velokv cluster status` (or the dashboard) shows every shard with a leader before restarting the next. With 3 nodes the cluster stays available the whole time.
- **Rolling upgrade:** for each node, stop it, start the new version with the same `data.dir`, and wait until it has caught up.
- **Full shutdown:** stop all nodes in any order. Data is safe; on restart, the nodes elect leaders as soon as a majority is up.

### Backups

Copy a node's `data.dir` (or its Docker volume) while the node is stopped, or use [deploy/oracle/backup.sh](deploy/oracle/backup.sh), which archives each node's volume every night and keeps 7 days. A node restored from a backup recovers like after a crash, and the other replicas give it anything newer.

### Replacing a failed node

Start a new node with the **same** `node.id` and address and an empty `data.dir`. The leader sends it a snapshot and the newest log entries, and after that it is a full member again. Raft assumes a node keeps its disk, so only start a node with empty data when its old disk is really lost. Adding or removing members (membership changes) is not supported yet; the member list is fixed by `peers`.

---

## Testing

```bash
./gradlew test                                                  # all 341 tests (about 3 minutes)
./gradlew :velokv-raft:test --tests "*RandomizedFaultTest*"     # 200 fault-injection runs (about 20 s)
./gradlew :velokv-storage:test                                  # one module
./gradlew jacocoTestReport                                      # coverage: <module>/build/reports/jacoco/test/html/index.html
```

On Windows, use `.\gradlew.bat` instead of `./gradlew`.

| Kind of test | What it checks |
|---|---|
| Unit tests | WAL corruption and torn writes, SSTable format, Bloom filter rate, Raft rules such as the "Figure 8" commit rule |
| Property tests (jqwik) | Skip list, merge iterator and the whole storage engine against a simple in-memory model, over thousands of random operation sequences |
| Deterministic simulation | Raft elections, replication and snapshots on a virtual clock with a lossy, reordering network |
| Randomized fault test | A 5-node cluster with dropped, delayed and reordered messages, network partitions, crashes and restarts. Every run's history must pass the linearizability checker, all replicas must end with identical data, and no acknowledged write may be lost. A failing seed replays exactly. |
| Integration tests | Real gRPC servers on localhost: redirects, failover, snapshot transfer, full-cluster restart, metrics, 3 nodes × 4 shards through the smart client |
| Docker image test | Starts the real image with Testcontainers (skipped when Docker is not running) |

The build also enforces formatting (Spotless with google-java-format), Checkstyle, warnings as errors, and at least 80% line coverage for the storage and Raft modules. If formatting fails, run `./gradlew spotlessApply`.

---

## Benchmarks

```bash
./gradlew :velokv-bench:jmh                  # storage engine microbenchmarks (a few minutes)
./gradlew :velokv-bench:clusterBenchmark     # in-process 3-node cluster: p99 latency and failover time
```

Load-test a running cluster with the YCSB-style load generator:

```bash
./gradlew :velokv-bench:run --args="--servers localhost:9091 --workload A --threads 32 --duration 30 --records 10000 --load"
```

| Option | Default | Meaning |
|---|---|---|
| `--servers` | `localhost:9091` | Cluster addresses |
| `--workload` | `A` | `A` = 50% reads / 50% writes, `B` = 95% reads, `C` = 100% reads |
| `--threads` | `32` | Concurrent clients (virtual threads) |
| `--duration` | `30` | Seconds to run |
| `--records` | `10000` | Number of distinct keys (chosen with a Zipfian distribution) |
| `--value-size` | `100` | Value size in bytes |
| `--load` | off | Insert the records before measuring |

It prints throughput and p50 / p95 / p99 / p99.9 latency. Full results, charts and the write and space amplification analysis are in [docs/benchmarks.md](docs/benchmarks.md) and [docs/amplification.md](docs/amplification.md).

---

## Deploy for free

[deploy/oracle/README.md](deploy/oracle/README.md) walks you through a public deployment that costs nothing:

1. Create an Oracle Cloud **Always Free** Arm VM (4 cores, 24 GB RAM).
2. Install Docker and start the production stack ([deploy/oracle/docker-compose.prod.yml](deploy/oracle/docker-compose.prod.yml)).
3. Point a free **DuckDNS** subdomain at the VM. **Caddy** gets an HTTPS certificate automatically, and serves the dashboard at `/` and Grafana at `/grafana`.
4. Push a tag such as `v1.0.0`. **GitHub Actions** runs the tests, builds `amd64` and `arm64` images, pushes them to the GitHub Container Registry and redeploys the VM over SSH.
5. Optional: a keep-alive job so the free VM is not reclaimed for being idle, and nightly backups to a free block volume.

---

## Troubleshooting

| Problem | Cause and fix |
|---|---|
| `error: ... NO_LEADER` or `UNAVAILABLE` | Normal for up to a second during an election; the client retries automatically. If it persists, run `velokv cluster status` on each node: at least 2 of 3 nodes must be up and able to reach each other. |
| `error: ... DEADLINE_EXCEEDED` | The cluster did not answer in time. Check that a majority of nodes is running, or raise `--timeout`. |
| The CLI on your machine cannot reach the Docker cluster | Inside Docker the nodes advertise `velokv-1:9091` and similar names, which only resolve inside the Docker network. Use `docker compose run --rm cli ...`. |
| `Address already in use` on startup | Another program uses port 9091–9093 or 9100–9102. Stop it, or change `grpc.port` / `metrics.port`. |
| A node never becomes healthy | Check that `node.id` appears in `peers`, that `peers`, `shards` and `vnodes` are identical on every node, and that `advertise.host` is reachable from the other nodes. |
| A container keeps restarting | Run `docker compose logs velokv-1`. On machines with little memory, set `JAVA_OPTS=-Xmx512m`. |
| `docker compose up` fails while downloading | A network timeout during the image build. Run the command again; downloaded layers are cached. |
| The build fails at `spotlessCheck` | Code formatting differs. Run `./gradlew spotlessApply`, then build again. |
| `./gradlew: Permission denied` (macOS/Linux) | Run `chmod +x gradlew`. |
| `Unsupported class file major version` or similar | The build is not using JDK 21. Check `java -version` and set `JAVA_HOME` to a JDK 21 install. |
| VS Code or IntelliJ shows "cannot be resolved" errors but Gradle builds fine | The IDE's project model is out of date. In VS Code, run **Java: Clean Java Language Server Workspace**; in IntelliJ, **Reload All Gradle Projects**. |

---

## FAQ

**Is VeloKV ready for production?**
It is a complete, well-tested system built to learn and demonstrate how databases such as etcd, CockroachDB and Bigtable work. It has no authentication or TLS between nodes, and no online membership changes. Run it on a trusted network, and choose a mature database for business-critical data.

**Which node should my client connect to?**
Any of them. The client learns the cluster layout from the first node it reaches. List two or three addresses so it can start even when one node is down.

**Can I read from followers?**
No. Every read goes to the shard's leader so that it is linearizable. With `read.mode=lease`, the leader skips the confirmation round trip.

**Why does a scan return keys from all shards?**
Keys are spread over shards by hash, so neighbouring keys usually live on different shards. A scan asks every shard and merges the results into key order.

**Can I change the number of shards later?**
Not on a cluster that already holds data. Choose `shards` before the first write. Four shards on three nodes is a good start, and eight is a good choice for five nodes.

**How do I wipe all data?**
Stop the nodes and delete their `data.dir` folders, or run `docker compose down -v` for the Docker stack.

---

## Project layout

| Path | Contents |
|---|---|
| `velokv-storage/` | LSM-tree storage engine: WAL, skip-list memtable, SSTables, Bloom filter, block cache, compaction, manifest |
| `velokv-raft/` | Raft consensus: election with pre-vote, replication, snapshots, ReadIndex and leases; test fixtures with the deterministic simulator and linearizability checker |
| `velokv-proto/` | Protobuf and gRPC definitions, and the consistent-hash ring shared by client and server |
| `velokv-server/` | gRPC server, KV state machine with exactly-once sessions, multi-Raft sharding, metrics, Dockerfile |
| `velokv-client-cli/` | `velokv` command-line tool and the Java client library |
| `velokv-dashboard/` | Spring Boot live web dashboard |
| `velokv-bench/` | JMH benchmarks, YCSB-style load generator, cluster benchmark |
| `config/` | Example node configurations and Checkstyle rules |
| `deploy/` | Prometheus, Grafana, Caddy and Oracle Cloud deployment files |
| `docs/` | Architecture, ADRs, benchmarks, amplification analysis, learning log, build guide |
| `scripts/` | Build verification and documentation helper scripts |
| `docker-compose.yml` | The local stack: 3 nodes, dashboard, Prometheus, Grafana, CLI |
| `.github/workflows/` | CI (build and test on every push) and release (images and deploy on tags) |

---

## Documentation

| Document | What you will find |
|---|---|
| [docs/guide/VeloKV_Build_Guide.pdf](docs/guide/VeloKV_Build_Guide.pdf) | The complete guide: architecture, build log, concept deep dives, benchmarks and interview preparation |
| [docs/architecture.md](docs/architecture.md) | Components, write and read paths, Raft roles, storage engine internals |
| [docs/adr/](docs/adr/README.md) | Architecture decision records: why each design choice was made |
| [docs/benchmarks.md](docs/benchmarks.md) | Benchmark method, machine, results and charts |
| [docs/amplification.md](docs/amplification.md) | Write, read and space amplification of the storage engine |
| [docs/LEARNING_LOG.md](docs/LEARNING_LOG.md) | What was built and learned in each phase, including the bugs found |
| [deploy/oracle/README.md](deploy/oracle/README.md) | Free cloud deployment, step by step |

**Further reading:** the Raft paper, *In Search of an Understandable Consensus Algorithm* (Ongaro and Ousterhout, 2014); *Bigtable: A Distributed Storage System for Structured Data* (Chang et al., 2006); and *Designing Data-Intensive Applications* (Kleppmann), chapters 3, 5, 6 and 9.

---

## License

MIT. See [LICENSE](LICENSE).


<div align="center">
<br>
<img src=".github/assets/footer.svg" width="100%" alt="">
<sub>Built by <a href="https://github.com/Software-Cookie">Sivaprasad Pearlapaati</a> · <a href="https://sivaprasad.live">sivaprasad.live</a></sub>
</div>
