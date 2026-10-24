# ADR-006: Smart-client routing instead of a placement service

- Status: Accepted
- Date: 2026-10-24

## Context

Keys are spread over N shards, each a Raft group whose leader can live on any node and can move at any time. A request has to reach the leader of its key's shard.

## Options

1. **Placement / metadata service** (like Bigtable's master or a routing proxy). Clients ask it where a key lives, or send traffic through it. One extra hop or lookup per request, and one more highly available component to build and run.
2. **Any node forwards.** Clients talk to any node; the node proxies to the right leader. Simple clients, but an extra hop on most requests and double the network traffic.
3. **Smart client.** The client downloads the layout (shard count, virtual nodes, node addresses, leader hints) from any node, builds the same consistent-hash ring locally, and sends each request straight to the shard leader. Errors carry hints that correct the cached view.

## Decision

Option 3.

- `AdminService.ClusterConfig` returns everything the client needs; the ring code (`io.velokv.routing.ConsistentHashRing`) lives in the shared `velokv-proto` contract module, so client and server compute identical owners.
- Errors carry gRPC trailers: `velokv-error` (`NOT_LEADER`, `WRONG_SHARD`, `NO_LEADER`), `velokv-leader` (address) and `velokv-shard`.
- The client follows `NOT_LEADER` to the hinted leader, refreshes the layout on `WRONG_SHARD`, and backs off and tries another node on `UNAVAILABLE` / `NO_LEADER` / `DEADLINE_EXCEEDED`.
- Writes keep their (client id, sequence) across retries, so retrying is always safe.

## Consequences

- The common case is one network hop to the right leader.
- No extra service to deploy.
- Clients must be VeloKV-aware; a plain gRPC client (grpcurl) still works for single-shard deployments and gets clear redirect errors otherwise.
- Changing the shard count would need a layout version so clients notice; the shard count is fixed per cluster in this project.
