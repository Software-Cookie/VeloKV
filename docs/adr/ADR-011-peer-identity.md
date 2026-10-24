# ADR-011: Verify the target node on every Raft RPC

- Status: Accepted
- Date: 2026-10-24

## Context

Nodes reach each other by host name (`velokv-2:9091`). When a node restarts with a new IP address, which happens every time a container is recreated, gRPC channels and the JVM's DNS cache can keep using the old address. During end-to-end testing with Docker Compose, recreating two containers swapped their IPs, and the dashboard showed node `n3` under `velokv-1`'s address.

For Raft this is a safety problem, not just a cosmetic one. The leader attributes each `AppendEntries` response to the peer it meant to call. If traffic for `n1` reaches `n3`, the leader credits `n3`'s acknowledgement to `n1`, so in a 5-node group it could believe a majority has an entry when fewer distinct replicas do.

## Options

1. **Ignore it** and rely on DNS eventually refreshing. Unsafe in the window, and the JVM caches positive DNS answers for 30 s by default.
2. **Put the responder's id in every response** and have the leader check it. Correct, but changes every Raft message.
3. **Put the intended target's id in a request header**, and have the receiver refuse requests not meant for it; the sender then rebuilds its channel, which forces a new DNS lookup.

## Decision

Option 3, plus short DNS caching.

- `GrpcRaftTransport` sends `velokv-target-node: <peer id>` with every Raft RPC.
- `TargetNodeInterceptor` on the receiver refuses a mismatch with `UNAVAILABLE` and the trailer `velokv-error: WRONG_NODE`.
- On `WRONG_NODE`, `PeerChannels.reset(peer)` discards the channel; the next call resolves the name again.
- Servers and the dashboard set `networkaddress.cache.ttl=5`.
- The smart client applies the same idea to admin calls (`ClusterStatus` reports the node's own advertised address; a mismatch rebuilds the channel) and to KV calls (a `NOT_LEADER` hint that points at the address just called means the channel is stale).

## Consequences

- A misdirected Raft message is a failed RPC, which Raft already tolerates; it can never be miscounted.
- After an IP change, peers and the dashboard recover within seconds (measured: about 2 s in the Docker test).
- One small header per Raft RPC.
