# ADR-010: Deterministic simulation for fault testing

- Status: Accepted
- Date: 2026-10-24

## Context

Distributed-systems bugs appear under rare interleavings: a message delayed past an election, a response arriving after a step-down, a crash between two fsyncs. Tests that use real threads and real time find them by luck and cannot reproduce them.

## Options

1. **Real clusters with fault injection** (Jepsen-style, Testcontainers + iptables). Realistic, slow, non-deterministic.
2. **Real threads, mocked network.** Faster, still non-deterministic.
3. **Deterministic simulation** (FoundationDB, TigerBeetle style): one thread, virtual time, a seeded random source drives every delay, drop and timeout.

## Decision

Option 3 for the bulk of correctness testing, with a few real-thread and real-gRPC integration tests on top.

- `SimClock`: a priority queue of tasks ordered by (virtual time, insertion order).
- `SimNetwork`: every request and response gets a random delay (which reorders messages), can be dropped at random, and can be blocked by partitions; a lost message fails the caller's future after an RPC timeout.
- `SimCluster`: each member's log and hard state are in-memory objects that survive a simulated crash, playing the role of the disk; the `RaftNode` (volatile state) is discarded on crash and rebuilt on restart.

The simulator lives in the raft module's `testFixtures` so the server module can run the real KV state machine inside it.

## Consequences

- A whole 5-node cluster with thousands of messages runs in milliseconds; 200 randomized fault seeds run in seconds.
- A failing seed replays exactly, which turns "flaky" into "debuggable".
- The simulator cannot catch bugs below the abstraction (gRPC, real fsync behaviour); integration tests cover those paths.
