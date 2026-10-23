# ADR-009: Virtual threads for gRPC handlers and clients

- Status: Accepted
- Date: 2026-10-24

## Context

A write handler waits for Raft to replicate and commit the entry (a few milliseconds); a read handler waits for a ReadIndex heartbeat round. With platform threads, every waiting request pins an OS thread (about 1 MB of stack), so throughput is capped by the thread-pool size, and tuning it is guesswork.

## Options

1. **Fixed platform thread pool** (gRPC default `cached` executor or a bounded pool). Simple, but blocking calls exhaust it under load.
2. **Fully asynchronous handlers** (CompletableFuture chains, no blocking). Most efficient, but harder to read and debug; every library call must be non-blocking.
3. **Java 21 virtual threads** (`Executors.newVirtualThreadPerTaskExecutor()` as the gRPC executor). Code may block; a blocked virtual thread unmounts from its carrier and costs a few hundred bytes.

## Decision

- gRPC server handlers run on a virtual-thread-per-task executor.
- Handlers still return futures from the backend (Raft completes them), so most waiting does not even block a virtual thread.
- The load generator uses one virtual thread per simulated client.
- Raft's core state machine does **not** use virtual threads: each Raft group has one dedicated platform event-loop thread (ADR-003), because its loop must never be descheduled behind thousands of request threads.

## Consequences

- Thousands of concurrent requests need no pool tuning.
- `synchronized` blocks that perform I/O can pin a carrier thread in Java 21. The storage engine uses `ReentrantLock` for its write path for this reason; the only `synchronized` methods (manifest) are rarely called.
- Thread dumps contain many virtual threads; use `jcmd <pid> Thread.dump_to_file -format=json` to inspect them.
