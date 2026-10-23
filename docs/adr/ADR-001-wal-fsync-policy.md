# ADR-001: WAL fsync policy and group commit

- Status: Accepted
- Date: 2026-10-24

## Context

A write is only durable once its bytes reach stable storage. `write()` copies bytes into the OS page cache, which survives a process crash but not a power loss or kernel panic. `fsync()` (`FileChannel.force`) pushes them to the device but costs 0.1 ms to several ms, which caps a naive "fsync every write" design at a few thousand writes per second.

## Options

1. **Always** - fsync after every append. Zero loss window. Throughput bound by device fsync latency.
2. **EveryInterval(N ms)** - group commit: a background thread fsyncs every N ms. Writes in the last N ms can be lost on power failure. Throughput bound by `write()` cost.
3. **Never** - rely on the OS to flush dirty pages (typically within 30 s). Fastest; largest loss window.
4. **Group commit with waiting writers** - writers block until the next fsync covers their record. Zero loss and high throughput under concurrency, but adds latency of up to N ms per write and more complex code.

## Decision

Implement options 1-3 behind a sealed `FsyncPolicy` interface (`Always`, `EveryInterval`, `Never`), configured per engine. The default for standalone use is `EveryInterval(5)`.

In cluster mode the LSM WAL is turned off entirely (see ADR-005): durability comes from the Raft log, which fsyncs each batch before acknowledging, so every acknowledged write is on disk on a majority of nodes.

Torn tails are handled on replay: each record has a length and a CRC32C. Replay stops at the first record whose length overruns the file or whose checksum fails, and truncates the last segment there. A bad record in an older (non-last) segment cannot be a torn write, because segments are fsynced on rotation, so it is reported as corruption.

## Consequences

- Operators choose the trade-off explicitly; benchmarks report numbers per policy.
- The background fsync calls `force()` outside the append lock, so slow fsyncs never stall writers.
- With `EveryInterval` or `Never`, a single-node power loss may lose the last few milliseconds of acknowledged writes. Replicated deployments do not have this problem because the Raft log is fsynced.
