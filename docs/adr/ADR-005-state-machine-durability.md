# ADR-005: The Raft log is the write-ahead log of the replicated state machine

- Status: Accepted
- Date: 2026-10-24

## Context

Each replica stores its data in an LSM engine, which has its own WAL. The Raft log also records every write durably (fsynced before acknowledging). Writing everything twice costs throughput, and two logs can disagree after a crash.

## Options

1. **Keep both logs.** The engine recovers from its WAL, Raft replays from its log. After a crash the engine may be *ahead* of what Raft re-applies from (e.g. it already contains entries that Raft will apply again), so non-idempotent commands like CAS can produce different results on replay, and session tables can diverge.
2. **Persist the applied index atomically with the data** (write batch containing data + `appliedIndex`). Correct, but needs atomic multi-key writes in the engine.
3. **Engine without WAL; rebuild from Raft.** On startup the engine is restored from the latest snapshot (or starts empty), and Raft re-applies every committed entry after it, in order, exactly as the first time.

## Decision

Option 3. In cluster mode every shard opens its LSM engine with `walEnabled=false`; the engine directory is replaced on startup by the latest snapshot (Phase 7) or created empty. The standalone development mode keeps the engine's WAL, because there is no Raft log there.

## Consequences

- One fsync per write batch (the Raft log), not two.
- Replay is deterministic: the same commands, in the same order, from the same starting state, so CAS results and session tables are identical on every replica.
- Restart cost grows with the log since the last snapshot. Snapshots (taken every `snapshot.threshold` entries) bound it.
- Unflushed memtable contents are not lost on a crash: they are re-applied from the Raft log.
