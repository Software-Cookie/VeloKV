# ADR-007: Size-tiered compaction over contiguous runs

- Status: Accepted
- Date: 2026-10-24

## Context

Flushes create many small SSTables. Without merging, reads slow down (more tables to check) and overwritten or deleted data never frees space. VeloKV orders tables by age (`maxSequence` in each table) instead of storing a sequence number with every entry.

## Options

1. **Leveled compaction** (LevelDB): non-overlapping tables per level, each level 10x larger. Low read and space amplification, high write amplification, more complex (per-level key ranges, overlap computation, file splitting).
2. **Classic size-tiered compaction** (Cassandra STCS): merge any 4+ tables of similar size. Low write amplification. Requires per-entry sequence numbers, because the merged tables may not be adjacent in age.
3. **Size-tiered over contiguous runs**: only merge tables that are adjacent in the newest-first order and similar in size.

## Decision

Option 3, with defaults min 4 / max 32 tables per merge and a size window of 0.5x-1.5x the run's average. Among qualifying runs, pick the one with the smallest average size.

Tombstones are dropped only when the run includes the oldest table, because only then can no older copy of the key exist anywhere.

Leveled compaction remains a stretch goal.

## Consequences

- Correct without per-entry sequence numbers: merging a contiguous run and putting the output in the run's position keeps newest-first order, so a stale value can never shadow a newer one.
- Write amplification stays low (measured 1.85 without the WAL; see `docs/amplification.md`).
- A run can be blocked by one differently sized table in the middle. In practice flush sizes are similar, and the output of a merge naturally starts the next tier.
- Space amplification is higher than leveled (measured 2.42).
- Compaction runs on its own thread; flushes run on another, so a long merge never stalls writers through flush back-pressure.
