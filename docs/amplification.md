# Read, Write and Space Amplification

Every storage engine trades three costs against each other (the "RUM conjecture": Read, Update, Memory). VeloKV's LSM-tree with size-tiered compaction sits at the "cheap writes" corner.

## Definitions

| Metric | Definition | Why it matters |
|---|---|---|
| Write amplification | bytes written to disk / bytes written by users | SSD wear, disk bandwidth, compaction CPU |
| Read amplification | files (or blocks) examined per point read | read latency |
| Space amplification | bytes on disk / bytes of live data | disk cost |

## How VeloKV's design affects each

**Writes.** Each user byte is written once to the WAL, once when its memtable is flushed, and once more every time a compaction rewrites the table it lives in. With size-tiered compaction, a byte is rewritten about once per tier, i.e. O(log_T(N)) times for T tables per tier, and usually far fewer because overwritten and deleted keys disappear early.

**Reads.** A point read checks the active memtable, the immutable memtable, then each SSTable newest to oldest. Most tables are skipped without I/O: the key range in the table metadata and the Bloom filter (1% false-positive rate) rule them out in memory. So the expected number of data-block reads per lookup is about `1 + 0.01 x (tables - 1)` for a key that exists, and `0.01 x tables` for a key that does not. The sparse index and LRU block cache make a hit cost at most one 4 KB block read.

**Space.** Size-tiered compaction lets several tables hold different versions of the same key until they are merged, and it only drops a tombstone when the merge includes the oldest table. That is why its space amplification is higher than leveled compaction's.

## Size-tiered versus leveled

| | Size-tiered (VeloKV) | Leveled (LevelDB/RocksDB) |
|---|---|---|
| Write amplification | Low (rewrite once per tier) | High (10-30x: each level rewrites overlap with the next) |
| Read amplification | Higher (many overlapping tables) | Low (one table per level for a point read) |
| Space amplification | Higher (up to ~2x, worse during a big merge) | Low (~1.1x) |
| Best for | Write-heavy workloads, time series | Read-heavy workloads, space-constrained disks |

## Measured

`AmplificationMeasurementTest` writes 200,000 random overwrites of 100-byte values over 20,000 keys, with 1 MB memtables and background compaction, then flushes and runs compaction to quiescence.

| Measurement | Value |
|---|---|
| User bytes written | 22,400,000 |
| Bytes written by flushes | 22,033,675 |
| Bytes written by compactions | 19,432,204 (10 compactions) |
| Write amplification, SSTables only | **1.85** |
| Write amplification including the WAL | **2.85** |
| Space amplification after final compaction | **2.42** |
| Maximum SSTables during the run (worst-case files per read before Bloom filtering) | **7** |
| SSTables after final compaction | 4 |

Reading the numbers: write amplification is low, as expected for size-tiered compaction. Space amplification of 2.4 comes from four tables in different size tiers that still hold older versions of the same keys, plus per-entry format overhead (offset array, Bloom bits, length fields). A leveled strategy (the stretch goal) would bring space amplification near 1.1 at the cost of several times more compaction writes.

Reproduce: `./gradlew :velokv-storage:test --tests "*AmplificationMeasurementTest*"` then read `velokv-storage/build/amplification.txt`.
