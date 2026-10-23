# ADR-002: SSTable file format

- Status: Accepted
- Date: 2026-10-24

## Context

A flushed memtable becomes an immutable, sorted file (SSTable). Reads need to find a key with at most one data-block read, skip files that cannot contain the key, and detect corruption. Writes must be sequential and crash-safe.

## Options

1. **One sorted record stream plus an external index file.** Two files per table; harder to keep consistent.
2. **LevelDB/RocksDB-style single file:** data blocks, index block, filter block, footer. Proven design; prefix compression and restart points add complexity.
3. **Same single-file layout, simplified:** fixed-size-target blocks with an offset array per block instead of restart points, no prefix compression, CRC32C on every block.

## Decision

Option 3. Layout:

```
+-------------------+  offset 0
| data block 0      |  entries + offset array + count, then CRC32C
| data block 1      |  target ~4 KB each; a single large value gets its own block
| ...               |
+-------------------+
| index block       |  per data block: last key, offset, size; then CRC32C
+-------------------+
| bloom block       |  m, k, inserted count, bit array; then CRC32C
+-------------------+
| meta block        |  entry count, tombstone count, max sequence, min key, max key; CRC32C
+-------------------+
| footer (48 bytes) |  index handle, bloom handle, meta handle, version, magic
+-------------------+
```

Data block entry: `[flag:1][keyLen:4][key][valueLen:4][value]`, flag 0 = value, 1 = tombstone. After the entries, an array of entry offsets and the entry count let readers binary-search inside the block.

The writer writes `<id>.sst.tmp`, fsyncs it, then atomically renames it to `<id>.sst`. Leftover `.tmp` files are deleted at startup.

## Consequences

- Point lookup: Bloom check and index binary search happen in memory; at most one 4 KB block read (or a cache hit) and an in-block binary search.
- Every block is self-verifying; a flipped bit raises `CorruptionException` instead of returning wrong data.
- No prefix compression means larger files for keys with long shared prefixes. This is a deliberate simplicity trade-off; it can be added later without changing the footer (bump `VERSION`).
- `maxSequence` in the meta block orders tables by age, which compaction and recovery rely on.
