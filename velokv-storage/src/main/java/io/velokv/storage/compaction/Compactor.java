package io.velokv.storage.compaction;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.Entry;
import io.velokv.storage.iterator.KvIterator;
import io.velokv.storage.iterator.MergingIterator;
import io.velokv.storage.sstable.SSTableMetadata;
import io.velokv.storage.sstable.SSTableReader;
import io.velokv.storage.sstable.SSTableWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

// Merges a run of adjacent SSTables into one new table with a k-way merge.
//
// What is dropped:
//   - older versions of a key (the merge emits only the newest copy);
//   - tombstones, but only when the run includes the oldest table. A tombstone hides older
//     copies of its key; if an older table outside the run might still hold the key, dropping
//     the tombstone would bring deleted data back to life.
//
// Complexity: O(n log k) for n input entries and k input tables; streaming, so memory is O(k)
// plus one output block.
public final class Compactor {

  private final Path dir;
  private final int blockSize;
  private final double bloomFpp;

  // Creates a compactor writing tables into dir with the given block and Bloom settings.
  public Compactor(Path dir, int blockSize, double bloomFpp) {
    this.dir = dir;
    this.blockSize = blockSize;
    this.bloomFpp = bloomFpp;
  }

  // Decides whether a tombstone can be removed: only when no older table can hold the key.
  public static boolean canDropTombstone(Entry entry, boolean includesOldestTable) {
    return entry instanceof Entry.Tombstone && includesOldestTable;
  }

  // Merges the run (newest first) into a new SSTable and returns its metadata, or null if every
  // entry was purged and no output file is needed.
  public SSTableMetadata compact(
      List<SSTableReader> runNewestFirst, boolean includesOldestTable, long fileId) {
    List<KvIterator> sources = new ArrayList<>(runNewestFirst.size());
    long expectedKeys = 0;
    long maxSequence = 0;
    for (SSTableReader t : runNewestFirst) {
      sources.add(KvIterator.of(t.iterator(Bytes.EMPTY, Bytes.EMPTY)));
      expectedKeys += t.metadata().entryCount();
      maxSequence = Math.max(maxSequence, t.metadata().maxSequence());
    }
    MergingIterator merged = new MergingIterator(sources);
    try (SSTableWriter writer =
        SSTableWriter.create(dir, fileId, expectedKeys, blockSize, bloomFpp)) {
      long written = 0;
      while (merged.isValid()) {
        if (!canDropTombstone(merged.entry(), includesOldestTable)) {
          writer.add(merged.key(), merged.entry());
          written++;
        }
        merged.next();
      }
      if (written == 0) {
        writer.abort();
        return null;
      }
      return writer.finish(maxSequence);
    }
  }
}
