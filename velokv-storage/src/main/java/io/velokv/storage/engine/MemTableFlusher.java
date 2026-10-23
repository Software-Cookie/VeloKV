package io.velokv.storage.engine;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.KeyEntry;
import io.velokv.storage.memtable.MemTable;
import io.velokv.storage.sstable.SSTableMetadata;
import io.velokv.storage.sstable.SSTableWriter;
import java.util.Iterator;

// Turns a frozen memtable into an SSTable. The memtable is already sorted, so this is one
// sequential pass: O(n) time, constant extra memory apart from the current block.
final class MemTableFlusher {

  private final EngineOptions options;

  // Creates a flusher that writes tables with the engine's block size and Bloom settings.
  MemTableFlusher(EngineOptions options) {
    this.options = options;
  }

  // Writes every entry of the frozen memtable into a new SSTable and returns its metadata.
  SSTableMetadata flush(MemTable memTable, long fileId) {
    try (SSTableWriter writer =
        SSTableWriter.create(
            options.sstDir(),
            fileId,
            memTable.size(),
            options.blockSizeBytes(),
            options.bloomFalsePositiveRate())) {
      Iterator<KeyEntry> it = memTable.iterator(Bytes.EMPTY, Bytes.EMPTY);
      while (it.hasNext()) {
        KeyEntry e = it.next();
        writer.add(e.key(), e.entry());
      }
      return writer.finish(memTable.maxSequence());
    }
  }
}
