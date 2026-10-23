package io.velokv.storage.engine;

import io.velokv.storage.sstable.SSTableReader;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

// An immutable list of live SSTables, newest first, with a reference count.
//
// The engine holds one reference to the current Version; every read holds one more while it runs.
// When a flush or compaction installs a new Version, the engine drops its reference to the old
// one. The old Version's tables are unreferenced only when its last reader finishes, so files
// replaced by compaction stay open until nobody uses them. tryRef() is a lock-free CAS loop that
// refuses to revive a Version whose count already reached zero.
final class Version {

  private final List<SSTableReader> tables;
  private final AtomicInteger refs = new AtomicInteger(1);

  // Creates a version holding one reference to each of its tables.
  Version(List<SSTableReader> tablesNewestFirst) {
    this.tables = List.copyOf(tablesNewestFirst);
    for (SSTableReader t : tables) {
      t.ref();
    }
  }

  // Returns the live tables in newest-to-oldest order.
  List<SSTableReader> tables() {
    return tables;
  }

  // Adds a reference unless the version is already dead; returns false in that case.
  boolean tryRef() {
    while (true) {
      int r = refs.get();
      if (r == 0) {
        return false;
      }
      if (refs.compareAndSet(r, r + 1)) {
        return true;
      }
    }
  }

  // Drops a reference; the last one releases every table.
  void release() {
    int left = refs.decrementAndGet();
    if (left == 0) {
      for (SSTableReader t : tables) {
        t.unref();
      }
    } else if (left < 0) {
      throw new IllegalStateException("version released too many times");
    }
  }
}
