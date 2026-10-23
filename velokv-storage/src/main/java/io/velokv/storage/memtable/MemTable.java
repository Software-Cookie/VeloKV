package io.velokv.storage.memtable;

import io.velokv.storage.common.Entry;
import io.velokv.storage.common.KeyEntry;
import io.velokv.storage.engine.LookupResult;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

// The in-memory write buffer of the LSM-tree: a skip list of the latest entry per key plus a
// running size estimate used to decide when to flush. Writes must be serialized by the caller.
public final class MemTable {

  // Rough per-entry overhead of a skip-list node (object headers, pointers, entry object).
  static final int ENTRY_OVERHEAD_BYTES = 64;

  private final SkipList<Entry> list = new SkipList<>();
  private final AtomicLong approximateBytes = new AtomicLong();
  private volatile long minSequence = Long.MAX_VALUE;
  private volatile long maxSequence = -1;
  private volatile boolean frozen;

  // Stores a value for the key and adds its size to the running byte count.
  public void put(long sequence, byte[] key, byte[] value) {
    write(sequence, key, new Entry.Value(value));
  }

  // Stores a tombstone for the key so later reads report it as deleted.
  public void delete(long sequence, byte[] key) {
    write(sequence, key, Entry.TOMBSTONE);
  }

  // Inserts the entry and updates the size and sequence bookkeeping.
  private void write(long sequence, byte[] key, Entry entry) {
    if (frozen) {
      throw new IllegalStateException("memtable is frozen");
    }
    list.put(key, entry);
    approximateBytes.addAndGet(key.length + entry.size() + ENTRY_OVERHEAD_BYTES);
    if (sequence < minSequence) {
      minSequence = sequence;
    }
    if (sequence > maxSequence) {
      maxSequence = sequence;
    }
  }

  // Looks up the key and returns found, deleted, or absent.
  public LookupResult get(byte[] key) {
    Entry e = list.get(key);
    if (e == null) {
      return LookupResult.Absent.INSTANCE;
    }
    return switch (e) {
      case Entry.Value v -> new LookupResult.Found(v.bytes());
      case Entry.Tombstone t -> LookupResult.Deleted.INSTANCE;
    };
  }

  // Returns a sorted iterator over the key range, including tombstones.
  public Iterator<KeyEntry> iterator(byte[] start, byte[] end) {
    Iterator<Map.Entry<byte[], Entry>> it = list.iterator(start, end);
    return new Iterator<>() {
      // Returns true while the skip-list iterator has more entries.
      @Override
      public boolean hasNext() {
        return it.hasNext();
      }

      // Wraps the next skip-list entry as a KeyEntry.
      @Override
      public KeyEntry next() {
        Map.Entry<byte[], Entry> e = it.next();
        return new KeyEntry(e.getKey(), e.getValue());
      }
    };
  }

  // Returns the estimated memory used by this memtable in bytes.
  public long approximateBytes() {
    return approximateBytes.get();
  }

  // Returns the number of distinct keys, including deleted ones.
  public int size() {
    return list.size();
  }

  // Returns true if nothing was ever written.
  public boolean isEmpty() {
    return list.size() == 0;
  }

  // Marks the memtable as read-only so no more writes are accepted.
  public void freeze() {
    frozen = true;
  }

  // Returns the lowest sequence number written into this memtable, or Long.MAX_VALUE if empty.
  public long minSequence() {
    return minSequence;
  }

  // Returns the highest sequence number written into this memtable, or -1 if empty.
  public long maxSequence() {
    return maxSequence;
  }
}
