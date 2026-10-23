package io.velokv.storage.iterator;

import io.velokv.storage.common.Entry;
import io.velokv.storage.common.KeyEntry;
import java.util.Iterator;
import java.util.NoSuchElementException;

// A sorted cursor over key/entry pairs. Memtables, SSTables and merged views all expose this
// shape so they can be combined freely. Usage: while (it.isValid()) { use key()/entry(); next(); }
public interface KvIterator {

  // Returns true while the iterator points at an entry.
  boolean isValid();

  // Returns the key at the current position.
  byte[] key();

  // Returns the entry (value or tombstone) at the current position.
  Entry entry();

  // Moves to the next entry in key order.
  void next();

  // Wraps a plain java.util.Iterator of sorted entries as a KvIterator.
  static KvIterator of(Iterator<KeyEntry> source) {
    return new KvIterator() {
      private KeyEntry current = source.hasNext() ? source.next() : null;

      @Override
      public boolean isValid() {
        return current != null;
      }

      @Override
      public byte[] key() {
        return valid().key();
      }

      @Override
      public Entry entry() {
        return valid().entry();
      }

      @Override
      public void next() {
        valid();
        current = source.hasNext() ? source.next() : null;
      }

      // Returns the current pair or throws if the iterator is exhausted.
      private KeyEntry valid() {
        if (current == null) {
          throw new NoSuchElementException();
        }
        return current;
      }
    };
  }
}
