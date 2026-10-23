package io.velokv.storage.iterator;

import io.velokv.storage.common.Entry;

// Wraps another iterator and hides tombstones so SCAN results only show live keys. It must wrap
// a fully merged view: filtering a single source would let an older value show through.
public final class TombstoneFilteringIterator implements KvIterator {

  private final KvIterator inner;

  // Wraps the merged iterator and moves to the first live entry.
  public TombstoneFilteringIterator(KvIterator inner) {
    this.inner = inner;
    skipTombstones();
  }

  // Advances past any tombstones so the iterator always rests on a live value.
  private void skipTombstones() {
    while (inner.isValid() && inner.entry() instanceof Entry.Tombstone) {
      inner.next();
    }
  }

  // Returns true while a live entry is current.
  @Override
  public boolean isValid() {
    return inner.isValid();
  }

  // Returns the current live key.
  @Override
  public byte[] key() {
    return inner.key();
  }

  // Returns the current live value.
  @Override
  public Entry entry() {
    return inner.entry();
  }

  // Moves to the next live entry.
  @Override
  public void next() {
    inner.next();
    skipTombstones();
  }
}
