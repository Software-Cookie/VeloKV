package io.velokv.storage.iterator;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.Entry;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;

// K-way merge of sorted iterators using a min-heap, written from scratch.
//
// Children are given newest first. The heap orders child positions by current key and, for equal
// keys, by child index, so the newest source surfaces first. When a key is emitted, older copies
// of the same key in other children are skipped: that is how an overwrite or a tombstone hides
// stale data.
//
// Complexity: building is O(k); each next() is O(log k) heap work per child advanced. Merging n
// total entries from k sources costs O(n log k). Memory: O(k).
public final class MergingIterator implements KvIterator {

  private final List<KvIterator> children;
  private final PriorityQueue<Integer> heap;
  private byte[] key;
  private Entry entry;
  private boolean valid;

  // Builds the heap from all valid child iterators (children ordered newest first).
  public MergingIterator(List<KvIterator> children) {
    this.children = List.copyOf(children);
    this.heap =
        new PriorityQueue<>(
            Math.max(1, children.size()),
            (a, b) -> {
              int c = Bytes.compare(this.children.get(a).key(), this.children.get(b).key());
              return c != 0 ? c : Integer.compare(a, b);
            });
    for (int i = 0; i < this.children.size(); i++) {
      if (this.children.get(i).isValid()) {
        heap.add(i);
      }
    }
    advance();
  }

  // Pops the smallest key, skips older duplicates of that key from other sources, and re-inserts
  // every child that was advanced.
  private void advance() {
    if (heap.isEmpty()) {
      valid = false;
      key = null;
      entry = null;
      return;
    }
    int top = heap.poll();
    KvIterator winner = children.get(top);
    key = winner.key();
    entry = winner.entry();
    valid = true;
    while (!heap.isEmpty() && Bytes.equals(children.get(heap.peek()).key(), key)) {
      int dup = heap.poll();
      KvIterator older = children.get(dup);
      older.next();
      if (older.isValid()) {
        heap.add(dup);
      }
    }
    winner.next();
    if (winner.isValid()) {
      heap.add(top);
    }
  }

  // Returns true while the merge has a current entry.
  @Override
  public boolean isValid() {
    return valid;
  }

  // Returns the key of the current (newest) entry.
  @Override
  public byte[] key() {
    checkValid();
    return key;
  }

  // Returns the newest entry for the current key.
  @Override
  public Entry entry() {
    checkValid();
    return entry;
  }

  // Moves to the next distinct key.
  @Override
  public void next() {
    checkValid();
    advance();
  }

  // Throws if the iterator is exhausted.
  private void checkValid() {
    if (!valid) {
      throw new NoSuchElementException();
    }
  }
}
