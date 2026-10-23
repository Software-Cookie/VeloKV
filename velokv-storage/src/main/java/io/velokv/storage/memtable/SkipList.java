package io.velokv.storage.memtable;

import io.velokv.storage.common.Bytes;
import java.util.AbstractMap;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;

// A sorted map from byte-array keys to values, written from scratch.
//
// Structure: a linked list at level 0 holding every key, plus sparser "express lanes" above it.
// A new node gets level L with probability 0.25^(L-1) (capped at 16), so each level holds about a
// quarter of the nodes of the level below.
//
// Complexity: expected O(log n) for get and put (about log4(n) levels, ~4/3 nodes visited per
// level), O(log n + k) to iterate k keys of a range. Space: expected 1.33 forward pointers per
// node.
//
// Concurrency: single writer, many lock-free readers. The engine already serializes writes with
// its write lock, so writers never race each other. Readers never block: forward pointers live in
// an AtomicReferenceArray and a new node is fully built before it is published bottom-up with
// volatile writes, so a reader either sees the complete node or does not see it at all. Values
// are volatile, so an overwrite is visible to readers immediately.
public final class SkipList<V> {

  // Maximum number of levels; 4^16 keys is far more than a memtable will ever hold.
  public static final int MAX_LEVEL = 16;

  // Probability of promoting a node one level higher.
  public static final double P = 0.25;

  private final Node<V> head = new Node<>(null, null, MAX_LEVEL);
  private final AtomicInteger size = new AtomicInteger();
  private volatile int level = 1;

  // One key with its value and forward pointers for each of its levels.
  private static final class Node<V> {
    final byte[] key;
    volatile V value;
    final AtomicReferenceArray<Node<V>> next;

    Node(byte[] key, V value, int levels) {
      this.key = key;
      this.value = value;
      this.next = new AtomicReferenceArray<>(levels);
    }
  }

  // Picks a random height for a new node using probability 0.25 per extra level up to 16.
  static int randomLevel() {
    int lvl = 1;
    ThreadLocalRandom rnd = ThreadLocalRandom.current();
    while (lvl < MAX_LEVEL && rnd.nextDouble() < P) {
      lvl++;
    }
    return lvl;
  }

  // Inserts a new node or replaces the value if the key already exists; returns the old value.
  // Must only be called by one thread at a time.
  @SuppressWarnings({"unchecked", "rawtypes"})
  public V put(byte[] key, V value) {
    Node<V>[] update = new Node[MAX_LEVEL];
    Node<V> x = head;
    for (int i = level - 1; i >= 0; i--) {
      Node<V> n;
      while ((n = x.next.get(i)) != null && Bytes.compare(n.key, key) < 0) {
        x = n;
      }
      update[i] = x;
    }
    Node<V> candidate = x.next.get(0);
    if (candidate != null && Bytes.equals(candidate.key, key)) {
      V old = candidate.value;
      candidate.value = value;
      return old;
    }
    int lvl = randomLevel();
    int currentLevel = level;
    for (int i = currentLevel; i < lvl; i++) {
      update[i] = head;
    }
    Node<V> node = new Node<>(key, value, lvl);
    for (int i = 0; i < lvl; i++) {
      node.next.set(i, update[i].next.get(i));
    }
    for (int i = 0; i < lvl; i++) {
      update[i].next.set(i, node);
    }
    if (lvl > currentLevel) {
      level = lvl;
    }
    size.incrementAndGet();
    return null;
  }

  // Returns the value stored for the key or null if the key is not present.
  public V get(byte[] key) {
    Node<V> n = findGreaterOrEqual(key);
    return n != null && Bytes.equals(n.key, key) ? n.value : null;
  }

  // Walks down from the top level and returns the first node whose key is >= the given key.
  private Node<V> findGreaterOrEqual(byte[] key) {
    Node<V> x = head;
    for (int i = level - 1; i >= 0; i--) {
      Node<V> n;
      while ((n = x.next.get(i)) != null && Bytes.compare(n.key, key) < 0) {
        x = n;
      }
    }
    return x.next.get(0);
  }

  // Returns an iterator over entries with keys from start inclusive to end exclusive in sorted
  // order. An empty end means no upper bound. The iterator is weakly consistent: it never fails
  // and sees all keys present when it started, plus possibly some inserted later.
  public Iterator<Map.Entry<byte[], V>> iterator(byte[] start, byte[] end) {
    Node<V> first = findGreaterOrEqual(start);
    return new Iterator<>() {
      private Node<V> current = first;

      // Returns true while the current node is inside the range.
      @Override
      public boolean hasNext() {
        return current != null && (end.length == 0 || Bytes.compare(current.key, end) < 0);
      }

      // Returns the current node's entry and steps along level 0.
      @Override
      public Map.Entry<byte[], V> next() {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        Node<V> n = current;
        current = n.next.get(0);
        return new AbstractMap.SimpleImmutableEntry<>(n.key, n.value);
      }
    };
  }

  // Returns an iterator over every entry in key order.
  public Iterator<Map.Entry<byte[], V>> iterator() {
    return iterator(Bytes.EMPTY, Bytes.EMPTY);
  }

  // Returns the number of distinct keys stored.
  public int size() {
    return size.get();
  }

  // Returns the current number of levels in use, for tests and diagnostics.
  int levels() {
    return level;
  }
}
