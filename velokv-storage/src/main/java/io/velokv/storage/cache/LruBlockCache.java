package io.velokv.storage.cache;

import io.velokv.storage.sstable.BlockReader;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

// LRU cache of parsed SSTable data blocks, written from scratch: a HashMap for O(1) lookup plus a
// hand-written doubly linked list for O(1) recency updates and eviction.
//
// Concurrency: the cache is split into 16 segments by key hash, each with its own lock, so threads
// reading different blocks rarely contend. Capacity is split evenly across segments, which makes
// eviction approximately (not exactly) global LRU, a standard trade-off.
//
// Complexity: get, put and eviction are O(1); invalidateFile is O(entries).
public final class LruBlockCache {

  private static final int SEGMENTS = 16;

  // Identifies one block: the SSTable's file id and the block's byte offset.
  public record Key(long fileId, long offset) {}

  private final Segment[] segments = new Segment[SEGMENTS];
  private final AtomicLong hits = new AtomicLong();
  private final AtomicLong misses = new AtomicLong();
  private final long capacityBytes;

  // Creates a cache that holds at most capacityBytes of blocks.
  public LruBlockCache(long capacityBytes) {
    this.capacityBytes = capacityBytes;
    for (int i = 0; i < SEGMENTS; i++) {
      segments[i] = new Segment(capacityBytes / SEGMENTS);
    }
  }

  // Returns the cached block and marks it most recently used, or null on a miss.
  public BlockReader get(Key key) {
    BlockReader b = segmentFor(key).get(key);
    (b == null ? misses : hits).incrementAndGet();
    return b;
  }

  // Inserts a block as most recently used and evicts old blocks until the segment fits.
  public void put(Key key, BlockReader block) {
    segmentFor(key).put(key, block);
  }

  // Removes every block that belongs to a deleted file.
  public void invalidateFile(long fileId) {
    for (Segment s : segments) {
      s.invalidateFile(fileId);
    }
  }

  // Returns hits divided by total lookups, or 0 before the first lookup.
  public double hitRate() {
    long h = hits.get();
    long total = h + misses.get();
    return total == 0 ? 0 : (double) h / total;
  }

  // Returns the total bytes currently cached.
  public long usedBytes() {
    long sum = 0;
    for (Segment s : segments) {
      sum += s.usedBytes();
    }
    return sum;
  }

  // Returns the configured capacity.
  public long capacityBytes() {
    return capacityBytes;
  }

  // Picks the segment for a key by mixing its hash bits.
  private Segment segmentFor(Key key) {
    int h = key.hashCode();
    h ^= h >>> 16;
    return segments[h & (SEGMENTS - 1)];
  }

  // One independently locked LRU list.
  private static final class Segment {
    private final long capacity;
    private final Map<Key, Node> map = new HashMap<>();
    private final ReentrantLock lock = new ReentrantLock();
    // Sentinel nodes: head.next is most recent, tail.prev is least recent.
    private final Node head = new Node(null, null);
    private final Node tail = new Node(null, null);
    private long used;

    Segment(long capacity) {
      this.capacity = capacity;
      head.next = tail;
      tail.prev = head;
    }

    // Looks up a block and moves it to the front.
    BlockReader get(Key key) {
      lock.lock();
      try {
        Node n = map.get(key);
        if (n == null) {
          return null;
        }
        unlink(n);
        pushFront(n);
        return n.block;
      } finally {
        lock.unlock();
      }
    }

    // Inserts or replaces a block at the front, then evicts from the back.
    void put(Key key, BlockReader block) {
      if (block.memoryBytes() > capacity) {
        return;
      }
      lock.lock();
      try {
        Node old = map.remove(key);
        if (old != null) {
          unlink(old);
          used -= old.block.memoryBytes();
        }
        Node n = new Node(key, block);
        map.put(key, n);
        pushFront(n);
        used += block.memoryBytes();
        evictIfNeeded();
      } finally {
        lock.unlock();
      }
    }

    // Removes the least recently used blocks until the segment is within capacity.
    private void evictIfNeeded() {
      while (used > capacity && tail.prev != head) {
        Node victim = tail.prev;
        unlink(victim);
        map.remove(victim.key);
        used -= victim.block.memoryBytes();
      }
    }

    // Drops every block of one file.
    void invalidateFile(long fileId) {
      lock.lock();
      try {
        for (Node n = head.next; n != tail; ) {
          Node next = n.next;
          if (n.key.fileId() == fileId) {
            unlink(n);
            map.remove(n.key);
            used -= n.block.memoryBytes();
          }
          n = next;
        }
      } finally {
        lock.unlock();
      }
    }

    // Returns bytes in use.
    long usedBytes() {
      lock.lock();
      try {
        return used;
      } finally {
        lock.unlock();
      }
    }

    // Detaches a node from the list.
    private void unlink(Node n) {
      n.prev.next = n.next;
      n.next.prev = n.prev;
    }

    // Inserts a node right after the head sentinel.
    private void pushFront(Node n) {
      n.next = head.next;
      n.prev = head;
      head.next.prev = n;
      head.next = n;
    }
  }

  // A list node holding one cached block.
  private static final class Node {
    final Key key;
    final BlockReader block;
    Node prev;
    Node next;

    Node(Key key, BlockReader block) {
      this.key = key;
      this.block = block;
    }
  }
}
