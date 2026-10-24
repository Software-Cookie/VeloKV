package io.velokv.routing;

import io.velokv.storage.common.MurmurHash3;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

// Consistent-hash ring mapping keys to shards, written from scratch.
//
// Every shard is placed at V points ("virtual nodes") on a 64-bit ring by hashing labels such as
// "shard-3#vnode-17" with MurmurHash3. A key belongs to the first point at or after its own hash,
// wrapping around at the end. Many small arcs per shard even out the load: with V points per
// shard the expected imbalance shrinks roughly like 1/sqrt(V). Adding a shard only moves the keys
// on the arcs it takes over, about 1/(N+1) of them, instead of reshuffling everything as
// "hash mod N" would.
//
// Client and server build the ring from the same (shardCount, virtualNodes), so they always agree
// on ownership (see ADR-006 and ADR-008).
//
// Complexity: build O(N V log(N V)); lookup O(log(N V)) via TreeMap.ceilingEntry; memory O(N V).
public final class ConsistentHashRing {

  private final NavigableMap<Long, Integer> ring = new TreeMap<>();
  private final int virtualNodes;

  // Builds a ring with shards 0..shardCount-1, each at virtualNodes points.
  public ConsistentHashRing(int shardCount, int virtualNodes) {
    if (shardCount < 1 || virtualNodes < 1) {
      throw new IllegalArgumentException("need at least one shard and one virtual node");
    }
    this.virtualNodes = virtualNodes;
    for (int s = 0; s < shardCount; s++) {
      addShard(s);
    }
  }

  // Places the shard at its virtual-node positions on the ring.
  public void addShard(int shardId) {
    for (int v = 0; v < virtualNodes; v++) {
      ring.put(position(shardId, v), shardId);
    }
  }

  // Removes all virtual-node positions belonging to the shard.
  public void removeShard(int shardId) {
    ring.values().removeIf(s -> s == shardId);
  }

  // Returns the ring position of one virtual node.
  private static long position(int shardId, int vnode) {
    String label = "shard-" + shardId + "#vnode-" + vnode;
    return MurmurHash3.hash64(label.getBytes(StandardCharsets.UTF_8));
  }

  // Hashes the key and returns the shard owning the next position clockwise on the ring.
  public int shardFor(byte[] key) {
    if (ring.isEmpty()) {
      throw new IllegalStateException("ring has no shards");
    }
    Map.Entry<Long, Integer> e = ring.ceilingEntry(MurmurHash3.hash64(key));
    return (e != null ? e : ring.firstEntry()).getValue();
  }

  // Returns how many of the sample keys fall on each shard.
  public Map<Integer, Integer> distribution(Collection<byte[]> sampleKeys) {
    Map<Integer, Integer> counts = new TreeMap<>();
    for (Integer s : ring.values()) {
      counts.putIfAbsent(s, 0);
    }
    for (byte[] key : sampleKeys) {
      counts.merge(shardFor(key), 1, Integer::sum);
    }
    return counts;
  }

  // Returns the standard deviation of keys per shard as a percentage of the mean.
  public static double imbalancePercent(Map<Integer, Integer> distribution) {
    double mean = distribution.values().stream().mapToInt(Integer::intValue).average().orElse(0);
    if (mean == 0) {
      return 0;
    }
    double variance =
        distribution.values().stream()
            .mapToDouble(c -> (c - mean) * (c - mean))
            .average()
            .orElse(0);
    return 100.0 * Math.sqrt(variance) / mean;
  }

  // Returns the number of points on the ring.
  public int points() {
    return ring.size();
  }
}
