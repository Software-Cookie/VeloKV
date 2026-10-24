package io.velokv.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

class ConsistentHashRingTest {

  // Generates n random user-like keys.
  private static List<byte[]> keys(int n) {
    Random rnd = new Random(7);
    List<byte[]> out = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      out.add(("user:" + Long.toHexString(rnd.nextLong())).getBytes(StandardCharsets.UTF_8));
    }
    return out;
  }

  // Renders a text histogram row per shard.
  private static String histogram(String title, Map<Integer, Integer> d) {
    StringBuilder sb = new StringBuilder(title).append('\n');
    int max = d.values().stream().mapToInt(Integer::intValue).max().orElse(1);
    d.forEach(
        (shard, count) ->
            sb.append(
                String.format(
                    "  shard %d | %-50s %,d%n", shard, "#".repeat(50 * count / max), count)));
    sb.append(
        String.format("  std dev = %.2f%% of mean%n", ConsistentHashRing.imbalancePercent(d)));
    return sb.toString();
  }

  @Test
  void sameKeyAlwaysMapsToTheSameShardAndAllShardsAreUsed() {
    ConsistentHashRing ring = new ConsistentHashRing(4, 128);
    assertThat(ring.points()).isEqualTo(512);
    byte[] key = "user:42".getBytes(StandardCharsets.UTF_8);
    int shard = ring.shardFor(key);
    for (int i = 0; i < 100; i++) {
      assertThat(new ConsistentHashRing(4, 128).shardFor(key)).isEqualTo(shard);
    }
    assertThat(ring.distribution(keys(10_000)))
        .hasSize(4)
        .allSatisfy((s, c) -> assertThat(c).isPositive());
  }

  @Test
  void virtualNodesKeepTheLoadEvenAndTheHistogramIsRecorded() throws Exception {
    List<byte[]> sample = keys(1_000_000);
    Map<Integer, Integer> with128 = new ConsistentHashRing(4, 128).distribution(sample);
    Map<Integer, Integer> with1 = new ConsistentHashRing(4, 1).distribution(sample);
    double imbalance128 = ConsistentHashRing.imbalancePercent(with128);
    double imbalance1 = ConsistentHashRing.imbalancePercent(with1);
    assertThat(imbalance128).isLessThan(5.0);
    assertThat(imbalance1).isGreaterThan(imbalance128);
    String report =
        histogram("1,000,000 keys, 4 shards, 128 virtual nodes per shard", with128)
            + "\n"
            + histogram("1,000,000 keys, 4 shards, 1 virtual node per shard", with1);
    Files.writeString(Path.of("build", "ring-distribution.txt"), report);
  }

  @Test
  void addingAShardMovesOnlyAboutAFifthOfTheKeys() {
    List<byte[]> sample = keys(100_000);
    ConsistentHashRing four = new ConsistentHashRing(4, 128);
    ConsistentHashRing five = new ConsistentHashRing(4, 128);
    five.addShard(4);
    int moved = 0;
    for (byte[] k : sample) {
      int before = four.shardFor(k);
      int after = five.shardFor(k);
      if (before != after) {
        moved++;
        assertThat(after).as("keys only move to the new shard").isEqualTo(4);
      }
    }
    double fraction = (double) moved / sample.size();
    assertThat(fraction).isBetween(0.15, 0.25);
  }

  @Test
  void emptyRingAndBadArgumentsFailClearly() {
    ConsistentHashRing ring = new ConsistentHashRing(1, 4);
    ring.removeShard(0);
    assertThatThrownBy(() -> ring.shardFor(new byte[] {1}))
        .isInstanceOf(IllegalStateException.class);
    assertThat(ConsistentHashRing.imbalancePercent(Map.of())).isZero();
    assertThatThrownBy(() -> new ConsistentHashRing(0, 1))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
