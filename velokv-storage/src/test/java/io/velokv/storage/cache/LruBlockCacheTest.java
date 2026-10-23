package io.velokv.storage.cache;

import static org.assertj.core.api.Assertions.assertThat;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.Entry;
import io.velokv.storage.sstable.BlockBuilder;
import io.velokv.storage.sstable.BlockReader;
import org.junit.jupiter.api.Test;

class LruBlockCacheTest {

  // Builds a block whose memory footprint is roughly the given payload size.
  private static BlockReader block(int payloadBytes) {
    BlockBuilder b = new BlockBuilder(1 << 20);
    b.add(Bytes.utf8("k"), new Entry.Value(new byte[payloadBytes]));
    return BlockReader.parse(b.finish());
  }

  @Test
  void hitsMissesAndHitRate() {
    LruBlockCache cache = new LruBlockCache(1 << 20);
    LruBlockCache.Key key = new LruBlockCache.Key(1, 0);
    assertThat(cache.hitRate()).isZero();
    assertThat(cache.get(key)).isNull();
    BlockReader b = block(100);
    cache.put(key, b);
    assertThat(cache.get(key)).isSameAs(b);
    assertThat(cache.hitRate()).isEqualTo(0.5);
    assertThat(cache.capacityBytes()).isEqualTo(1 << 20);
  }

  @Test
  void evictsLeastRecentlyUsedWithinASegment() {
    // 16 segments of 2,000 bytes each; keys with the same fileId and offset hash differently, so
    // use many keys and check the total stays bounded and recently touched keys survive.
    LruBlockCache cache = new LruBlockCache(16 * 2000);
    LruBlockCache.Key hot = new LruBlockCache.Key(0, 0);
    cache.put(hot, block(500));
    for (int i = 1; i < 2000; i++) {
      cache.put(new LruBlockCache.Key(i, i * 4096L), block(500));
      cache.get(hot);
    }
    assertThat(cache.usedBytes()).isLessThanOrEqualTo(16 * 2000);
    assertThat(cache.get(hot)).isNotNull();
    assertThat(cache.get(new LruBlockCache.Key(1, 4096))).isNull();
  }

  @Test
  void replacingAKeyDoesNotLeakSpaceAndOversizedBlocksAreSkipped() {
    LruBlockCache cache = new LruBlockCache(16 * 10_000);
    LruBlockCache.Key key = new LruBlockCache.Key(5, 0);
    cache.put(key, block(1000));
    long once = cache.usedBytes();
    cache.put(key, block(1000));
    assertThat(cache.usedBytes()).isEqualTo(once);
    cache.put(new LruBlockCache.Key(6, 0), block(20_000));
    assertThat(cache.get(new LruBlockCache.Key(6, 0))).isNull();
  }

  @Test
  void invalidateFileDropsOnlyThatFile() {
    LruBlockCache cache = new LruBlockCache(1 << 20);
    for (int i = 0; i < 50; i++) {
      cache.put(new LruBlockCache.Key(1, i), block(10));
      cache.put(new LruBlockCache.Key(2, i), block(10));
    }
    cache.invalidateFile(1);
    for (int i = 0; i < 50; i++) {
      assertThat(cache.get(new LruBlockCache.Key(1, i))).isNull();
      assertThat(cache.get(new LruBlockCache.Key(2, i))).isNotNull();
    }
  }
}
