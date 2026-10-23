package io.velokv.storage.compaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.velokv.storage.common.Entry;
import org.junit.jupiter.api.Test;

class SizeTieredStrategyTest {

  private final SizeTieredStrategy strategy = new SizeTieredStrategy(CompactionOptions.defaults());

  @Test
  void picksNothingWhenTooFewSimilarTables() {
    assertThat(strategy.pick(new long[] {})).isEmpty();
    assertThat(strategy.pick(new long[] {10, 10, 10})).isEmpty();
    assertThat(strategy.pick(new long[] {10, 100, 1000, 10_000})).isEmpty();
  }

  @Test
  void picksContiguousRunOfSimilarSizes() {
    SizeTieredStrategy.Run run = strategy.pick(new long[] {10, 11, 9, 10, 400}).orElseThrow();
    assertThat(run).isEqualTo(new SizeTieredStrategy.Run(0, 4));
    assertThat(run.length()).isEqualTo(4);
  }

  @Test
  void prefersTheSmallestBucket() {
    long[] sizes = {10, 10, 10, 10, 1000, 1000, 1000, 1000};
    assertThat(strategy.pick(sizes)).contains(new SizeTieredStrategy.Run(0, 4));
    long[] reversed = {1000, 1000, 1000, 1000, 10, 10, 10, 10};
    assertThat(strategy.pick(reversed)).contains(new SizeTieredStrategy.Run(4, 8));
  }

  @Test
  void respectsMaxTables() {
    SizeTieredStrategy small = new SizeTieredStrategy(new CompactionOptions(2, 3, 0.5, 1.5));
    assertThat(small.pick(new long[] {5, 5, 5, 5, 5}).orElseThrow().length()).isEqualTo(3);
  }

  @Test
  void tombstoneDropRule() {
    assertThat(Compactor.canDropTombstone(Entry.TOMBSTONE, true)).isTrue();
    assertThat(Compactor.canDropTombstone(Entry.TOMBSTONE, false)).isFalse();
    assertThat(Compactor.canDropTombstone(new Entry.Value(new byte[1]), true)).isFalse();
  }

  @Test
  void optionsValidation() {
    assertThatThrownBy(() -> new CompactionOptions(1, 4, 0.5, 1.5))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new CompactionOptions(4, 4, 0, 1.5))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
