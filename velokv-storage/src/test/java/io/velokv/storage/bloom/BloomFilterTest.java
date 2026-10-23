package io.velokv.storage.bloom;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.CorruptionException;
import io.velokv.storage.common.MurmurHash3;
import org.junit.jupiter.api.Test;

class BloomFilterTest {

  @Test
  void murmurMatchesReferenceVectors() {
    // Vectors produced by the reference C++ implementation (via the Python mmh3 package).
    assertThat(MurmurHash3.hash128(new byte[0], 0)).containsExactly(0L, 0L);
    assertThat(MurmurHash3.hash128(Bytes.utf8("hello"), 0))
        .containsExactly(-3758069500696749310L, 6565844092913065241L);
    assertThat(MurmurHash3.hash128(Bytes.utf8("hello"), 42))
        .containsExactly(-4271466569069007096L, 2536855305735617658L);
    assertThat(MurmurHash3.hash128(Bytes.utf8("The quick brown fox jumps over the lazy dog"), 0))
        .containsExactly(-2068352364225029268L, 8809951995912426311L);
    byte[] thirtyOne = new byte[31];
    for (int i = 0; i < 31; i++) {
      thirtyOne[i] = (byte) i;
    }
    assertThat(MurmurHash3.hash128(thirtyOne, 7))
        .containsExactly(303528245400696702L, 6529727485466763548L);
    assertThat(MurmurHash3.hash64(Bytes.utf8("velokv-key-0001"))).isEqualTo(-3931314068087499644L);
  }

  @Test
  void sizingFormulas() {
    // n = 1,000,000 and p = 1% -> about 9.59 bits per key and k = 7.
    long m = BloomFilter.optimalBits(1_000_000, 0.01);
    assertThat(m).isBetween(9_585_000L, 9_586_000L);
    assertThat(BloomFilter.optimalHashes(m, 1_000_000)).isEqualTo(7);
    assertThat(BloomFilter.optimalBits(1, 0.5)).isEqualTo(64);
    assertThat(BloomFilter.optimalHashes(64, 1000)).isEqualTo(1);
  }

  @Test
  void neverReturnsFalseNegatives() {
    BloomFilter f = BloomFilter.create(10_000, 0.01);
    for (int i = 0; i < 10_000; i++) {
      f.add(Bytes.utf8("member-" + i));
    }
    for (int i = 0; i < 10_000; i++) {
      assertThat(f.mightContain(Bytes.utf8("member-" + i))).isTrue();
    }
  }

  @Test
  void measuredFalsePositiveRateIsWithinTenPercentOfTheory() {
    int n = 100_000;
    BloomFilter f = BloomFilter.create(n, 0.01);
    for (int i = 0; i < n; i++) {
      f.add(Bytes.utf8("member-" + i));
    }
    int trials = 1_000_000;
    int falsePositives = 0;
    for (int i = 0; i < trials; i++) {
      if (f.mightContain(Bytes.utf8("stranger-" + i))) {
        falsePositives++;
      }
    }
    double measured = (double) falsePositives / trials;
    double theory = f.expectedFalsePositiveRate();
    assertThat(theory).isBetween(0.009, 0.011);
    assertThat(Math.abs(measured - theory) / theory).isLessThan(0.10);
  }

  @Test
  void serializationRoundTripKeepsAnswers() {
    BloomFilter f = BloomFilter.create(1000, 0.05);
    for (int i = 0; i < 1000; i++) {
      f.add(Bytes.utf8("k" + i));
    }
    BloomFilter g = BloomFilter.deserialize(f.serialize());
    assertThat(g.bitCount()).isEqualTo(f.bitCount());
    assertThat(g.hashCount()).isEqualTo(f.hashCount());
    assertThat(g.expectedFalsePositiveRate()).isEqualTo(f.expectedFalsePositiveRate());
    for (int i = 0; i < 2000; i++) {
      byte[] key = Bytes.utf8("k" + i);
      assertThat(g.mightContain(key)).isEqualTo(f.mightContain(key));
    }
  }

  @Test
  void rejectsBadInput() {
    assertThatThrownBy(() -> BloomFilter.create(10, 0))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> BloomFilter.create(10, 1))
        .isInstanceOf(IllegalArgumentException.class);
    byte[] bad = BloomFilter.create(10, 0.1).serialize();
    bad[3] = 0x7F;
    assertThatThrownBy(() -> BloomFilter.deserialize(bad)).isInstanceOf(CorruptionException.class);
  }
}
