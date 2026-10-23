package io.velokv.storage.bloom;

import io.velokv.storage.common.CorruptionException;
import io.velokv.storage.common.MurmurHash3;
import java.nio.ByteBuffer;

// A Bloom filter written from scratch: m bits, k hash functions, no false negatives.
//
// Sizing for n keys and target false-positive rate p:
//   m = -n * ln(p) / (ln 2)^2        (bits)
//   k = (m / n) * ln 2               (hash functions, rounded, at least 1)
// Expected false-positive rate after inserting n keys:  (1 - e^(-k*n/m))^k
//
// Hashing: Kirsch-Mitzenmacher double hashing. One MurmurHash3 call gives h1 and h2; the i-th
// probe is h1 + i*h2 (mod m). This is as good as k independent hashes asymptotically.
//
// Complexity: add and mightContain are O(k) plus one hash of the key; space is m bits.
// Thread-safety: build on one thread, then read from many (it is immutable after building).
public final class BloomFilter {

  private final long bitCount;
  private final int hashCount;
  private final long[] words;
  private long insertedKeys;

  private BloomFilter(long bitCount, int hashCount, long[] words, long insertedKeys) {
    this.bitCount = bitCount;
    this.hashCount = hashCount;
    this.words = words;
    this.insertedKeys = insertedKeys;
  }

  // Creates an empty filter sized for n expected keys and target false-positive rate p.
  public static BloomFilter create(long expectedKeys, double falsePositiveRate) {
    if (falsePositiveRate <= 0 || falsePositiveRate >= 1) {
      throw new IllegalArgumentException("false-positive rate must be in (0, 1)");
    }
    long n = Math.max(1, expectedKeys);
    long m = optimalBits(n, falsePositiveRate);
    int k = optimalHashes(m, n);
    return new BloomFilter(m, k, new long[(int) ((m + 63) / 64)], 0);
  }

  // Computes the optimal number of bits m from n and p, at least 64.
  public static long optimalBits(long n, double p) {
    double m = -n * Math.log(p) / (Math.log(2) * Math.log(2));
    return Math.max(64, (long) Math.ceil(m));
  }

  // Computes the optimal number of hash functions k from m and n, at least 1.
  public static int optimalHashes(long m, long n) {
    return Math.max(1, (int) Math.round((double) m / n * Math.log(2)));
  }

  // Sets the k bit positions for this key.
  public void add(byte[] key) {
    long[] h = MurmurHash3.hash128(key, 0);
    long combined = h[0];
    for (int i = 0; i < hashCount; i++) {
      long bit = (combined & Long.MAX_VALUE) % bitCount;
      words[(int) (bit >>> 6)] |= 1L << bit;
      combined += h[1];
    }
    insertedKeys++;
  }

  // Returns false if the key is definitely absent and true if it might be present.
  public boolean mightContain(byte[] key) {
    long[] h = MurmurHash3.hash128(key, 0);
    long combined = h[0];
    for (int i = 0; i < hashCount; i++) {
      long bit = (combined & Long.MAX_VALUE) % bitCount;
      if ((words[(int) (bit >>> 6)] & (1L << bit)) == 0) {
        return false;
      }
      combined += h[1];
    }
    return true;
  }

  // Returns the theoretical false-positive rate for the current m, k and number of added keys.
  public double expectedFalsePositiveRate() {
    return Math.pow(1 - Math.exp(-(double) hashCount * insertedKeys / bitCount), hashCount);
  }

  // Returns m, the number of bits.
  public long bitCount() {
    return bitCount;
  }

  // Returns k, the number of hash functions.
  public int hashCount() {
    return hashCount;
  }

  // Writes m, k, the inserted count and the bit array into bytes for storing in an SSTable.
  public byte[] serialize() {
    ByteBuffer buf = ByteBuffer.allocate(8 + 4 + 8 + 4 + words.length * 8);
    buf.putLong(bitCount).putInt(hashCount).putLong(insertedKeys).putInt(words.length);
    for (long w : words) {
      buf.putLong(w);
    }
    return buf.array();
  }

  // Rebuilds a filter from bytes previously produced by serialize.
  public static BloomFilter deserialize(byte[] bytes) {
    ByteBuffer buf = ByteBuffer.wrap(bytes);
    long m = buf.getLong();
    int k = buf.getInt();
    long inserted = buf.getLong();
    int wordCount = buf.getInt();
    if (m <= 0 || k <= 0 || wordCount != (m + 63) / 64 || buf.remaining() != wordCount * 8) {
      throw new CorruptionException("bad bloom filter block");
    }
    long[] words = new long[wordCount];
    for (int i = 0; i < wordCount; i++) {
      words[i] = buf.getLong();
    }
    return new BloomFilter(m, k, words, inserted);
  }
}
