package io.velokv.storage.common;

// MurmurHash3, x64 128-bit variant (Austin Appleby's public-domain algorithm), written from
// scratch. Used by the Bloom filter (two 64-bit halves drive double hashing) and by the
// consistent-hash ring (first 64 bits as the ring position).
//
// Complexity: O(n) in the input length, processing 16 bytes per round.
public final class MurmurHash3 {

  private static final long C1 = 0x87c37b91114253d5L;
  private static final long C2 = 0x4cf5ad432745937fL;

  private MurmurHash3() {}

  // Computes the 128-bit MurmurHash3 of the bytes and returns the two 64-bit halves.
  public static long[] hash128(byte[] data, int seed) {
    final int length = data.length;
    final int blocks = length / 16;
    long h1 = seed & 0xFFFFFFFFL;
    long h2 = seed & 0xFFFFFFFFL;

    for (int i = 0; i < blocks; i++) {
      long k1 = getLongLittleEndian(data, i * 16);
      long k2 = getLongLittleEndian(data, i * 16 + 8);
      h1 ^= mixK1(k1);
      h1 = Long.rotateLeft(h1, 27);
      h1 += h2;
      h1 = h1 * 5 + 0x52dce729;
      h2 ^= mixK2(k2);
      h2 = Long.rotateLeft(h2, 31);
      h2 += h1;
      h2 = h2 * 5 + 0x38495ab5;
    }

    long k1 = 0;
    long k2 = 0;
    int tail = blocks * 16;
    int rem = length & 15;
    for (int i = rem - 1; i >= 8; i--) {
      k2 ^= (data[tail + i] & 0xFFL) << ((i - 8) * 8);
    }
    for (int i = Math.min(rem, 8) - 1; i >= 0; i--) {
      k1 ^= (data[tail + i] & 0xFFL) << (i * 8);
    }
    if (rem > 8) {
      h2 ^= mixK2(k2);
    }
    if (rem > 0) {
      h1 ^= mixK1(k1);
    }

    h1 ^= length;
    h2 ^= length;
    h1 += h2;
    h2 += h1;
    h1 = fmix64(h1);
    h2 = fmix64(h2);
    h1 += h2;
    h2 += h1;
    return new long[] {h1, h2};
  }

  // Returns only the first 64 bits of the 128-bit hash with seed 0, used as a ring position.
  public static long hash64(byte[] data) {
    return hash128(data, 0)[0];
  }

  // Scrambles the first key word of a block.
  private static long mixK1(long k1) {
    k1 *= C1;
    k1 = Long.rotateLeft(k1, 31);
    return k1 * C2;
  }

  // Scrambles the second key word of a block.
  private static long mixK2(long k2) {
    k2 *= C2;
    k2 = Long.rotateLeft(k2, 33);
    return k2 * C1;
  }

  // Mixes the bits of a 64-bit value in the final step of the algorithm (avalanche).
  static long fmix64(long k) {
    k ^= k >>> 33;
    k *= 0xff51afd7ed558ccdL;
    k ^= k >>> 33;
    k *= 0xc4ceb9fe1a85ec53L;
    k ^= k >>> 33;
    return k;
  }

  // Reads 8 bytes starting at offset as a little-endian long.
  private static long getLongLittleEndian(byte[] b, int off) {
    return (b[off] & 0xFFL)
        | (b[off + 1] & 0xFFL) << 8
        | (b[off + 2] & 0xFFL) << 16
        | (b[off + 3] & 0xFFL) << 24
        | (b[off + 4] & 0xFFL) << 32
        | (b[off + 5] & 0xFFL) << 40
        | (b[off + 6] & 0xFFL) << 48
        | (b[off + 7] & 0xFFL) << 56;
  }
}
