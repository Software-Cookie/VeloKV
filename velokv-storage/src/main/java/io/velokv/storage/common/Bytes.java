package io.velokv.storage.common;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;

// Static helpers for byte-array keys. Keys are always compared as unsigned bytes so that
// 0xFF sorts after 0x01, which matches the on-disk order of SSTables.
public final class Bytes {

  // Comparator that orders byte arrays lexicographically by unsigned byte value.
  public static final Comparator<byte[]> COMPARATOR = Bytes::compare;

  // Shared empty array used for tombstone values and unbounded range ends.
  public static final byte[] EMPTY = new byte[0];

  private static final HexFormat HEX = HexFormat.of();

  private Bytes() {}

  // Compares two byte arrays lexicographically treating each byte as unsigned.
  // Complexity: O(min(a.length, b.length)); uses the JDK's vectorized mismatch.
  public static int compare(byte[] a, byte[] b) {
    return Arrays.compareUnsigned(a, b);
  }

  // Returns true when the two byte arrays hold exactly the same bytes.
  public static boolean equals(byte[] a, byte[] b) {
    return Arrays.equals(a, b);
  }

  // Converts a byte array to a readable hex string for logs and error messages.
  public static String toHex(byte[] bytes) {
    return HEX.formatHex(bytes);
  }

  // Encodes a string as UTF-8 bytes.
  public static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  // Decodes UTF-8 bytes into a string.
  public static String string(byte[] bytes) {
    return new String(bytes, StandardCharsets.UTF_8);
  }

  // Returns true if the key is inside [start, end); an empty end means no upper bound.
  public static boolean inRange(byte[] key, byte[] start, byte[] end) {
    return compare(key, start) >= 0 && (end.length == 0 || compare(key, end) < 0);
  }
}
