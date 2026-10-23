package io.velokv.storage.common;

import java.util.zip.CRC32C;

// CRC32C helpers. CRC32C (Castagnoli) is hardware accelerated on x86 and ARM, so checksumming
// every record and block costs only a few nanoseconds per kilobyte.
public final class Checksums {

  private Checksums() {}

  // Returns the CRC32C of the given byte range as an int.
  public static int crc32c(byte[] data, int offset, int length) {
    CRC32C crc = new CRC32C();
    crc.update(data, offset, length);
    return (int) crc.getValue();
  }

  // Returns the CRC32C of a whole byte array.
  public static int crc32c(byte[] data) {
    return crc32c(data, 0, data.length);
  }
}
