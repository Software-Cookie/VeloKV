package io.velokv.storage.sstable;

import io.velokv.storage.common.Checksums;
import io.velokv.storage.common.CorruptionException;
import java.nio.ByteBuffer;
import java.util.Arrays;

// Every SSTable block is stored as [payload][crc32c(payload):int]. These helpers add and verify
// that trailer.
final class Blocks {

  // Size of the checksum trailer.
  static final int TRAILER_BYTES = 4;

  private Blocks() {}

  // Returns the payload followed by its CRC32C.
  static byte[] seal(byte[] payload) {
    byte[] out = Arrays.copyOf(payload, payload.length + TRAILER_BYTES);
    ByteBuffer.wrap(out).putInt(payload.length, Checksums.crc32c(payload));
    return out;
  }

  // Verifies the trailer and returns the payload, throwing a corruption error on mismatch.
  static byte[] open(byte[] sealed, String what) {
    if (sealed.length < TRAILER_BYTES) {
      throw new CorruptionException(what + " block too short");
    }
    int payloadLength = sealed.length - TRAILER_BYTES;
    int stored = ByteBuffer.wrap(sealed).getInt(payloadLength);
    if (Checksums.crc32c(sealed, 0, payloadLength) != stored) {
      throw new CorruptionException(what + " block checksum mismatch");
    }
    return Arrays.copyOf(sealed, payloadLength);
  }
}
