package io.velokv.storage.sstable;

import io.velokv.storage.common.CorruptionException;
import java.nio.ByteBuffer;

// The fixed-size trailer at the very end of an SSTable. Readers start here to find everything
// else. Layout: index handle, bloom handle, meta handle, format version, magic number.
public record Footer(BlockHandle index, BlockHandle bloom, BlockHandle meta) {

  // Identifies VeloKV SSTable files ("VELOKV" plus 0x5554 in ASCII-ish hex).
  public static final long MAGIC = 0x56454C4F4B565354L;

  // Current on-disk format version.
  public static final int VERSION = 1;

  // Total encoded size: three handles, a version int and the magic long.
  public static final int ENCODED_BYTES = 3 * BlockHandle.ENCODED_BYTES + 4 + 8;

  // Writes the footer in fixed size with the magic number at the very end.
  public byte[] encode() {
    ByteBuffer buf = ByteBuffer.allocate(ENCODED_BYTES);
    index.encode(buf);
    bloom.encode(buf);
    meta.encode(buf);
    buf.putInt(VERSION).putLong(MAGIC);
    return buf.array();
  }

  // Reads and validates the footer and rejects files with a wrong magic number or version.
  public static Footer decode(byte[] bytes) {
    if (bytes.length != ENCODED_BYTES) {
      throw new CorruptionException("footer has wrong size " + bytes.length);
    }
    ByteBuffer buf = ByteBuffer.wrap(bytes);
    BlockHandle index = BlockHandle.decode(buf);
    BlockHandle bloom = BlockHandle.decode(buf);
    BlockHandle meta = BlockHandle.decode(buf);
    int version = buf.getInt();
    long magic = buf.getLong();
    if (magic != MAGIC) {
      throw new CorruptionException("not an SSTable: bad magic number");
    }
    if (version != VERSION) {
      throw new CorruptionException("unsupported SSTable version " + version);
    }
    return new Footer(index, bloom, meta);
  }
}
