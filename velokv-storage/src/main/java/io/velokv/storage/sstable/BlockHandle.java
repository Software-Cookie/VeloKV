package io.velokv.storage.sstable;

import java.nio.ByteBuffer;

// Points to a block inside an SSTable file: byte offset and total size (including its checksum).
public record BlockHandle(long offset, int size) {

  // Number of bytes an encoded handle occupies.
  public static final int ENCODED_BYTES = 12;

  // Writes offset and size into the buffer.
  public void encode(ByteBuffer buf) {
    buf.putLong(offset).putInt(size);
  }

  // Reads offset and size back from the buffer.
  public static BlockHandle decode(ByteBuffer buf) {
    return new BlockHandle(buf.getLong(), buf.getInt());
  }
}
