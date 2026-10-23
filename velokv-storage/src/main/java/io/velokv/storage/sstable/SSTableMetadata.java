package io.velokv.storage.sstable;

import io.velokv.storage.common.CorruptionException;
import java.nio.ByteBuffer;

// Facts about one SSTable, stored in its meta block and in the manifest. maxSequence orders
// tables by age: a table with a higher maxSequence holds newer data.
public record SSTableMetadata(
    long fileId,
    long fileSize,
    long entryCount,
    long tombstoneCount,
    byte[] minKey,
    byte[] maxKey,
    long maxSequence) {

  // Returns the file name used for the table with this id, e.g. 00000042.sst.
  public static String fileName(long fileId) {
    return String.format("%08d.sst", fileId);
  }

  // Returns this table's file name.
  public String fileName() {
    return fileName(fileId);
  }

  // Returns the number of bytes encode() will produce.
  public int encodedSize() {
    return 8 * 5 + 4 + minKey.length + 4 + maxKey.length;
  }

  // Writes every field into the buffer.
  public void encode(ByteBuffer buf) {
    buf.putLong(fileId).putLong(fileSize).putLong(entryCount).putLong(tombstoneCount);
    buf.putLong(maxSequence);
    buf.putInt(minKey.length).put(minKey);
    buf.putInt(maxKey.length).put(maxKey);
  }

  // Reads every field back from the buffer.
  public static SSTableMetadata decode(ByteBuffer buf) {
    long fileId = buf.getLong();
    long fileSize = buf.getLong();
    long entries = buf.getLong();
    long tombstones = buf.getLong();
    long maxSeq = buf.getLong();
    byte[] min = readKey(buf);
    byte[] max = readKey(buf);
    return new SSTableMetadata(fileId, fileSize, entries, tombstones, min, max, maxSeq);
  }

  // Reads a length-prefixed key, rejecting impossible lengths.
  private static byte[] readKey(ByteBuffer buf) {
    int length = buf.getInt();
    if (length < 0 || length > buf.remaining()) {
      throw new CorruptionException("bad key length in SSTable metadata");
    }
    byte[] key = new byte[length];
    buf.get(key);
    return key;
  }

  // Returns a copy with the file size filled in (known only after the footer is written).
  SSTableMetadata withFileSize(long size) {
    return new SSTableMetadata(
        fileId, size, entryCount, tombstoneCount, minKey, maxKey, maxSequence);
  }
}
