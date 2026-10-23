package io.velokv.storage.sstable;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.Entry;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

// Collects sorted entries into one data block. Payload layout:
//   entries:  [flag:byte 0=value 1=tombstone][keyLength:int][key][valueLength:int][value] ...
//   offsets:  [entryOffset:int] ...   (lets readers binary-search inside the block)
//   [entryCount:int]
public final class BlockBuilder {

  static final byte FLAG_VALUE = 0;
  static final byte FLAG_TOMBSTONE = 1;

  private final int targetBytes;
  private final ByteArrayOutputStream data = new ByteArrayOutputStream();
  private final List<Integer> offsets = new ArrayList<>();
  private byte[] lastKey;

  // Creates a builder that reports full once the block reaches about targetBytes.
  public BlockBuilder(int targetBytes) {
    this.targetBytes = targetBytes;
  }

  // Appends one entry and requires that keys arrive in strictly increasing order.
  public void add(byte[] key, Entry entry) {
    if (lastKey != null && Bytes.compare(lastKey, key) >= 0) {
      throw new IllegalArgumentException("keys must be strictly increasing");
    }
    offsets.add(data.size());
    byte[] value =
        switch (entry) {
          case Entry.Value v -> v.bytes();
          case Entry.Tombstone t -> Bytes.EMPTY;
        };
    ByteBuffer header = ByteBuffer.allocate(1 + 4);
    header.put(entry instanceof Entry.Tombstone ? FLAG_TOMBSTONE : FLAG_VALUE).putInt(key.length);
    data.writeBytes(header.array());
    data.writeBytes(key);
    data.writeBytes(ByteBuffer.allocate(4).putInt(value.length).array());
    data.writeBytes(value);
    lastKey = key;
  }

  // Returns true when the block has reached the target size of about 4 KB.
  public boolean isFull() {
    return estimatedSize() >= targetBytes;
  }

  // Returns true if no entry was added since the last reset.
  public boolean isEmpty() {
    return offsets.isEmpty();
  }

  // Returns the payload size if the block were finished now.
  public int estimatedSize() {
    return data.size() + offsets.size() * 4 + 4;
  }

  // Returns the finished block bytes with the CRC32C checksum appended.
  public byte[] finish() {
    ByteBuffer tail = ByteBuffer.allocate(offsets.size() * 4 + 4);
    for (int off : offsets) {
      tail.putInt(off);
    }
    tail.putInt(offsets.size());
    data.writeBytes(tail.array());
    return Blocks.seal(data.toByteArray());
  }

  // Returns the last key added, used as the index key for this block.
  public byte[] lastKey() {
    return lastKey;
  }

  // Clears the builder so it can be reused for the next block.
  public void reset() {
    data.reset();
    offsets.clear();
    lastKey = null;
  }
}
