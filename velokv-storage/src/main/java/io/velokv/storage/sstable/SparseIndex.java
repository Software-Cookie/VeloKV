package io.velokv.storage.sstable;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.CorruptionException;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

// One index entry per data block: the block's last key and its handle. Because only one key per
// 4 KB block is kept, the index is small enough to hold in memory for every open SSTable.
//
// Complexity: findBlock is O(log b) for b blocks.
public final class SparseIndex {

  private final List<byte[]> lastKeys = new ArrayList<>();
  private final List<BlockHandle> handles = new ArrayList<>();

  // Records one data block by its last key and handle.
  public void add(byte[] lastKey, BlockHandle handle) {
    lastKeys.add(lastKey);
    handles.add(handle);
  }

  // Binary searches for the first block whose last key is >= the key; returns -1 if none.
  public int findBlock(byte[] key) {
    int lo = 0;
    int hi = lastKeys.size();
    while (lo < hi) {
      int mid = (lo + hi) >>> 1;
      if (Bytes.compare(lastKeys.get(mid), key) < 0) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    return lo < lastKeys.size() ? lo : -1;
  }

  // Returns the handle of the i-th block.
  public BlockHandle handle(int i) {
    return handles.get(i);
  }

  // Returns the number of data blocks.
  public int size() {
    return handles.size();
  }

  // Serializes the index for the index block on disk.
  public byte[] encode() {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.writeBytes(ByteBuffer.allocate(4).putInt(lastKeys.size()).array());
    for (int i = 0; i < lastKeys.size(); i++) {
      byte[] key = lastKeys.get(i);
      ByteBuffer buf = ByteBuffer.allocate(4 + key.length + BlockHandle.ENCODED_BYTES);
      buf.putInt(key.length).put(key);
      handles.get(i).encode(buf);
      out.writeBytes(buf.array());
    }
    return out.toByteArray();
  }

  // Parses the index block back into memory.
  public static SparseIndex decode(byte[] bytes) {
    ByteBuffer buf = ByteBuffer.wrap(bytes);
    int count = buf.getInt();
    if (count < 0) {
      throw new CorruptionException("bad index entry count");
    }
    SparseIndex index = new SparseIndex();
    for (int i = 0; i < count; i++) {
      int keyLength = buf.getInt();
      if (keyLength < 0 || keyLength > buf.remaining()) {
        throw new CorruptionException("bad index key length");
      }
      byte[] key = new byte[keyLength];
      buf.get(key);
      index.add(key, BlockHandle.decode(buf));
    }
    return index;
  }
}
