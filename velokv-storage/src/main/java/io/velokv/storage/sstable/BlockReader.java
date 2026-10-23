package io.velokv.storage.sstable;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.CorruptionException;
import io.velokv.storage.common.Entry;
import io.velokv.storage.common.KeyEntry;
import java.nio.ByteBuffer;
import java.util.Arrays;

// A parsed, checksum-verified data block. Immutable and safe to share between threads, which is
// what lets the block cache hand the same instance to many readers.
//
// Complexity: get is O(log e) key comparisons for e entries; iteration is O(1) per entry.
public final class BlockReader {

  private final byte[] data;
  private final int[] offsets;

  private BlockReader(byte[] data, int[] offsets) {
    this.data = data;
    this.offsets = offsets;
  }

  // Verifies the block checksum and parses the block, throwing a corruption error if it fails.
  public static BlockReader parse(byte[] sealed) {
    byte[] payload = Blocks.open(sealed, "data");
    ByteBuffer buf = ByteBuffer.wrap(payload);
    if (payload.length < 4) {
      throw new CorruptionException("data block too short");
    }
    int count = buf.getInt(payload.length - 4);
    int offsetsStart = payload.length - 4 - count * 4;
    if (count < 0 || offsetsStart < 0) {
      throw new CorruptionException("bad entry count " + count + " in data block");
    }
    int[] offsets = new int[count];
    for (int i = 0; i < count; i++) {
      offsets[i] = buf.getInt(offsetsStart + i * 4);
      if (offsets[i] < 0 || offsets[i] >= offsetsStart) {
        throw new CorruptionException("bad entry offset in data block");
      }
    }
    return new BlockReader(Arrays.copyOf(payload, offsetsStart), offsets);
  }

  // Returns the number of entries in the block.
  public int size() {
    return offsets.length;
  }

  // Returns the approximate memory held by this block, used by the cache for accounting.
  public int memoryBytes() {
    return data.length + offsets.length * 4 + 32;
  }

  // Returns the key of the i-th entry.
  public byte[] keyAt(int i) {
    int off = offsets[i];
    int keyLength = ByteBuffer.wrap(data).getInt(off + 1);
    return Arrays.copyOfRange(data, off + 5, off + 5 + keyLength);
  }

  // Returns the key and entry stored at index i.
  public KeyEntry entryAt(int i) {
    ByteBuffer buf = ByteBuffer.wrap(data);
    int off = offsets[i];
    byte flag = buf.get(off);
    int keyLength = buf.getInt(off + 1);
    byte[] key = Arrays.copyOfRange(data, off + 5, off + 5 + keyLength);
    int valueStart = off + 5 + keyLength;
    int valueLength = buf.getInt(valueStart);
    if (flag == BlockBuilder.FLAG_TOMBSTONE) {
      return new KeyEntry(key, Entry.TOMBSTONE);
    }
    byte[] value = Arrays.copyOfRange(data, valueStart + 4, valueStart + 4 + valueLength);
    return new KeyEntry(key, new Entry.Value(value));
  }

  // Binary searches for the first entry whose key is greater than or equal to the target;
  // returns size() if every key is smaller.
  public int lowerBound(byte[] key) {
    int lo = 0;
    int hi = offsets.length;
    while (lo < hi) {
      int mid = (lo + hi) >>> 1;
      if (Bytes.compare(keyAt(mid), key) < 0) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    return lo;
  }

  // Finds the entry for an exact key inside this block using binary search, or null.
  public Entry get(byte[] key) {
    int i = lowerBound(key);
    if (i < offsets.length && Bytes.equals(keyAt(i), key)) {
      return entryAt(i).entry();
    }
    return null;
  }
}
