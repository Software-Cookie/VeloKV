package io.velokv.storage.manifest;

import io.velokv.storage.common.CorruptionException;
import io.velokv.storage.sstable.SSTableMetadata;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

// One atomic change to the set of live SSTables: tables added, tables removed, and the next file
// id to hand out. A flush adds one table; a compaction adds its output and removes its inputs.
public record VersionEdit(List<SSTableMetadata> added, List<Long> removed, long nextFileId) {

  public VersionEdit {
    added = List.copyOf(added);
    removed = List.copyOf(removed);
  }

  // Serializes the edit (without framing; the manifest adds length and checksum).
  public byte[] encode() {
    int size = 8 + 4 + 4 + removed.size() * 8;
    for (SSTableMetadata m : added) {
      size += m.encodedSize();
    }
    ByteBuffer buf = ByteBuffer.allocate(size);
    buf.putLong(nextFileId).putInt(added.size());
    for (SSTableMetadata m : added) {
      m.encode(buf);
    }
    buf.putInt(removed.size());
    for (long id : removed) {
      buf.putLong(id);
    }
    return buf.array();
  }

  // Parses an edit previously produced by encode.
  public static VersionEdit decode(byte[] bytes) {
    ByteBuffer buf = ByteBuffer.wrap(bytes);
    long nextFileId = buf.getLong();
    int addedCount = buf.getInt();
    if (addedCount < 0) {
      throw new CorruptionException("bad added count in manifest edit");
    }
    List<SSTableMetadata> added = new ArrayList<>(addedCount);
    for (int i = 0; i < addedCount; i++) {
      added.add(SSTableMetadata.decode(buf));
    }
    int removedCount = buf.getInt();
    if (removedCount < 0 || removedCount * 8L != buf.remaining()) {
      throw new CorruptionException("bad removed count in manifest edit");
    }
    List<Long> removed = new ArrayList<>(removedCount);
    for (int i = 0; i < removedCount; i++) {
      removed.add(buf.getLong());
    }
    return new VersionEdit(added, removed, nextFileId);
  }
}
