package io.velokv.storage.common;

// A versioned cell in the LSM-tree: either a live value or a tombstone marking a delete.
// Tombstones must survive until compaction proves no older copy of the key exists.
public sealed interface Entry permits Entry.Value, Entry.Tombstone {

  // Shared tombstone instance; tombstones carry no data.
  Tombstone TOMBSTONE = new Tombstone();

  // Returns the number of payload bytes this entry holds.
  int size();

  // A live value.
  record Value(byte[] bytes) implements Entry {
    // Returns the value length in bytes.
    @Override
    public int size() {
      return bytes.length;
    }
  }

  // A delete marker.
  record Tombstone() implements Entry {
    // Tombstones carry no payload.
    @Override
    public int size() {
      return 0;
    }
  }
}
