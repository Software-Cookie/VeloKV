package io.velokv.storage.engine;

// Result of looking a key up in one layer of the LSM-tree. Deleted means a tombstone was found,
// which must stop the search: older layers may still hold a stale value for the key.
public sealed interface LookupResult
    permits LookupResult.Found, LookupResult.Deleted, LookupResult.Absent {

  // The layer holds a live value.
  record Found(byte[] value) implements LookupResult {}

  // The layer holds a tombstone.
  enum Deleted implements LookupResult {
    INSTANCE
  }

  // The layer knows nothing about the key.
  enum Absent implements LookupResult {
    INSTANCE
  }
}
