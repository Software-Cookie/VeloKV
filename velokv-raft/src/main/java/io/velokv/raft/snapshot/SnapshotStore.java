package io.velokv.raft.snapshot;

import java.io.InputStream;
import java.io.OutputStream;
import java.util.Optional;

// Durable storage for state-machine snapshots. Only the newest committed snapshot matters; older
// ones are deleted when a new one is committed. A snapshot is identified by the last log index and
// term it covers.
public interface SnapshotStore {

  // Identifies a committed snapshot.
  record Meta(long index, long term, long sizeBytes) {}

  // A snapshot being written (taken locally or received from a leader).
  interface Writer {
    // Returns the stream to write snapshot bytes to.
    OutputStream stream();

    // Returns how many bytes were written so far.
    long bytesWritten();

    // Returns the last log index the snapshot covers.
    long index();

    // Returns the term of that index.
    long term();

    // Makes the snapshot durable and the newest one; deletes older snapshots.
    Meta commit();

    // Discards the partial snapshot.
    void abort();
  }

  // Returns the newest committed snapshot, if any.
  Optional<Meta> latest();

  // Starts writing a snapshot that covers the log up to index (with that index's term).
  Writer begin(long index, long term);

  // Opens the newest committed snapshot for reading.
  InputStream openLatest();

  // Reads up to maxBytes of the given snapshot starting at offset; fails if it no longer exists.
  byte[] readChunk(Meta meta, long offset, int maxBytes);
}
