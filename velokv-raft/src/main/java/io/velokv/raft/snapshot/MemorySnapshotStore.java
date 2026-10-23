package io.velokv.raft.snapshot;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Arrays;
import java.util.Optional;

// Keeps the newest snapshot in memory. Used by the deterministic simulator, where this object
// plays the role of a member's disk and survives simulated crashes.
public final class MemorySnapshotStore implements SnapshotStore {

  private Meta latest;
  private byte[] bytes;

  // Returns the newest snapshot.
  @Override
  public synchronized Optional<Meta> latest() {
    return Optional.ofNullable(latest);
  }

  // Starts collecting a snapshot in a byte buffer.
  @Override
  public Writer begin(long index, long term) {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    return new Writer() {
      // Returns the in-memory buffer.
      @Override
      public OutputStream stream() {
        return buffer;
      }

      // Returns bytes written so far.
      @Override
      public long bytesWritten() {
        return buffer.size();
      }

      // Returns the covered index.
      @Override
      public long index() {
        return index;
      }

      // Returns the covered term.
      @Override
      public long term() {
        return term;
      }

      // Makes this the newest snapshot.
      @Override
      public Meta commit() {
        synchronized (MemorySnapshotStore.this) {
          bytes = buffer.toByteArray();
          latest = new Meta(index, term, bytes.length);
          return latest;
        }
      }

      // Drops the buffer.
      @Override
      public void abort() {
        buffer.reset();
      }
    };
  }

  // Opens the newest snapshot.
  @Override
  public synchronized InputStream openLatest() {
    if (latest == null) {
      throw new IllegalStateException("no snapshot");
    }
    return new ByteArrayInputStream(bytes);
  }

  // Returns one chunk of the snapshot, failing if a newer one replaced it.
  @Override
  public synchronized byte[] readChunk(Meta meta, long offset, int maxBytes) {
    if (latest == null || latest.index() != meta.index() || latest.term() != meta.term()) {
      throw new IllegalStateException("snapshot " + meta + " no longer exists");
    }
    int from = (int) Math.min(offset, bytes.length);
    return Arrays.copyOfRange(bytes, from, Math.min(bytes.length, from + maxBytes));
  }
}
