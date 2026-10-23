package io.velokv.raft.log;

// One Raft log entry. A NOOP is appended by every new leader so that it can commit an entry from
// its own term right away (needed for commitment of older entries and for ReadIndex).
public record LogEntry(long index, long term, Type type, byte[] data) {

  // What the entry carries.
  public enum Type {
    COMMAND,
    NOOP
  }

  // Creates a no-op entry.
  public static LogEntry noop(long index, long term) {
    return new LogEntry(index, term, Type.NOOP, new byte[0]);
  }

  // Returns the approximate size for batching limits.
  public long sizeBytes() {
    return 24L + data.length;
  }
}
