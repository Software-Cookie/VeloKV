package io.velokv.raft.log;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

// The replicated log of one Raft member, indexed from 1. Entries up to snapshotIndex have been
// compacted into a snapshot; their last term is remembered so consistency checks still work at
// the boundary.
//
// All entries after the snapshot are kept in memory (bounded by the snapshot threshold) and,
// unless the log is in-memory, mirrored to an append-only LogFile. append() and truncateFrom()
// are durable when they return.
//
// Thread-safety: used only from its RaftNode's event thread.
// Complexity: termAt/entry O(1); lastIndexOfTerm / firstIndexOfTerm O(entries of that range).
public final class RaftLog implements AutoCloseable {

  private final ArrayList<LogEntry> entries = new ArrayList<>();
  private final LogFile file;
  private long snapshotIndex;
  private long snapshotTerm;

  private RaftLog(LogFile file) {
    this.file = file;
  }

  // Creates a log that lives only in memory (for the simulator and unit tests).
  public static RaftLog inMemory() {
    return new RaftLog(null);
  }

  // Opens dir/raft.log and rebuilds the log from its records.
  public static RaftLog open(Path dir, boolean fsync) {
    LogFile file = LogFile.open(dir, fsync);
    RaftLog log = new RaftLog(file);
    LogFile.Loaded loaded = file.load();
    log.snapshotIndex = loaded.baseIndex();
    log.snapshotTerm = loaded.baseTerm();
    log.entries.addAll(loaded.entries());
    return log;
  }

  // Returns the index of the first entry still in the log.
  public long firstIndex() {
    return snapshotIndex + 1;
  }

  // Returns the index of the last entry (or the snapshot index if the log is empty).
  public long lastIndex() {
    return snapshotIndex + entries.size();
  }

  // Returns the term of the last entry.
  public long lastTerm() {
    return entries.isEmpty() ? snapshotTerm : entries.get(entries.size() - 1).term();
  }

  // Returns the index covered by the latest snapshot.
  public long snapshotIndex() {
    return snapshotIndex;
  }

  // Returns the term of the entry at the snapshot index.
  public long snapshotTerm() {
    return snapshotTerm;
  }

  // Returns the term of the entry at the index; index 0 has term 0 and the snapshot index has
  // the snapshot term. Throws for compacted or missing indexes.
  public long termAt(long index) {
    if (index == snapshotIndex) {
      return snapshotTerm;
    }
    return entry(index).term();
  }

  // Returns true if the term at this index is known (not compacted, not past the end).
  public boolean hasTermAt(long index) {
    return index >= snapshotIndex && index <= lastIndex();
  }

  // Returns the entry at the index, which must be after the snapshot and not past the end.
  public LogEntry entry(long index) {
    if (index <= snapshotIndex || index > lastIndex()) {
      throw new IndexOutOfBoundsException(
          "index " + index + " outside log (" + snapshotIndex + ", " + lastIndex() + "]");
    }
    return entries.get((int) (index - snapshotIndex - 1));
  }

  // Returns up to maxCount entries starting at the index, stopping early once maxBytes is reached
  // (at least one entry is always returned if available).
  public List<LogEntry> entriesFrom(long index, int maxCount, long maxBytes) {
    List<LogEntry> out = new ArrayList<>();
    long bytes = 0;
    for (long i = index; i <= lastIndex() && out.size() < maxCount; i++) {
      LogEntry e = entry(i);
      if (!out.isEmpty() && bytes + e.sizeBytes() > maxBytes) {
        break;
      }
      out.add(e);
      bytes += e.sizeBytes();
    }
    return out;
  }

  // Appends entries to the end (indexes must continue the log) and makes them durable.
  public void append(List<LogEntry> newEntries) {
    if (newEntries.isEmpty()) {
      return;
    }
    long expected = lastIndex() + 1;
    for (LogEntry e : newEntries) {
      if (e.index() != expected++) {
        throw new IllegalArgumentException("non-contiguous append at index " + e.index());
      }
    }
    if (file != null) {
      file.append(newEntries);
    }
    entries.addAll(newEntries);
  }

  // Deletes the entry at the index and every entry after it (conflict resolution).
  public void truncateFrom(long index) {
    if (index <= snapshotIndex) {
      throw new IllegalArgumentException("cannot truncate into the snapshot");
    }
    if (index > lastIndex()) {
      return;
    }
    if (file != null) {
      file.truncate(index);
    }
    entries.subList((int) (index - snapshotIndex - 1), entries.size()).clear();
  }

  // Removes every entry up to and including the index after a snapshot was taken there.
  public void compactUpTo(long index, long term) {
    if (index <= snapshotIndex) {
      return;
    }
    if (index > lastIndex()) {
      throw new IllegalArgumentException("cannot compact past the end of the log");
    }
    entries.subList(0, (int) (index - snapshotIndex)).clear();
    snapshotIndex = index;
    snapshotTerm = term;
    if (file != null) {
      file.rewrite(snapshotIndex, snapshotTerm, entries);
    }
  }

  // Discards the whole log and restarts it right after an installed snapshot.
  public void resetTo(long index, long term) {
    entries.clear();
    snapshotIndex = index;
    snapshotTerm = term;
    if (file != null) {
      file.rewrite(snapshotIndex, snapshotTerm, entries);
    }
  }

  // Returns the last index holding the given term, or 0 if the log has no entry of that term.
  public long lastIndexOfTerm(long term) {
    for (long i = lastIndex(); i > snapshotIndex; i--) {
      long t = entry(i).term();
      if (t == term) {
        return i;
      }
      if (t < term) {
        return 0;
      }
    }
    return snapshotTerm == term ? snapshotIndex : 0;
  }

  // Returns the first index of the run of entries with the same term that contains the index.
  public long firstIndexOfTerm(long index) {
    long term = termAt(index);
    long i = index;
    while (i - 1 > snapshotIndex && entry(i - 1).term() == term) {
      i--;
    }
    return i;
  }

  // Closes the backing file.
  @Override
  public void close() {
    if (file != null) {
      file.close();
    }
  }
}
