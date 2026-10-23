package io.velokv.storage.engine;

import io.velokv.storage.sstable.SSTableReader;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

// Owns the engine's mutable state: the current EngineState, the write lock that orders every
// change, the "flush finished" condition, and the background-error flag.
//
// Readers call acquire()/release() and never block: acquire() pins the current Version with a
// lock-free reference count. Writers and background jobs swap in a new EngineState under the
// write lock (copy-on-write), then drop the engine's reference to the old Version.
final class StateHolder implements BackgroundJobs.Engine {

  final ReentrantLock writeLock = new ReentrantLock();
  private final Condition flushDone = writeLock.newCondition();
  private volatile EngineState state;
  private volatile Throwable backgroundError;
  private volatile boolean closed;

  // Starts with the recovered state.
  StateHolder(EngineState initial) {
    this.state = initial;
  }

  // Returns the current state without pinning it; safe for fields that never change files.
  EngineState current() {
    return state;
  }

  // Replaces the state; the caller holds the write lock.
  void set(EngineState next) {
    state = next;
  }

  // Returns the current state with its Version pinned; spins only across a concurrent install.
  @Override
  public EngineState acquire() {
    while (true) {
      ensureOpen();
      EngineState s = state;
      if (s.version().tryRef()) {
        return s;
      }
      Thread.onSpinWait();
    }
  }

  // Unpins the Version of a state returned by acquire().
  @Override
  public void release(EngineState s) {
    s.version().release();
  }

  // Prepends the flushed table to a new Version, clears the immutable memtable, wakes writers.
  @Override
  public void installFlush(SSTableReader reader) {
    writeLock.lock();
    try {
      EngineState s = state;
      Version next = s.version();
      if (reader != null) {
        List<SSTableReader> tables = new ArrayList<>(next.tables().size() + 1);
        tables.add(reader);
        tables.addAll(next.tables());
        next = new Version(tables);
      }
      state = new EngineState(s.active(), null, next);
      if (next != s.version()) {
        s.version().release();
      }
      flushDone.signalAll();
    } finally {
      writeLock.unlock();
    }
  }

  // Swaps the compacted run for its output in a new Version and marks the inputs obsolete.
  @Override
  public void installCompaction(List<SSTableReader> run, SSTableReader output) {
    writeLock.lock();
    try {
      EngineState s = state;
      List<SSTableReader> current = s.version().tables();
      int start = current.indexOf(run.get(0));
      if (start < 0 || !current.subList(start, start + run.size()).equals(run)) {
        throw new IllegalStateException("compacted run is no longer contiguous");
      }
      List<SSTableReader> next = new ArrayList<>(current.subList(0, start));
      if (output != null) {
        next.add(output);
      }
      next.addAll(current.subList(start + run.size(), current.size()));
      run.forEach(SSTableReader::markObsolete);
      state = new EngineState(s.active(), s.immutable(), new Version(next));
      s.version().release();
    } finally {
      writeLock.unlock();
    }
  }

  // Stores the error so writers fail fast, and wakes waiting writers.
  @Override
  public void onBackgroundError(Throwable error) {
    writeLock.lock();
    try {
      backgroundError = error;
      flushDone.signalAll();
    } finally {
      writeLock.unlock();
    }
  }

  // Blocks the writer while a previous immutable memtable is still being flushed; the caller
  // holds the write lock (the condition releases it while waiting).
  void waitForFlushIfBehind() {
    while (state.immutable() != null) {
      flushDone.awaitUninterruptibly();
      ensureWritable();
    }
  }

  // Marks the engine closed; returns false if it already was.
  boolean markClosed() {
    writeLock.lock();
    try {
      if (closed) {
        return false;
      }
      closed = true;
      return true;
    } finally {
      writeLock.unlock();
    }
  }

  // Throws if the engine is closed or a background job failed.
  void ensureWritable() {
    ensureOpen();
    if (backgroundError != null) {
      throw new IllegalStateException("background job failed", backgroundError);
    }
  }

  // Throws if the engine was closed.
  void ensureOpen() {
    if (closed) {
      throw new IllegalStateException("engine is closed");
    }
  }
}
