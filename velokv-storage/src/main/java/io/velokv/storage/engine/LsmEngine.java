package io.velokv.storage.engine;

import io.velokv.storage.cache.LruBlockCache;
import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.Entry;
import io.velokv.storage.iterator.KvIterator;
import io.velokv.storage.iterator.MergingIterator;
import io.velokv.storage.iterator.TombstoneFilteringIterator;
import io.velokv.storage.manifest.Manifest;
import io.velokv.storage.memtable.MemTable;
import io.velokv.storage.sstable.SSTableReader;
import io.velokv.storage.wal.RecordType;
import io.velokv.storage.wal.WalRecord;
import io.velokv.storage.wal.WriteAheadLog;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

// Public entry point of the storage module: a single-node LSM-tree key-value store.
//
// Write path: validate -> append to WAL -> insert into the active memtable. When the memtable is
// full it is frozen, the WAL rotates, and a background thread flushes it to an SSTable; size-
// tiered compaction then merges similar-sized tables.
// Read path: active memtable -> immutable memtable -> SSTables newest to oldest, skipping tables
// whose key range or Bloom filter excludes the key. The first layer that knows the key answers.
//
// Concurrency: one ReentrantLock orders all writes (sequence numbers follow WAL order and the
// skip list allows a single writer). Readers take no lock: they grab the volatile EngineState and
// pin its Version with a lock-free reference count, so compaction can never delete a file under
// them. Background jobs install new state under the write lock (copy-on-write).
public final class LsmEngine implements AutoCloseable {

  // Largest allowed key in bytes.
  public static final int MAX_KEY_BYTES = 1024;

  // Largest allowed value in bytes.
  public static final int MAX_VALUE_BYTES = 1024 * 1024;

  private final EngineOptions options;
  private final WriteAheadLog wal;
  private final Manifest manifest;
  private final LruBlockCache cache;
  private final BackgroundJobs jobs;
  private final ReentrantLock writeLock = new ReentrantLock();
  private final Condition flushDone = writeLock.newCondition();
  private final AtomicLong userBytes = new AtomicLong();
  private volatile EngineState state;
  private volatile Throwable backgroundError;
  private volatile boolean closed;
  private long nextSequence;

  private LsmEngine(EngineOptions options, Recovery.Result recovered) {
    this.options = options;
    this.wal = recovered.wal();
    this.manifest = recovered.manifest();
    this.cache = recovered.cache();
    this.state = new EngineState(recovered.memTable(), null, new Version(recovered.tables()));
    this.nextSequence = recovered.nextSequence();
    this.jobs = new BackgroundJobs(options, manifest, wal, cache, new Callbacks());
  }

  // Opens the data directory: recovers the manifest, opens live SSTables, deletes orphans,
  // replays the WAL into a fresh memtable, and returns a ready engine.
  public static LsmEngine open(EngineOptions options) {
    LsmEngine engine = new LsmEngine(options, Recovery.run(options));
    engine.jobs.maybeScheduleCompaction();
    return engine;
  }

  // Validates key and value size, appends a PUT to the WAL, then inserts into the memtable.
  public void put(byte[] key, byte[] value) {
    validateSizes(key, value);
    writeLock.lock();
    try {
      write(RecordType.PUT, key, value);
    } finally {
      writeLock.unlock();
    }
  }

  // Appends a DELETE to the WAL, then writes a tombstone into the memtable.
  public void delete(byte[] key) {
    validateSizes(key, Bytes.EMPTY);
    writeLock.lock();
    try {
      write(RecordType.DELETE, key, Bytes.EMPTY);
    } finally {
      writeLock.unlock();
    }
  }

  // Atomically replaces the value only if the current value equals expected. A null expected
  // means "the key must not exist"; a null newValue deletes the key. Returns whether it applied.
  public boolean compareAndSet(byte[] key, byte[] expected, byte[] newValue) {
    validateSizes(key, newValue == null ? Bytes.EMPTY : newValue);
    writeLock.lock();
    try {
      Optional<byte[]> current = get(key);
      boolean matches =
          expected == null
              ? current.isEmpty()
              : current.map(v -> Bytes.equals(v, expected)).orElse(false);
      if (!matches) {
        return false;
      }
      if (newValue == null) {
        write(RecordType.DELETE, key, Bytes.EMPTY);
      } else {
        write(RecordType.PUT, key, newValue);
      }
      return true;
    } finally {
      writeLock.unlock();
    }
  }

  // Logs and applies one mutation; the caller holds the write lock.
  private void write(RecordType type, byte[] key, byte[] value) {
    ensureWritable();
    makeRoomForWrite();
    long seq = nextSequence++;
    WalRecord record = new WalRecord(seq, type, key, value);
    if (wal != null) {
      wal.append(record);
    }
    Recovery.apply(state.active(), record);
    userBytes.addAndGet(key.length + value.length);
  }

  // Freezes the active memtable when it is full. If the previous flush is still running the
  // writer waits for it: back-pressure instead of unbounded memory growth.
  private void makeRoomForWrite() {
    if (state.active().approximateBytes() >= options.memTableBytes()) {
      waitForFlushIfBehind();
      switchMemTable();
    }
  }

  // Blocks the writer while a previous immutable memtable is still being flushed.
  private void waitForFlushIfBehind() {
    while (state.immutable() != null) {
      flushDone.awaitUninterruptibly();
      ensureWritable();
    }
  }

  // Swaps in an empty memtable, rotates the WAL, and schedules the old memtable for flushing.
  private void switchMemTable() {
    EngineState s = state;
    MemTable old = s.active();
    old.freeze();
    if (wal != null) {
      wal.rotate(nextSequence);
    }
    state = new EngineState(new MemTable(), old, s.version());
    jobs.scheduleFlush(old);
  }

  // Forces the active memtable into an SSTable and waits until it is installed.
  public void flush() {
    writeLock.lock();
    try {
      ensureWritable();
      waitForFlushIfBehind();
      if (!state.active().isEmpty()) {
        switchMemTable();
        waitForFlushIfBehind();
      }
    } finally {
      writeLock.unlock();
    }
  }

  // Runs compaction until no run qualifies and waits for it, for tests and benchmarks.
  public void compactNow() {
    ensureWritable();
    jobs.compactNow();
  }

  // Returns the value for the key, or empty if the key is missing or deleted.
  public Optional<byte[]> get(byte[] key) {
    EngineState s = acquire();
    try {
      LookupResult r = s.active().get(key);
      if (r instanceof LookupResult.Absent && s.immutable() != null) {
        r = s.immutable().get(key);
      }
      List<SSTableReader> tables = s.version().tables();
      for (int i = 0; r instanceof LookupResult.Absent && i < tables.size(); i++) {
        r = tables.get(i).get(key);
      }
      return switch (r) {
        case LookupResult.Found f -> Optional.of(f.value());
        case LookupResult.Deleted d -> Optional.empty();
        case LookupResult.Absent a -> Optional.empty();
      };
    } finally {
      release(s);
    }
  }

  // Merges iterators over memtables and all SSTables, hides tombstones, and returns at most
  // limit live entries with start <= key < end (an empty end means no upper bound). The result
  // reflects all writes completed before the call; it is not an isolated snapshot.
  public List<KeyValue> scan(byte[] start, byte[] end, int limit) {
    if (limit <= 0) {
      return List.of();
    }
    EngineState s = acquire();
    try {
      List<KvIterator> sources = new ArrayList<>();
      sources.add(KvIterator.of(s.active().iterator(start, end)));
      if (s.immutable() != null) {
        sources.add(KvIterator.of(s.immutable().iterator(start, end)));
      }
      for (SSTableReader t : s.version().tables()) {
        sources.add(KvIterator.of(t.iterator(start, end)));
      }
      KvIterator it = new TombstoneFilteringIterator(new MergingIterator(sources));
      List<KeyValue> out = new ArrayList<>(Math.min(limit, 1024));
      while (it.isValid() && out.size() < limit) {
        out.add(new KeyValue(it.key(), ((Entry.Value) it.entry()).bytes()));
        it.next();
      }
      return out;
    } finally {
      release(s);
    }
  }

  // Returns the current state with its Version pinned; spins only across a concurrent install.
  private EngineState acquire() {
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
  private void release(EngineState s) {
    s.version().release();
  }

  // Checks that the key is 1 byte to 1 KB and the value is at most 1 MB and throws otherwise.
  public static void validateSizes(byte[] key, byte[] value) {
    if (key == null || key.length == 0 || key.length > MAX_KEY_BYTES) {
      throw new IllegalArgumentException("key must be 1.." + MAX_KEY_BYTES + " bytes");
    }
    if (value == null || value.length > MAX_VALUE_BYTES) {
      throw new IllegalArgumentException("value must be at most " + MAX_VALUE_BYTES + " bytes");
    }
  }

  // Returns counters such as number of tables, bytes on disk and cache hit rate.
  public EngineStats stats() {
    EngineState s = acquire();
    try {
      long sstBytes = s.version().tables().stream().mapToLong(t -> t.metadata().fileSize()).sum();
      long memBytes =
          s.active().approximateBytes()
              + (s.immutable() == null ? 0 : s.immutable().approximateBytes());
      return new EngineStats(
          s.version().tables().size(),
          sstBytes,
          memBytes,
          userBytes.get(),
          jobs.flushCount.get(),
          jobs.flushBytes.get(),
          jobs.compactionCount.get(),
          jobs.compactionBytesRead.get(),
          jobs.compactionBytesWritten.get(),
          cache == null ? 0 : cache.hitRate());
    } finally {
      release(s);
    }
  }

  // Returns the number of live SSTables.
  public int tableCount() {
    return state.version().tables().size();
  }

  // Returns the options this engine was opened with.
  public EngineOptions options() {
    return options;
  }

  // Throws if the engine is closed or a background job failed.
  private void ensureWritable() {
    ensureOpen();
    if (backgroundError != null) {
      throw new IllegalStateException("background job failed", backgroundError);
    }
  }

  // Throws if the engine was closed.
  private void ensureOpen() {
    if (closed) {
      throw new IllegalStateException("engine is closed");
    }
  }

  // Waits for running background jobs, then closes the WAL, manifest and every SSTable.
  @Override
  public void close() {
    writeLock.lock();
    try {
      if (closed) {
        return;
      }
      closed = true;
    } finally {
      writeLock.unlock();
    }
    jobs.shutdown();
    if (wal != null) {
      wal.close();
    }
    manifest.close();
    state.version().release();
  }

  // Engine operations exposed to background jobs only.
  private final class Callbacks implements BackgroundJobs.Engine {
    // Pins and returns the current state for a background job.
    @Override
    public EngineState acquire() {
      return LsmEngine.this.acquire();
    }

    // Unpins a state pinned by acquire().
    @Override
    public void release(EngineState s) {
      LsmEngine.this.release(s);
    }

    // Prepends the flushed table to a new Version and clears the immutable memtable.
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

    // Swaps the compacted run for its output and marks the inputs obsolete.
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
  }
}
