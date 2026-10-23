package io.velokv.storage.engine;

import io.velokv.storage.memtable.MemTable;
import io.velokv.storage.sstable.SSTableMetadata;
import io.velokv.storage.sstable.SSTableReader;
import io.velokv.storage.wal.RecordType;
import io.velokv.storage.wal.WalRecord;
import io.velokv.storage.wal.WriteAheadLog;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// Public entry point of the storage module: a single-node LSM key-value store.
//
// Write path: validate -> append to WAL -> insert into the active memtable. When the memtable is
// full it is frozen (becomes the immutable memtable), the WAL rotates, and a background thread
// flushes it to an SSTable.
// Read path: active memtable -> immutable memtable -> SSTables newest to oldest. The first layer
// that knows the key (value or tombstone) answers.
//
// Concurrency: one ReentrantLock orders all writes (sequence numbers must follow WAL order, and the
// skip list allows a single writer). Readers take no lock: they read one volatile EngineState
// snapshot, which writers replace atomically (copy-on-write).
public final class LsmEngine implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(LsmEngine.class);

  // Largest allowed key in bytes.
  public static final int MAX_KEY_BYTES = 1024;

  // Largest allowed value in bytes.
  public static final int MAX_VALUE_BYTES = 1024 * 1024;

  // Immutable view of the layers that readers search.
  record EngineState(MemTable active, MemTable immutable, List<SSTableReader> tables) {}

  private final EngineOptions options;
  private final WriteAheadLog wal;
  private final MemTableFlusher flusher;
  private final ReentrantLock writeLock = new ReentrantLock();
  private final Condition flushDone = writeLock.newCondition();
  private final ExecutorService flushExecutor =
      Executors.newSingleThreadExecutor(
          r -> Thread.ofPlatform().daemon().name("lsm-flush").unstarted(r));
  private final AtomicLong nextFileId;
  private volatile EngineState state;
  private volatile Throwable backgroundError;
  private long nextSequence;
  private volatile boolean closed;

  private LsmEngine(
      EngineOptions options, WriteAheadLog wal, EngineState state, long nextSeq, long nextFile) {
    this.options = options;
    this.wal = wal;
    this.flusher = new MemTableFlusher(options);
    this.state = state;
    this.nextSequence = nextSeq;
    this.nextFileId = new AtomicLong(nextFile);
  }

  // Opens the data directory, loads SSTables, replays the WAL into a fresh memtable, and returns
  // a ready engine.
  public static LsmEngine open(EngineOptions options) {
    List<SSTableReader> tables = openTables(options.sstDir());
    long tableMaxSeq = tables.stream().mapToLong(t -> t.metadata().maxSequence()).max().orElse(0);
    long maxFileId = tables.stream().mapToLong(t -> t.metadata().fileId()).max().orElse(0);
    MemTable memTable = new MemTable();
    WriteAheadLog wal = null;
    long maxSeq = tableMaxSeq;
    if (options.walEnabled()) {
      wal = WriteAheadLog.open(options.walOptions(), tableMaxSeq + 1);
      long replayed =
          wal.replay(
              r -> {
                if (r.sequence() > tableMaxSeq) {
                  applyToMemTable(memTable, r);
                }
              });
      maxSeq = Math.max(maxSeq, replayed);
    }
    EngineState state = new EngineState(memTable, null, List.copyOf(tables));
    return new LsmEngine(options, wal, state, maxSeq + 1, maxFileId + 1);
  }

  // Opens every finished SSTable in the directory (newest first) and deletes leftover temp files.
  private static List<SSTableReader> openTables(Path dir) {
    List<SSTableReader> tables = new ArrayList<>();
    try {
      Files.createDirectories(dir);
      try (Stream<Path> files = Files.list(dir)) {
        for (Path p : files.toList()) {
          String name = p.getFileName().toString();
          if (name.endsWith(".tmp")) {
            Files.delete(p);
          } else if (name.endsWith(".sst")) {
            tables.add(SSTableReader.open(p));
          }
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot open SSTables in " + dir, e);
    }
    tables.sort(
        Comparator.comparingLong((SSTableReader t) -> t.metadata().maxSequence()).reversed());
    return tables;
  }

  // Re-applies one WAL record to the memtable.
  private static void applyToMemTable(MemTable memTable, WalRecord r) {
    switch (r.type()) {
      case PUT -> memTable.put(r.sequence(), r.key(), r.value());
      case DELETE -> memTable.delete(r.sequence(), r.key());
    }
  }

  // Validates key and value size, appends a PUT to the WAL, then inserts into the memtable.
  public void put(byte[] key, byte[] value) {
    validateSizes(key, value);
    write(RecordType.PUT, key, value);
  }

  // Appends a DELETE to the WAL, then writes a tombstone into the memtable.
  public void delete(byte[] key) {
    validateSizes(key, new byte[0]);
    write(RecordType.DELETE, key, new byte[0]);
  }

  // Logs and applies one mutation under the write lock, making room in the memtable first.
  private void write(RecordType type, byte[] key, byte[] value) {
    writeLock.lock();
    try {
      ensureWritable();
      makeRoomForWrite();
      long seq = nextSequence++;
      WalRecord record = new WalRecord(seq, type, key, value);
      if (wal != null) {
        wal.append(record);
      }
      applyToMemTable(state.active(), record);
    } finally {
      writeLock.unlock();
    }
  }

  // Freezes the active memtable when it is full. If the previous flush is still running, the
  // writer waits for it, which applies back-pressure instead of letting memory grow unbounded.
  private void makeRoomForWrite() {
    if (state.active().approximateBytes() < options.memTableBytes()) {
      return;
    }
    waitForFlushIfBehind();
    switchMemTable();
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
    state = new EngineState(new MemTable(), old, s.tables());
    flushExecutor.execute(() -> flushImmutable(old));
  }

  // Background task: writes the immutable memtable to an SSTable and installs it.
  private void flushImmutable(MemTable mem) {
    try {
      SSTableReader reader = null;
      if (!mem.isEmpty()) {
        SSTableMetadata meta = flusher.flush(mem, nextFileId.getAndIncrement());
        reader = SSTableReader.open(options.sstDir().resolve(meta.fileName()));
      }
      writeLock.lock();
      try {
        EngineState s = state;
        List<SSTableReader> tables = new ArrayList<>(s.tables().size() + 1);
        if (reader != null) {
          tables.add(reader);
        }
        tables.addAll(s.tables());
        state = new EngineState(s.active(), null, List.copyOf(tables));
        flushDone.signalAll();
      } finally {
        writeLock.unlock();
      }
      if (wal != null) {
        wal.deleteSegmentsBefore(mem.maxSequence() + 1);
      }
    } catch (RuntimeException e) {
      LOG.error("memtable flush failed", e);
      writeLock.lock();
      try {
        backgroundError = e;
        flushDone.signalAll();
      } finally {
        writeLock.unlock();
      }
    }
  }

  // Forces the active memtable into an SSTable and waits until it is on disk.
  public void flush() {
    writeLock.lock();
    try {
      ensureWritable();
      waitForFlushIfBehind();
      if (state.active().isEmpty()) {
        return;
      }
      switchMemTable();
      waitForFlushIfBehind();
    } finally {
      writeLock.unlock();
    }
  }

  // Returns the value for the key, or empty if the key is missing or deleted. Searches the active
  // memtable, the immutable memtable, then SSTables newest to oldest.
  public Optional<byte[]> get(byte[] key) {
    ensureOpen();
    EngineState s = state;
    LookupResult r = s.active().get(key);
    if (r instanceof LookupResult.Absent && s.immutable() != null) {
      r = s.immutable().get(key);
    }
    for (int i = 0; r instanceof LookupResult.Absent && i < s.tables().size(); i++) {
      r = s.tables().get(i).get(key);
    }
    return switch (r) {
      case LookupResult.Found f -> Optional.of(f.value());
      case LookupResult.Deleted d -> Optional.empty();
      case LookupResult.Absent a -> Optional.empty();
    };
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

  // Returns the number of live SSTables.
  public int tableCount() {
    return state.tables().size();
  }

  // Returns the options this engine was opened with.
  public EngineOptions options() {
    return options;
  }

  // Throws if the engine is closed or a background flush failed.
  private void ensureWritable() {
    ensureOpen();
    if (backgroundError != null) {
      throw new IllegalStateException("background flush failed", backgroundError);
    }
  }

  // Throws if the engine was closed.
  private void ensureOpen() {
    if (closed) {
      throw new IllegalStateException("engine is closed");
    }
  }

  // Waits for a running flush, syncs the WAL and releases all files.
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
    flushExecutor.shutdown();
    try {
      if (!flushExecutor.awaitTermination(1, TimeUnit.MINUTES)) {
        LOG.warn("flush did not finish within a minute");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    if (wal != null) {
      wal.close();
    }
    for (SSTableReader t : state.tables()) {
      t.close();
    }
  }
}
