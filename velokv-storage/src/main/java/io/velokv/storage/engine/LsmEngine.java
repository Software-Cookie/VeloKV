package io.velokv.storage.engine;

import io.velokv.storage.memtable.MemTable;
import io.velokv.storage.wal.RecordType;
import io.velokv.storage.wal.WalRecord;
import io.velokv.storage.wal.WriteAheadLog;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

// Public entry point of the storage module: a single-node key-value store.
//
// Write path: validate -> append to WAL -> insert into the active memtable.
// Read path: active memtable.
//
// Concurrency: one ReentrantLock orders all writes (sequence numbers must match WAL order and
// the skip list allows a single writer). Reads take no lock.
public final class LsmEngine implements AutoCloseable {

  // Largest allowed key in bytes.
  public static final int MAX_KEY_BYTES = 1024;

  // Largest allowed value in bytes.
  public static final int MAX_VALUE_BYTES = 1024 * 1024;

  private final EngineOptions options;
  private final WriteAheadLog wal;
  private final ReentrantLock writeLock = new ReentrantLock();
  private volatile MemTable active;
  private long nextSequence;
  private volatile boolean closed;

  private LsmEngine(EngineOptions options, WriteAheadLog wal, MemTable active, long nextSequence) {
    this.options = options;
    this.wal = wal;
    this.active = active;
    this.nextSequence = nextSequence;
  }

  // Opens the data directory, replays the WAL into a fresh memtable, and returns a ready engine.
  public static LsmEngine open(EngineOptions options) {
    try {
      Files.createDirectories(options.dataDir());
    } catch (IOException e) {
      throw new UncheckedIOException("cannot create " + options.dataDir(), e);
    }
    MemTable memTable = new MemTable();
    WriteAheadLog wal = null;
    long maxSeq = 0;
    if (options.walEnabled()) {
      wal = WriteAheadLog.open(options.walOptions(), 1);
      maxSeq = Math.max(maxSeq, wal.replay(r -> applyToMemTable(memTable, r)));
    }
    return new LsmEngine(options, wal, memTable, maxSeq + 1);
  }

  // Re-applies one replayed WAL record to the memtable.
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

  // Logs and applies one mutation under the write lock.
  private void write(RecordType type, byte[] key, byte[] value) {
    writeLock.lock();
    try {
      ensureOpen();
      long seq = nextSequence++;
      WalRecord record = new WalRecord(seq, type, key, value);
      if (wal != null) {
        wal.append(record);
      }
      applyToMemTable(active, record);
    } finally {
      writeLock.unlock();
    }
  }

  // Returns the value for the key, or empty if the key is missing or deleted.
  public Optional<byte[]> get(byte[] key) {
    ensureOpen();
    return switch (active.get(key)) {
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

  // Returns the options this engine was opened with.
  public EngineOptions options() {
    return options;
  }

  // Throws if the engine was closed.
  private void ensureOpen() {
    if (closed) {
      throw new IllegalStateException("engine is closed");
    }
  }

  // Syncs the WAL and releases all files.
  @Override
  public void close() {
    writeLock.lock();
    try {
      if (closed) {
        return;
      }
      closed = true;
      if (wal != null) {
        wal.close();
      }
    } finally {
      writeLock.unlock();
    }
  }
}
