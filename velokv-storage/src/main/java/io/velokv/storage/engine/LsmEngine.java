package io.velokv.storage.engine;

import io.velokv.storage.cache.LruBlockCache;
import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.Entry;
import io.velokv.storage.iterator.KvIterator;
import io.velokv.storage.iterator.MergingIterator;
import io.velokv.storage.iterator.TombstoneFilteringIterator;
import io.velokv.storage.manifest.Manifest;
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
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

// Public entry point of the storage module: a single-node LSM-tree key-value store.
//
// Write path: validate -> append to WAL -> insert into the active memtable. When the memtable is
// full it is frozen, the WAL rotates, and a background thread flushes it to an SSTable; size-
// tiered compaction then merges similar-sized tables.
// Read path: active memtable -> immutable memtable -> SSTables newest to oldest, skipping tables
// whose key range or Bloom filter excludes the key. The first layer that knows the key answers.
//
// Concurrency: one ReentrantLock (in StateHolder) orders all writes: sequence numbers follow WAL
// order and the skip list allows a single writer. Readers take no lock: they pin the current
// Version with a lock-free reference count, so compaction can never delete a file under them.
public final class LsmEngine implements AutoCloseable {

  // Largest allowed key in bytes.
  public static final int MAX_KEY_BYTES = 1024;

  // Largest allowed value in bytes.
  public static final int MAX_VALUE_BYTES = 1024 * 1024;

  private final EngineOptions options;
  private final WriteAheadLog wal;
  private final Manifest manifest;
  private final LruBlockCache cache;
  private final StateHolder holder;
  private final BackgroundJobs jobs;
  private final AtomicLong userBytes = new AtomicLong();
  private long nextSequence;

  private LsmEngine(EngineOptions options, Recovery.Result recovered) {
    this.options = options;
    this.wal = recovered.wal();
    this.manifest = recovered.manifest();
    this.cache = recovered.cache();
    this.holder =
        new StateHolder(
            new EngineState(recovered.memTable(), null, new Version(recovered.tables())));
    this.nextSequence = recovered.nextSequence();
    this.jobs = new BackgroundJobs(options, manifest, wal, cache, holder);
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
    holder.writeLock.lock();
    try {
      write(RecordType.PUT, key, value);
    } finally {
      holder.writeLock.unlock();
    }
  }

  // Appends a DELETE to the WAL, then writes a tombstone into the memtable.
  public void delete(byte[] key) {
    validateSizes(key, Bytes.EMPTY);
    holder.writeLock.lock();
    try {
      write(RecordType.DELETE, key, Bytes.EMPTY);
    } finally {
      holder.writeLock.unlock();
    }
  }

  // Atomically replaces the value only if the current value equals expected. A null expected
  // means "the key must not exist"; a null newValue deletes the key. Returns whether it applied.
  public boolean compareAndSet(byte[] key, byte[] expected, byte[] newValue) {
    validateSizes(key, newValue == null ? Bytes.EMPTY : newValue);
    holder.writeLock.lock();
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
      holder.writeLock.unlock();
    }
  }

  // Logs and applies one mutation; the caller holds the write lock.
  private void write(RecordType type, byte[] key, byte[] value) {
    holder.ensureWritable();
    makeRoomForWrite();
    long seq = nextSequence++;
    WalRecord record = new WalRecord(seq, type, key, value);
    if (wal != null) {
      wal.append(record);
    }
    Recovery.apply(holder.current().active(), record);
    userBytes.addAndGet(key.length + value.length);
  }

  // Freezes the active memtable when it is full. If the previous flush is still running the
  // writer waits for it: back-pressure instead of unbounded memory growth.
  private void makeRoomForWrite() {
    if (holder.current().active().approximateBytes() >= options.memTableBytes()) {
      holder.waitForFlushIfBehind();
      switchMemTable();
    }
  }

  // Swaps in an empty memtable, rotates the WAL, and schedules the old memtable for flushing.
  private void switchMemTable() {
    EngineState s = holder.current();
    MemTable old = s.active();
    old.freeze();
    if (wal != null) {
      wal.rotate(nextSequence);
    }
    holder.set(new EngineState(new MemTable(), old, s.version()));
    jobs.scheduleFlush(old);
  }

  // Forces the active memtable into an SSTable and waits until it is installed.
  public void flush() {
    holder.writeLock.lock();
    try {
      holder.ensureWritable();
      holder.waitForFlushIfBehind();
      if (!holder.current().active().isEmpty()) {
        switchMemTable();
        holder.waitForFlushIfBehind();
      }
    } finally {
      holder.writeLock.unlock();
    }
  }

  // Runs compaction until no run qualifies and waits for it, for tests and benchmarks.
  public void compactNow() {
    holder.ensureWritable();
    jobs.compactNow();
  }

  // Returns the value for the key, or empty if the key is missing or deleted.
  public Optional<byte[]> get(byte[] key) {
    EngineState s = holder.acquire();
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
      holder.release(s);
    }
  }

  // Merges iterators over memtables and all SSTables, hides tombstones, and returns at most
  // limit live entries with start <= key < end (an empty end means no upper bound). The result
  // reflects all writes completed before the call; it is not an isolated snapshot.
  public List<KeyValue> scan(byte[] start, byte[] end, int limit) {
    if (limit <= 0) {
      return List.of();
    }
    EngineState s = holder.acquire();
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
      holder.release(s);
    }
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
    EngineState s = holder.acquire();
    try {
      List<SSTableReader> tables = s.version().tables();
      long sstBytes = tables.stream().mapToLong(t -> t.metadata().fileSize()).sum();
      long memBytes =
          s.active().approximateBytes()
              + (s.immutable() == null ? 0 : s.immutable().approximateBytes());
      return new EngineStats(
          tables.size(),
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
      holder.release(s);
    }
  }

  // Flushes the memtable, then hands the consumer the files of a complete, pinned table set. The
  // files stay valid (compaction cannot delete them) until the consumer returns. Used to build
  // state-machine snapshots: SSTables are immutable, so copying them is a consistent checkpoint.
  public void withCheckpoint(Consumer<List<Path>> consumer) {
    flush();
    EngineState s = holder.acquire();
    try {
      consumer.accept(s.version().tables().stream().map(SSTableReader::path).toList());
    } finally {
      holder.release(s);
    }
  }

  // Adds SSTable files written elsewhere (for example received in a snapshot) to an empty engine.
  // Files are moved into the SSTable directory under their own names and logged in the manifest.
  public void ingest(List<Path> files) {
    holder.writeLock.lock();
    try {
      holder.ensureWritable();
      EngineState s = holder.current();
      if (!s.version().tables().isEmpty() || !s.active().isEmpty() || s.immutable() != null) {
        throw new IllegalStateException("ingest requires an empty engine");
      }
      List<SSTableReader> readers = new ArrayList<>();
      List<SSTableMetadata> metas = new ArrayList<>();
      for (Path f : files) {
        Path target = options.sstDir().resolve(f.getFileName().toString());
        Files.move(f, target, StandardCopyOption.REPLACE_EXISTING);
        SSTableReader r = SSTableReader.open(target, cache);
        readers.add(r);
        metas.add(r.metadata());
        manifest.reserveFileIdsUpTo(r.metadata().fileId());
        nextSequence = Math.max(nextSequence, r.metadata().maxSequence() + 1);
      }
      manifest.logEdit(metas, List.of());
      readers.sort(
          Comparator.comparingLong((SSTableReader t) -> t.metadata().maxSequence()).reversed());
      holder.set(new EngineState(s.active(), null, new Version(readers)));
      s.version().release();
    } catch (IOException e) {
      throw new UncheckedIOException("cannot ingest SSTables", e);
    } finally {
      holder.writeLock.unlock();
    }
  }

  // Returns the number of live SSTables.
  public int tableCount() {
    return holder.current().version().tables().size();
  }

  // Returns the options this engine was opened with.
  public EngineOptions options() {
    return options;
  }

  // Waits for running background jobs, then closes the WAL, manifest and every SSTable.
  @Override
  public void close() {
    jobs.stopAccepting();
    if (!holder.markClosed()) {
      return;
    }
    jobs.shutdown();
    if (wal != null) {
      wal.close();
    }
    manifest.close();
    holder.current().version().release();
  }
}
