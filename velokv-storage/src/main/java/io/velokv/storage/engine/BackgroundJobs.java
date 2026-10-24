package io.velokv.storage.engine;

import io.velokv.storage.cache.LruBlockCache;
import io.velokv.storage.compaction.Compactor;
import io.velokv.storage.compaction.SizeTieredStrategy;
import io.velokv.storage.manifest.Manifest;
import io.velokv.storage.memtable.MemTable;
import io.velokv.storage.sstable.SSTableMetadata;
import io.velokv.storage.sstable.SSTableReader;
import io.velokv.storage.wal.WriteAheadLog;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// Runs memtable flushes and compactions on two dedicated background threads.
//
// Flushes get their own thread so a long compaction never delays a flush (which would stall
// writers through back-pressure). Each job writes its SSTable, logs the change to the manifest
// (fsynced), and only then asks the engine to install the new Version.
final class BackgroundJobs {

  private static final Logger LOG = LoggerFactory.getLogger(BackgroundJobs.class);

  // What the jobs need from the engine, kept narrow so the engine's internals stay private.
  interface Engine {
    // Returns the current state with an extra reference on its Version.
    EngineState acquire();

    // Releases a state obtained from acquire().
    void release(EngineState state);

    // Installs a flushed table and clears the immutable memtable.
    void installFlush(SSTableReader reader);

    // Replaces a compacted run with its output table (null if everything was purged).
    void installCompaction(List<SSTableReader> run, SSTableReader output);

    // Records a fatal background error so writers stop.
    void onBackgroundError(Throwable error);
  }

  private final EngineOptions options;
  private final Manifest manifest;
  private final WriteAheadLog wal;
  private final LruBlockCache cache;
  private final Engine engine;
  private final MemTableFlusher flusher;
  private final Compactor compactor;
  private final SizeTieredStrategy strategy;
  private final ExecutorService flushThread = daemon("lsm-flush");
  private final ExecutorService compactionThread = daemon("lsm-compaction");
  private final AtomicBoolean compactionScheduled = new AtomicBoolean();
  private volatile boolean stopping;
  final AtomicLong flushCount = new AtomicLong();
  final AtomicLong flushBytes = new AtomicLong();
  final AtomicLong compactionCount = new AtomicLong();
  final AtomicLong compactionBytesRead = new AtomicLong();
  final AtomicLong compactionBytesWritten = new AtomicLong();

  // Creates the job runner for one engine.
  BackgroundJobs(
      EngineOptions options, Manifest manifest, WriteAheadLog wal, LruBlockCache cache, Engine e) {
    this.options = options;
    this.manifest = manifest;
    this.wal = wal;
    this.cache = cache;
    this.engine = e;
    this.flusher = new MemTableFlusher(options);
    this.compactor =
        new Compactor(options.sstDir(), options.blockSizeBytes(), options.bloomFalsePositiveRate());
    this.strategy = new SizeTieredStrategy(options.compaction());
  }

  // Creates a single daemon thread executor with the given name.
  private static ExecutorService daemon(String name) {
    return Executors.newSingleThreadExecutor(
        r -> Thread.ofPlatform().daemon().name(name).unstarted(r));
  }

  // Schedules a flush of the frozen memtable on the flush thread.
  void scheduleFlush(MemTable frozen) {
    flushThread.execute(() -> flush(frozen));
  }

  // Writes the frozen memtable to an SSTable, logs it, installs it, and trims the WAL.
  private void flush(MemTable frozen) {
    try {
      SSTableReader reader = null;
      if (!frozen.isEmpty()) {
        SSTableMetadata meta = flusher.flush(frozen, manifest.nextFileId());
        manifest.logEdit(List.of(meta), List.of());
        reader = SSTableReader.open(options.sstDir().resolve(meta.fileName()), cache);
        flushCount.incrementAndGet();
        flushBytes.addAndGet(meta.fileSize());
      }
      // The data is now durable in an SSTable listed by the manifest, so the WAL segments that
      // covered it can go. Trimming before the install means flush() callers see a trimmed WAL.
      if (wal != null) {
        wal.deleteSegmentsBefore(frozen.maxSequence() + 1);
      }
      engine.installFlush(reader);
      maybeScheduleCompaction();
    } catch (RuntimeException e) {
      LOG.error("memtable flush failed", e);
      engine.onBackgroundError(e);
    }
  }

  // Starts a compaction pass on the compaction thread unless one is already queued or running.
  void maybeScheduleCompaction() {
    if (options.backgroundCompaction()
        && !stopping
        && compactionScheduled.compareAndSet(false, true)) {
      compactionThread.execute(this::compactUntilQuiet);
    }
  }

  // Runs compaction passes now and waits for them, used by tests and benchmarks.
  void compactNow() {
    CompletableFuture.runAsync(this::compactUntilQuiet, compactionThread).join();
  }

  // Keeps compacting while the strategy finds a run worth merging.
  private void compactUntilQuiet() {
    compactionScheduled.set(false);
    try {
      while (!stopping && compactOnce()) {
        LOG.debug("compaction pass finished");
      }
    } catch (RuntimeException e) {
      if (stopping) {
        // The engine closed while this pass was starting; the work is simply not needed.
        return;
      }
      LOG.error("compaction failed", e);
      engine.onBackgroundError(e);
    }
  }

  // Picks one run, merges it, logs the edit and installs the result; returns false if idle.
  boolean compactOnce() {
    EngineState state = engine.acquire();
    try {
      List<SSTableReader> tables = state.version().tables();
      Optional<SizeTieredStrategy.Run> pick = strategy.pickCompaction(tables);
      if (pick.isEmpty()) {
        return false;
      }
      SizeTieredStrategy.Run run = pick.get();
      List<SSTableReader> inputs = List.copyOf(tables.subList(run.start(), run.end()));
      boolean includesOldest = run.end() == tables.size();
      SSTableMetadata out = compactor.compact(inputs, includesOldest, manifest.nextFileId());
      List<Long> removed = new ArrayList<>();
      for (SSTableReader t : inputs) {
        removed.add(t.metadata().fileId());
        compactionBytesRead.addAndGet(t.metadata().fileSize());
      }
      manifest.logEdit(out == null ? List.of() : List.of(out), removed);
      SSTableReader output = null;
      if (out != null) {
        output = SSTableReader.open(options.sstDir().resolve(out.fileName()), cache);
        compactionBytesWritten.addAndGet(out.fileSize());
      }
      engine.installCompaction(inputs, output);
      compactionCount.incrementAndGet();
      return true;
    } finally {
      engine.release(state);
    }
  }

  // Stops scheduling new compactions; called first when the engine closes.
  void stopAccepting() {
    stopping = true;
  }

  // Lets queued flushes finish, skips pending compactions, then stops both threads.
  void shutdown() {
    stopping = true;
    flushThread.shutdown();
    awaitQuietly(flushThread);
    compactionThread.shutdown();
    awaitQuietly(compactionThread);
  }

  // Waits up to a minute for an executor to finish.
  private static void awaitQuietly(ExecutorService executor) {
    try {
      if (!executor.awaitTermination(1, TimeUnit.MINUTES)) {
        LOG.warn("background job did not finish within a minute");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
