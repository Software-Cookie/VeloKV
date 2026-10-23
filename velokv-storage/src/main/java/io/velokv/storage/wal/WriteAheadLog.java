package io.velokv.storage.wal;

import io.velokv.storage.common.CorruptionException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// Write-ahead log made of rotating segment files. Every mutation is appended here before it
// touches the memtable, so a crash can be recovered by replaying the log.
//
// Concurrency: a ReentrantLock serializes appends and rotation (appends must be ordered). The
// interval fsync runs on a background thread and calls force() outside the lock, so a slow fsync
// never blocks writers; FileChannel.force is safe to call concurrently with write.
//
// Complexity: append is O(record size); replay is O(total log size).
public final class WriteAheadLog implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(WriteAheadLog.class);

  private final WalOptions options;
  private final ReentrantLock lock = new ReentrantLock();
  private final List<WalSegment> segments;
  private final ScheduledExecutorService syncer;
  private volatile WalSegment active;
  private volatile boolean closed;

  private WriteAheadLog(WalOptions options, List<WalSegment> segments) {
    this.options = options;
    this.segments = segments;
    this.active = segments.get(segments.size() - 1);
    if (options.fsyncPolicy() instanceof FsyncPolicy.EveryInterval interval) {
      this.syncer =
          Executors.newSingleThreadScheduledExecutor(
              r -> Thread.ofPlatform().daemon().name("wal-sync").unstarted(r));
      syncer.scheduleWithFixedDelay(
          this::backgroundSync, interval.millis(), interval.millis(), TimeUnit.MILLISECONDS);
    } else {
      this.syncer = null;
    }
  }

  // Opens the WAL directory, lists existing segments in order, and prepares the newest one for
  // writing. If the directory is empty a first segment named after nextSequence is created.
  public static WriteAheadLog open(WalOptions options, long nextSequence) {
    try {
      Files.createDirectories(options.directory());
      List<WalSegment> segments = new ArrayList<>();
      try (Stream<Path> files = Files.list(options.directory())) {
        for (Path p : files.filter(f -> f.toString().endsWith(".wal")).sorted().toList()) {
          String name = p.getFileName().toString();
          long first = Long.parseLong(name.substring(0, name.length() - 4));
          segments.add(WalSegment.open(p, first));
        }
      }
      if (segments.isEmpty()) {
        Path p = options.directory().resolve(WalSegment.fileName(nextSequence));
        segments.add(WalSegment.open(p, nextSequence));
      }
      return new WriteAheadLog(options, segments);
    } catch (IOException e) {
      throw new UncheckedIOException("cannot open WAL in " + options.directory(), e);
    }
  }

  // Appends the record, applies the fsync policy, and rotates the segment if it got too big.
  public void append(WalRecord record) {
    lock.lock();
    try {
      ensureOpen();
      long size = active.append(record);
      if (options.fsyncPolicy() instanceof FsyncPolicy.Always) {
        active.sync();
      }
      if (size >= options.maxSegmentBytes()) {
        rotate(record.sequence() + 1);
      }
    } finally {
      lock.unlock();
    }
  }

  // Closes the current segment and starts a new one whose first record will be nextSequence.
  // Called on size overflow and whenever the engine switches to a new memtable.
  public void rotate(long nextSequence) {
    lock.lock();
    try {
      ensureOpen();
      if (active.size() == 0 && active.firstSequence() == nextSequence) {
        return;
      }
      active.sync();
      Path p = options.directory().resolve(WalSegment.fileName(nextSequence));
      WalSegment next = WalSegment.open(p, nextSequence);
      segments.add(next);
      active = next;
    } finally {
      lock.unlock();
    }
  }

  // Replays every record in every segment in order, passing each to the consumer, and returns
  // the highest sequence seen (or -1). A torn tail in the last segment is truncated away; damage
  // in an older segment means real corruption and is reported.
  public long replay(Consumer<WalRecord> consumer) {
    lock.lock();
    try {
      long[] max = {-1};
      for (int i = 0; i < segments.size(); i++) {
        WalSegment segment = segments.get(i);
        long validBytes =
            segment.readAll(
                r -> {
                  max[0] = Math.max(max[0], r.sequence());
                  consumer.accept(r);
                });
        if (validBytes < segment.size()) {
          if (i < segments.size() - 1) {
            throw new CorruptionException(
                "corrupt record in " + segment.path() + " at offset " + validBytes);
          }
          LOG.warn("truncating torn WAL tail in {} at offset {}", segment.path(), validBytes);
          segment.truncateAt(validBytes);
        }
      }
      return max[0];
    } finally {
      lock.unlock();
    }
  }

  // Deletes whole segments whose records are all older than the given sequence number. Used
  // after a memtable flush made those records durable in an SSTable.
  public void deleteSegmentsBefore(long sequence) {
    lock.lock();
    try {
      while (segments.size() > 1 && segments.get(1).firstSequence() <= sequence) {
        WalSegment old = segments.remove(0);
        old.close();
        Files.deleteIfExists(old.path());
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot delete old WAL segment", e);
    } finally {
      lock.unlock();
    }
  }

  // Forces the active segment to disk immediately.
  public void sync() {
    WalSegment current = active;
    if (!closed) {
      current.sync();
    }
  }

  // Returns how many segment files currently exist.
  public int segmentCount() {
    lock.lock();
    try {
      return segments.size();
    } finally {
      lock.unlock();
    }
  }

  // Timer callback for the interval policy; a segment closed by rotation was already synced.
  private void backgroundSync() {
    try {
      sync();
    } catch (UncheckedIOException e) {
      // A segment closed by rotation or shutdown was already synced when it was closed.
      if (!(e.getCause() instanceof ClosedChannelException)) {
        LOG.error("background WAL fsync failed", e);
      }
    }
  }

  // Throws if the log was already closed.
  private void ensureOpen() {
    if (closed) {
      throw new IllegalStateException("WAL is closed");
    }
  }

  // Stops the background sync task and closes all open segments.
  @Override
  public void close() {
    lock.lock();
    try {
      if (closed) {
        return;
      }
      closed = true;
      if (syncer != null) {
        syncer.shutdownNow();
      }
      for (WalSegment s : segments) {
        s.close();
      }
    } finally {
      lock.unlock();
    }
  }
}
