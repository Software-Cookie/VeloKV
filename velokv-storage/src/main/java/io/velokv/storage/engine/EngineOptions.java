package io.velokv.storage.engine;

import io.velokv.storage.wal.FsyncPolicy;
import io.velokv.storage.wal.WalOptions;
import java.nio.file.Path;

// Tunables for one LSM engine instance. Use defaults(dir) and the with-methods to change values.
public record EngineOptions(
    Path dataDir,
    long memTableBytes,
    boolean walEnabled,
    FsyncPolicy fsyncPolicy,
    long walSegmentBytes) {

  // Default memtable size before it is frozen and flushed.
  public static final long DEFAULT_MEMTABLE_BYTES = 4L * 1024 * 1024;

  public EngineOptions {
    if (memTableBytes < 1024) {
      throw new IllegalArgumentException("memtable too small: " + memTableBytes);
    }
  }

  // Returns the default options for an engine stored in the given directory.
  public static EngineOptions defaults(Path dataDir) {
    return new EngineOptions(
        dataDir,
        DEFAULT_MEMTABLE_BYTES,
        true,
        new FsyncPolicy.EveryInterval(5),
        WalOptions.DEFAULT_SEGMENT_BYTES);
  }

  // Returns a copy with a different memtable size limit.
  public EngineOptions withMemTableBytes(long bytes) {
    return new EngineOptions(dataDir, bytes, walEnabled, fsyncPolicy, walSegmentBytes);
  }

  // Returns a copy with the WAL turned on or off.
  public EngineOptions withWal(boolean enabled) {
    return new EngineOptions(dataDir, memTableBytes, enabled, fsyncPolicy, walSegmentBytes);
  }

  // Returns a copy with a different fsync policy.
  public EngineOptions withFsyncPolicy(FsyncPolicy policy) {
    return new EngineOptions(dataDir, memTableBytes, walEnabled, policy, walSegmentBytes);
  }

  // Returns a copy with a different WAL segment size.
  public EngineOptions withWalSegmentBytes(long bytes) {
    return new EngineOptions(dataDir, memTableBytes, walEnabled, fsyncPolicy, bytes);
  }

  // Returns the WAL settings derived from these options.
  public WalOptions walOptions() {
    return new WalOptions(dataDir.resolve("wal"), walSegmentBytes, fsyncPolicy);
  }
}
