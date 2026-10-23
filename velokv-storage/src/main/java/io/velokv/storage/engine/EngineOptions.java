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
    long walSegmentBytes,
    int blockSizeBytes,
    double bloomFalsePositiveRate) {

  // Default memtable size before it is frozen and flushed.
  public static final long DEFAULT_MEMTABLE_BYTES = 4L * 1024 * 1024;

  // Default SSTable data block size.
  public static final int DEFAULT_BLOCK_BYTES = 4096;

  // Default Bloom filter false-positive target (1%, about 9.6 bits per key, k = 7).
  public static final double DEFAULT_BLOOM_FPP = 0.01;

  public EngineOptions {
    if (memTableBytes < 1024) {
      throw new IllegalArgumentException("memtable too small: " + memTableBytes);
    }
    if (blockSizeBytes < 256) {
      throw new IllegalArgumentException("block size too small: " + blockSizeBytes);
    }
  }

  // Returns the default options for an engine stored in the given directory.
  public static EngineOptions defaults(Path dataDir) {
    return new EngineOptions(
        dataDir,
        DEFAULT_MEMTABLE_BYTES,
        true,
        new FsyncPolicy.EveryInterval(5),
        WalOptions.DEFAULT_SEGMENT_BYTES,
        DEFAULT_BLOCK_BYTES,
        DEFAULT_BLOOM_FPP);
  }

  // Returns a copy with a different memtable size limit.
  public EngineOptions withMemTableBytes(long bytes) {
    return new EngineOptions(
        dataDir,
        bytes,
        walEnabled,
        fsyncPolicy,
        walSegmentBytes,
        blockSizeBytes,
        bloomFalsePositiveRate);
  }

  // Returns a copy with the WAL turned on or off.
  public EngineOptions withWal(boolean enabled) {
    return new EngineOptions(
        dataDir,
        memTableBytes,
        enabled,
        fsyncPolicy,
        walSegmentBytes,
        blockSizeBytes,
        bloomFalsePositiveRate);
  }

  // Returns a copy with a different fsync policy.
  public EngineOptions withFsyncPolicy(FsyncPolicy policy) {
    return new EngineOptions(
        dataDir,
        memTableBytes,
        walEnabled,
        policy,
        walSegmentBytes,
        blockSizeBytes,
        bloomFalsePositiveRate);
  }

  // Returns a copy with a different WAL segment size.
  public EngineOptions withWalSegmentBytes(long bytes) {
    return new EngineOptions(
        dataDir,
        memTableBytes,
        walEnabled,
        fsyncPolicy,
        bytes,
        blockSizeBytes,
        bloomFalsePositiveRate);
  }

  // Returns a copy with a different SSTable block size.
  public EngineOptions withBlockSizeBytes(int bytes) {
    return new EngineOptions(
        dataDir,
        memTableBytes,
        walEnabled,
        fsyncPolicy,
        walSegmentBytes,
        bytes,
        bloomFalsePositiveRate);
  }

  // Returns the WAL settings derived from these options.
  public WalOptions walOptions() {
    return new WalOptions(dataDir.resolve("wal"), walSegmentBytes, fsyncPolicy);
  }

  // Returns the directory holding SSTable files.
  public Path sstDir() {
    return dataDir.resolve("sst");
  }
}
