package io.velokv.storage.engine;

import io.velokv.storage.compaction.CompactionOptions;
import io.velokv.storage.wal.FsyncPolicy;
import io.velokv.storage.wal.WalOptions;
import java.nio.file.Path;

// Tunables for one LSM engine instance. Build with EngineOptions.builder(dir) or defaults(dir).
public record EngineOptions(
    Path dataDir,
    long memTableBytes,
    boolean walEnabled,
    FsyncPolicy fsyncPolicy,
    long walSegmentBytes,
    int blockSizeBytes,
    double bloomFalsePositiveRate,
    long blockCacheBytes,
    CompactionOptions compaction,
    boolean backgroundCompaction) {

  // Default memtable size before it is frozen and flushed.
  public static final long DEFAULT_MEMTABLE_BYTES = 4L * 1024 * 1024;

  // Default SSTable data block size.
  public static final int DEFAULT_BLOCK_BYTES = 4096;

  // Default Bloom filter false-positive target (1%, about 9.6 bits per key, k = 7).
  public static final double DEFAULT_BLOOM_FPP = 0.01;

  // Default block cache capacity.
  public static final long DEFAULT_CACHE_BYTES = 64L * 1024 * 1024;

  public EngineOptions {
    if (memTableBytes < 1024) {
      throw new IllegalArgumentException("memtable too small: " + memTableBytes);
    }
    if (blockSizeBytes < 256) {
      throw new IllegalArgumentException("block size too small: " + blockSizeBytes);
    }
    if (blockCacheBytes < 0) {
      throw new IllegalArgumentException("cache size must not be negative");
    }
  }

  // Returns the default options for an engine stored in the given directory.
  public static EngineOptions defaults(Path dataDir) {
    return builder(dataDir).build();
  }

  // Starts a builder with default values for the given directory.
  public static Builder builder(Path dataDir) {
    return new Builder(dataDir);
  }

  // Returns a builder pre-filled with these options.
  public Builder toBuilder() {
    Builder b = new Builder(dataDir);
    b.memTableBytes = memTableBytes;
    b.walEnabled = walEnabled;
    b.fsyncPolicy = fsyncPolicy;
    b.walSegmentBytes = walSegmentBytes;
    b.blockSizeBytes = blockSizeBytes;
    b.bloomFalsePositiveRate = bloomFalsePositiveRate;
    b.blockCacheBytes = blockCacheBytes;
    b.compaction = compaction;
    b.backgroundCompaction = backgroundCompaction;
    return b;
  }

  // Returns the WAL settings derived from these options.
  public WalOptions walOptions() {
    return new WalOptions(dataDir.resolve("wal"), walSegmentBytes, fsyncPolicy);
  }

  // Returns the directory holding SSTable files and the manifest.
  public Path sstDir() {
    return dataDir.resolve("sst");
  }

  // Mutable builder for EngineOptions.
  public static final class Builder {
    private final Path dataDir;
    private long memTableBytes = DEFAULT_MEMTABLE_BYTES;
    private boolean walEnabled = true;
    private FsyncPolicy fsyncPolicy = new FsyncPolicy.EveryInterval(5);
    private long walSegmentBytes = WalOptions.DEFAULT_SEGMENT_BYTES;
    private int blockSizeBytes = DEFAULT_BLOCK_BYTES;
    private double bloomFalsePositiveRate = DEFAULT_BLOOM_FPP;
    private long blockCacheBytes = DEFAULT_CACHE_BYTES;
    private CompactionOptions compaction = CompactionOptions.defaults();
    private boolean backgroundCompaction = true;

    private Builder(Path dataDir) {
      this.dataDir = dataDir;
    }

    // Sets the memtable size limit in bytes.
    public Builder memTableBytes(long v) {
      memTableBytes = v;
      return this;
    }

    // Turns the write-ahead log on or off.
    public Builder walEnabled(boolean v) {
      walEnabled = v;
      return this;
    }

    // Sets when the WAL fsyncs.
    public Builder fsyncPolicy(FsyncPolicy v) {
      fsyncPolicy = v;
      return this;
    }

    // Sets the WAL segment size in bytes.
    public Builder walSegmentBytes(long v) {
      walSegmentBytes = v;
      return this;
    }

    // Sets the SSTable data block size in bytes.
    public Builder blockSizeBytes(int v) {
      blockSizeBytes = v;
      return this;
    }

    // Sets the Bloom filter false-positive target.
    public Builder bloomFalsePositiveRate(double v) {
      bloomFalsePositiveRate = v;
      return this;
    }

    // Sets the block cache capacity in bytes; 0 disables caching.
    public Builder blockCacheBytes(long v) {
      blockCacheBytes = v;
      return this;
    }

    // Sets the compaction settings.
    public Builder compaction(CompactionOptions v) {
      compaction = v;
      return this;
    }

    // Turns automatic background compaction on or off.
    public Builder backgroundCompaction(boolean v) {
      backgroundCompaction = v;
      return this;
    }

    // Creates the immutable options.
    public EngineOptions build() {
      return new EngineOptions(
          dataDir,
          memTableBytes,
          walEnabled,
          fsyncPolicy,
          walSegmentBytes,
          blockSizeBytes,
          bloomFalsePositiveRate,
          blockCacheBytes,
          compaction,
          backgroundCompaction);
    }
  }
}
