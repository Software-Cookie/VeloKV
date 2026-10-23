package io.velokv.storage.wal;

import java.nio.file.Path;

// Settings for one write-ahead log directory.
public record WalOptions(Path directory, long maxSegmentBytes, FsyncPolicy fsyncPolicy) {

  // Default segment size before rotation.
  public static final long DEFAULT_SEGMENT_BYTES = 64L * 1024 * 1024;

  public WalOptions {
    if (maxSegmentBytes < 1024) {
      throw new IllegalArgumentException("segment size too small: " + maxSegmentBytes);
    }
  }

  // Creates options with the default segment size and a 5 ms group-commit interval.
  public static WalOptions defaults(Path directory) {
    return new WalOptions(directory, DEFAULT_SEGMENT_BYTES, new FsyncPolicy.EveryInterval(5));
  }
}
