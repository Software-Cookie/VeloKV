package io.velokv.storage.compaction;

// Settings for size-tiered compaction.
//   minTables  - a run of similar-sized tables must have at least this many members (default 4)
//   maxTables  - never merge more than this many tables at once (default 32)
//   bucketLow / bucketHigh - a table joins a run if its size is within [low, high] x the run's
//                            average size (defaults 0.5 and 1.5, as in Cassandra's STCS)
public record CompactionOptions(int minTables, int maxTables, double bucketLow, double bucketHigh) {

  public CompactionOptions {
    if (minTables < 2 || maxTables < minTables) {
      throw new IllegalArgumentException("need 2 <= minTables <= maxTables");
    }
    if (bucketLow <= 0 || bucketHigh < 1 || bucketLow >= bucketHigh) {
      throw new IllegalArgumentException("need 0 < bucketLow < 1 <= bucketHigh");
    }
  }

  // Returns the default settings.
  public static CompactionOptions defaults() {
    return new CompactionOptions(4, 32, 0.5, 1.5);
  }
}
