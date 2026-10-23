package io.velokv.storage.engine;

// A point-in-time snapshot of engine counters, used for metrics and amplification reports.
public record EngineStats(
    int tableCount,
    long sstBytes,
    long memTableBytes,
    long userBytesWritten,
    long flushCount,
    long flushBytesWritten,
    long compactionCount,
    long compactionBytesRead,
    long compactionBytesWritten,
    double blockCacheHitRate) {

  // Returns bytes written to SSTables divided by bytes written by users (excludes the WAL).
  public double writeAmplification() {
    return userBytesWritten == 0
        ? 0
        : (double) (flushBytesWritten + compactionBytesWritten) / userBytesWritten;
  }
}
