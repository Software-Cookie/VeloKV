package io.velokv.storage.compaction;

import io.velokv.storage.sstable.SSTableReader;
import java.util.List;
import java.util.Optional;

// Size-tiered compaction (STCS) picker, restricted to runs of tables that are adjacent in age.
//
// Classic STCS groups tables of similar size regardless of age. That is only safe when every
// entry carries its own sequence number. VeloKV orders whole tables by age instead, so merging
// two non-adjacent tables would place the output in the wrong position and let a stale value
// shadow a newer one. Restricting candidates to contiguous runs keeps the newest-first order
// intact (see ADR-007).
//
// Algorithm: for every start position, grow the run while the next table's size stays within
// [bucketLow, bucketHigh] x the run's average. Among runs with at least minTables members, pick
// the one with the smallest average size (cheapest to merge, and small tables are the ones that
// hurt reads most). Complexity: O(n^2) for n tables, and n is small (tens).
public final class SizeTieredStrategy {

  private final CompactionOptions options;

  // Creates a picker with the given thresholds.
  public SizeTieredStrategy(CompactionOptions options) {
    this.options = options;
  }

  // A chosen run: positions [start, end) in the newest-first table list.
  public record Run(int start, int end) {
    // Returns the number of tables in the run.
    public int length() {
      return end - start;
    }
  }

  // Returns the best run to compact, or empty if no run has enough similar-sized tables.
  public Optional<Run> pickCompaction(List<SSTableReader> tablesNewestFirst) {
    long[] sizes = tablesNewestFirst.stream().mapToLong(t -> t.metadata().fileSize()).toArray();
    return pick(sizes);
  }

  // Same as pickCompaction but on raw sizes, which keeps the algorithm easy to unit test.
  Optional<Run> pick(long[] sizes) {
    Run best = null;
    double bestAverage = Double.MAX_VALUE;
    for (int start = 0; start < sizes.length; start++) {
      long sum = sizes[start];
      int end = start + 1;
      while (end < sizes.length && end - start < options.maxTables()) {
        double average = (double) sum / (end - start);
        long next = sizes[end];
        if (next < average * options.bucketLow() || next > average * options.bucketHigh()) {
          break;
        }
        sum += next;
        end++;
      }
      int length = end - start;
      double average = (double) sum / length;
      if (length >= options.minTables() && average < bestAverage) {
        best = new Run(start, end);
        bestAverage = average;
      }
    }
    return Optional.ofNullable(best);
  }
}
