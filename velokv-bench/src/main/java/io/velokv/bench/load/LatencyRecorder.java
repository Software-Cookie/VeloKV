package io.velokv.bench.load;

import org.HdrHistogram.ConcurrentHistogram;

// Thread-safe latency histogram (HdrHistogram, 3 significant digits, up to 60 s) for one kind of
// operation.
public final class LatencyRecorder {

  private final ConcurrentHistogram histogram = new ConcurrentHistogram(60_000_000L, 3);

  // Records one latency measurement in microseconds.
  public void record(long micros) {
    histogram.recordValue(Math.max(1, Math.min(micros, 60_000_000L)));
  }

  // Returns the latency at the given percentile, in milliseconds.
  public double percentileMillis(double p) {
    return histogram.getValueAtPercentile(p) / 1000.0;
  }

  // Returns the number of recorded operations.
  public long count() {
    return histogram.getTotalCount();
  }

  // Returns the largest recorded latency, in milliseconds.
  public double maxMillis() {
    return histogram.getMaxValue() / 1000.0;
  }
}
