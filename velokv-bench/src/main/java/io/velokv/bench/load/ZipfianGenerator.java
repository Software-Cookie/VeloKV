package io.velokv.bench.load;

import java.util.concurrent.ThreadLocalRandom;

// Zipfian key chooser, the distribution YCSB uses for "a few keys are very popular" traffic
// (Gray et al., "Quickly Generating Billion-Record Synthetic Databases", 1994). Item 0 is the
// most popular; with theta = 0.99 the top 1% of keys get roughly a third of the requests.
//
// Complexity: O(n) once to compute zeta(n), then O(1) per sample.
public final class ZipfianGenerator {

  // YCSB's default skew.
  public static final double THETA = 0.99;

  private final long items;
  private final double alpha;
  private final double zetaN;
  private final double eta;
  private final double theta;

  // Prepares a generator over items 0..items-1.
  public ZipfianGenerator(long items) {
    this.items = items;
    this.theta = THETA;
    this.zetaN = zeta(items, theta);
    double zeta2 = zeta(2, theta);
    this.alpha = 1.0 / (1.0 - theta);
    this.eta = (1 - Math.pow(2.0 / items, 1 - theta)) / (1 - zeta2 / zetaN);
  }

  // Computes the generalized harmonic number sum_{i=1..n} 1 / i^theta.
  static double zeta(long n, double theta) {
    double sum = 0;
    for (long i = 1; i <= n; i++) {
      sum += 1 / Math.pow(i, theta);
    }
    return sum;
  }

  // Returns the next item index following the Zipfian distribution.
  public long nextIndex() {
    double u = ThreadLocalRandom.current().nextDouble();
    double uz = u * zetaN;
    if (uz < 1.0) {
      return 0;
    }
    if (uz < 1.0 + Math.pow(0.5, theta)) {
      return 1;
    }
    return Math.min(items - 1, (long) (items * Math.pow(eta * u - eta + 1, alpha)));
  }
}
