package io.velokv.bench.load;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class LoadToolsTest {

  @Test
  void zipfianFavoursLowIndexesAndStaysInRange() {
    ZipfianGenerator zipf = new ZipfianGenerator(10_000);
    int hot = 0;
    for (int i = 0; i < 100_000; i++) {
      long k = zipf.nextIndex();
      assertThat(k).isBetween(0L, 9_999L);
      if (k < 100) {
        hot++;
      }
    }
    // The top 1% of keys receive a large share of requests (about a third for theta 0.99).
    assertThat(hot).isGreaterThan(20_000);
  }

  @Test
  void latencyRecorderReportsPercentiles() {
    LatencyRecorder r = new LatencyRecorder();
    for (int i = 1; i <= 100; i++) {
      r.record(i * 1000L);
    }
    assertThat(r.count()).isEqualTo(100);
    assertThat(r.percentileMillis(50)).isBetween(49.0, 51.0);
    assertThat(r.maxMillis()).isBetween(99.0, 101.0);
  }

  @Test
  void argumentParsing() {
    var opts = LoadGenerator.parse(new String[] {"--workload", "B", "--load", "--threads", "8"});
    assertThat(opts)
        .containsEntry("workload", "B")
        .containsEntry("load", "true")
        .containsEntry("threads", "8");
    assertThatThrownBy(() -> LoadGenerator.parse(new String[] {"oops"}))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
