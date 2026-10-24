package io.velokv.bench.load;

import io.velokv.client.VeloKvClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

// Runs YCSB-style workloads against a cluster with many virtual-thread clients.
//   A: 50% reads, 50% updates (update heavy)
//   B: 95% reads,  5% updates (read mostly)
//   C: 100% reads            (read only)
// Keys follow a Zipfian distribution over the loaded records; values are random bytes.
public final class WorkloadRunner {

  // The workload mixes, as the fraction of reads.
  public enum Workload {
    A(0.50),
    B(0.95),
    C(1.00);

    final double readFraction;

    Workload(double readFraction) {
      this.readFraction = readFraction;
    }
  }

  // The measured outcome of one run.
  public record Report(
      Workload workload,
      int threads,
      double seconds,
      long operations,
      long errors,
      LatencyRecorder reads,
      LatencyRecorder writes) {

    // Returns operations per second.
    public double throughput() {
      return operations / seconds;
    }

    // Formats the report as a few readable lines.
    public String format() {
      StringBuilder sb = new StringBuilder();
      sb.append(
          String.format("workload %s, %d client threads, %.1f s%n", workload, threads, seconds));
      sb.append(
          String.format(
              "  throughput: %,.0f ops/s (%,d ops, %d errors)%n",
              throughput(), operations, errors));
      appendLatency(sb, "reads ", reads);
      appendLatency(sb, "writes", writes);
      return sb.toString();
    }

    // Adds one latency line if the recorder saw any operations.
    private static void appendLatency(StringBuilder sb, String name, LatencyRecorder r) {
      if (r.count() > 0) {
        sb.append(
            String.format(
                "  %s p50 %.2f ms, p95 %.2f ms, p99 %.2f ms, max %.2f ms (%,d ops)%n",
                name,
                r.percentileMillis(50),
                r.percentileMillis(95),
                r.percentileMillis(99),
                r.maxMillis(),
                r.count()));
      }
    }
  }

  private final VeloKvClient client;
  private final int records;
  private final int valueSize;

  // Creates a runner using a shared client.
  public WorkloadRunner(VeloKvClient client, int records, int valueSize) {
    this.client = client;
    this.records = records;
    this.valueSize = valueSize;
  }

  // Returns the key for record i.
  static byte[] key(long i) {
    return String.format("user%010d", i).getBytes(StandardCharsets.US_ASCII);
  }

  // Inserts every record once using the given number of threads.
  public void load(int threads) throws InterruptedException {
    AtomicLong next = new AtomicLong();
    try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
      for (int t = 0; t < threads; t++) {
        pool.execute(
            () -> {
              byte[] value = new byte[valueSize];
              for (long i; (i = next.getAndIncrement()) < records; ) {
                ThreadLocalRandom.current().nextBytes(value);
                client.put(key(i), value);
              }
            });
      }
      pool.shutdown();
      pool.awaitTermination(1, TimeUnit.HOURS);
    }
  }

  // Runs the workload for the given duration and returns throughput and latency percentiles.
  public Report run(Workload workload, int threads, Duration duration) throws InterruptedException {
    ZipfianGenerator zipf = new ZipfianGenerator(records);
    LatencyRecorder reads = new LatencyRecorder();
    LatencyRecorder writes = new LatencyRecorder();
    AtomicLong ops = new AtomicLong();
    AtomicLong errors = new AtomicLong();
    long start = System.nanoTime();
    long end = start + duration.toNanos();
    try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
      List<Runnable> clients = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        clients.add(() -> runClient(workload, zipf, end, reads, writes, ops, errors));
      }
      clients.forEach(pool::execute);
      pool.shutdown();
      pool.awaitTermination(duration.toSeconds() + 60, TimeUnit.SECONDS);
    }
    double seconds = (System.nanoTime() - start) / 1e9;
    return new Report(workload, threads, seconds, ops.get(), errors.get(), reads, writes);
  }

  // One client loop: chooses read or update by the workload mix and records latency.
  private void runClient(
      Workload workload,
      ZipfianGenerator zipf,
      long end,
      LatencyRecorder reads,
      LatencyRecorder writes,
      AtomicLong ops,
      AtomicLong errors) {
    Random rnd = new Random();
    byte[] value = new byte[valueSize];
    while (System.nanoTime() < end) {
      byte[] k = key(zipf.nextIndex());
      boolean read = rnd.nextDouble() < workload.readFraction;
      long t0 = System.nanoTime();
      try {
        if (read) {
          client.get(k);
        } else {
          rnd.nextBytes(value);
          client.put(k, value);
        }
        long micros = (System.nanoTime() - t0) / 1000;
        (read ? reads : writes).record(micros);
        ops.incrementAndGet();
      } catch (RuntimeException e) {
        errors.incrementAndGet();
      }
    }
  }
}
