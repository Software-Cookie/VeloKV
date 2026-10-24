package io.velokv.bench.load;

import io.velokv.client.VeloKvClient;
import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

// Command-line load generator for a running cluster.
//
//   ./gradlew :velokv-bench:run --args="--servers localhost:9091 --workload A --threads 32
//       --duration 30 --records 10000 --load"
//
// --load inserts the records first; without it the existing data is used.
public final class LoadGenerator {

  private LoadGenerator() {}

  // Parses arguments, optionally loads data, runs the workload and prints the report.
  public static void main(String[] args) throws InterruptedException {
    Map<String, String> opts = parse(args);
    String servers = opts.getOrDefault("servers", "localhost:9091");
    WorkloadRunner.Workload workload =
        WorkloadRunner.Workload.valueOf(
            opts.getOrDefault("workload", "A").toUpperCase(Locale.ROOT));
    int threads = Integer.parseInt(opts.getOrDefault("threads", "32"));
    int seconds = Integer.parseInt(opts.getOrDefault("duration", "30"));
    int records = Integer.parseInt(opts.getOrDefault("records", "10000"));
    int valueSize = Integer.parseInt(opts.getOrDefault("value-size", "100"));
    try (VeloKvClient client = VeloKvClient.connect(servers, Duration.ofSeconds(5))) {
      WorkloadRunner runner = new WorkloadRunner(client, records, valueSize);
      if (opts.containsKey("load")) {
        long t0 = System.nanoTime();
        runner.load(threads);
        System.out.printf(
            "loaded %,d records in %.1f s%n", records, (System.nanoTime() - t0) / 1e9);
      }
      System.out.print(runner.run(workload, threads, Duration.ofSeconds(seconds)).format());
    }
  }

  // Turns "--name value" and "--flag" arguments into a map.
  static Map<String, String> parse(String[] args) {
    Map<String, String> out = new HashMap<>();
    for (int i = 0; i < args.length; i++) {
      if (!args[i].startsWith("--")) {
        throw new IllegalArgumentException("unexpected argument: " + args[i]);
      }
      String name = args[i].substring(2);
      boolean hasValue = i + 1 < args.length && !args[i + 1].startsWith("--");
      out.put(name, hasValue ? args[++i] : "true");
    }
    return out;
  }
}
