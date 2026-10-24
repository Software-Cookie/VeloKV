package io.velokv.bench.load;

import io.velokv.client.VeloKvClient;
import io.velokv.proto.ShardStatus;
import io.velokv.routing.ConsistentHashRing;
import io.velokv.server.VeloKvServer;
import io.velokv.server.config.NodeConfig;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Stream;

// Starts a 3-node, 4-shard cluster inside this JVM on localhost, then measures:
//   1. YCSB workload A latency (p99 write latency) with the Raft log fsynced;
//   2. leader failover: a writer keeps writing to shard 0 while the node leading shard 0 is shut
//      down; failover time is the gap between the last write before and the first write after.
// Writes the report to build/cluster-benchmark.txt.
public final class ClusterBenchmark {

  private ClusterBenchmark() {}

  // Runs both measurements and prints the report.
  public static void main(String[] args) throws Exception {
    Path dir = Files.createTempDirectory("velokv-cluster-bench");
    Map<String, Integer> ports = new LinkedHashMap<>();
    for (int i = 1; i <= 3; i++) {
      ports.put("n" + i, freePort());
    }
    Map<String, VeloKvServer> servers = new LinkedHashMap<>();
    for (String id : ports.keySet()) {
      servers.put(id, VeloKvServer.start(config(id, ports, dir)));
    }
    StringBuilder report =
        new StringBuilder(
            "VeloKV cluster benchmark: 3 nodes, 4 shards, localhost, raft.fsync=true\n\n");
    String seeds = String.join(",", ports.values().stream().map(p -> "localhost:" + p).toList());
    try (VeloKvClient client = VeloKvClient.connect(seeds, Duration.ofSeconds(5))) {
      WorkloadRunner runner = new WorkloadRunner(client, 10_000, 100);
      runner.load(32);
      runner.run(WorkloadRunner.Workload.A, 32, Duration.ofSeconds(5));
      report
          .append(runner.run(WorkloadRunner.Workload.A, 32, Duration.ofSeconds(20)).format())
          .append('\n');
      report
          .append(runner.run(WorkloadRunner.Workload.B, 32, Duration.ofSeconds(10)).format())
          .append('\n');
      report.append(failover(client, servers)).append('\n');
    } finally {
      servers.values().forEach(s -> s.shutdownGracefully(Duration.ofSeconds(2)));
      deleteQuietly(dir);
    }
    System.out.print(report);
    Path out = Path.of("build", "cluster-benchmark.txt");
    Files.createDirectories(out.getParent());
    Files.writeString(out, report.toString());
  }

  // Kills the node leading shard 0 under write load and measures the write gap.
  private static String failover(VeloKvClient client, Map<String, VeloKvServer> servers)
      throws InterruptedException {
    ConsistentHashRing ring = new ConsistentHashRing(4, 128);
    List<byte[]> shard0Keys = new ArrayList<>();
    for (int i = 0; shard0Keys.size() < 1000; i++) {
      byte[] k = ("failover-" + i).getBytes(StandardCharsets.UTF_8);
      if (ring.shardFor(k) == 0) {
        shard0Keys.add(k);
      }
    }
    List<Long> results = new ArrayList<>();
    for (int round = 0; round < 3; round++) {
      String leader = leaderOfShard0(client);
      long[] lastOk = {System.nanoTime()};
      long[] maxGap = {0};
      boolean[] running = {true};
      Thread writer =
          Thread.ofVirtual()
              .start(
                  () -> {
                    int i = 0;
                    while (running[0]) {
                      try {
                        client.put(shard0Keys.get(i++ % shard0Keys.size()), new byte[100]);
                        long now = System.nanoTime();
                        maxGap[0] = Math.max(maxGap[0], now - lastOk[0]);
                        lastOk[0] = now;
                      } catch (RuntimeException e) {
                        // The client retries internally; a give-up only extends the gap.
                      }
                    }
                  });
      Thread.sleep(1000);
      maxGap[0] = 0;
      servers.remove(leader).shutdownGracefully(Duration.ofMillis(1));
      Thread.sleep(4000);
      running[0] = false;
      writer.join();
      results.add(maxGap[0] / 1_000_000);
      servers.put(leader, restart(leader, servers));
      Thread.sleep(3000);
    }
    return String.format(
        "leader failover (write gap on shard 0 after killing its leader), 3 rounds: %s ms%n"
            + "  (includes detection: 150-300 ms election timeout, pre-vote, vote, client retry)%n",
        results);
  }

  // Finds the node currently leading shard 0.
  private static String leaderOfShard0(VeloKvClient client) throws InterruptedException {
    for (int i = 0; i < 100; i++) {
      for (String address : client.knownAddresses()) {
        try {
          for (ShardStatus s : client.status(address).getShardsList()) {
            if (s.getShardId() == 0 && s.getRole().equals("LEADER")) {
              return client.status(address).getNodeId();
            }
          }
        } catch (RuntimeException e) {
          // Node down; try the next one.
        }
      }
      Thread.sleep(100);
    }
    throw new IllegalStateException("shard 0 has no leader");
  }

  // Restarts a node with its original configuration and data.
  private static VeloKvServer restart(String id, Map<String, VeloKvServer> running) {
    VeloKvServer any = running.values().iterator().next();
    NodeConfig template = any.config();
    Properties p = new Properties();
    p.setProperty("node.id", id);
    String address = template.members().get(id);
    p.setProperty("grpc.port", address.substring(address.lastIndexOf(':') + 1));
    p.setProperty("data.dir", template.dataDir().getParent().resolve(id).toString());
    List<String> peers = new ArrayList<>();
    template.members().forEach((pid, addr) -> peers.add(pid + "@" + addr));
    p.setProperty("peers", String.join(",", peers));
    p.setProperty("shards", "4");
    p.setProperty("metrics.port", "0");
    return VeloKvServer.start(NodeConfig.fromProperties(p, Map.of()));
  }

  // Builds the config of one node.
  private static NodeConfig config(String id, Map<String, Integer> ports, Path dir) {
    List<String> peers = new ArrayList<>();
    ports.forEach((pid, port) -> peers.add(pid + "@localhost:" + port));
    Properties p = new Properties();
    p.setProperty("node.id", id);
    p.setProperty("grpc.port", Integer.toString(ports.get(id)));
    p.setProperty("data.dir", dir.resolve(id).toString());
    p.setProperty("peers", String.join(",", peers));
    p.setProperty("shards", "4");
    p.setProperty("metrics.port", "0");
    return NodeConfig.fromProperties(p, Map.of());
  }

  // Returns a free TCP port.
  private static int freePort() throws IOException {
    try (ServerSocket s = new ServerSocket(0)) {
      return s.getLocalPort();
    }
  }

  // Deletes a directory tree, ignoring errors.
  private static void deleteQuietly(Path dir) {
    try (Stream<Path> walk = Files.walk(dir)) {
      for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
        Files.deleteIfExists(p);
      }
    } catch (IOException e) {
      System.err.println("could not delete " + dir + ": " + e.getMessage());
    }
  }
}
