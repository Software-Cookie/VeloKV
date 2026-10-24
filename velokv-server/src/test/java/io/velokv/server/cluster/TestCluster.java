package io.velokv.server.cluster;

import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.velokv.proto.AdminServiceGrpc;
import io.velokv.proto.ClusterStatusRequest;
import io.velokv.proto.ClusterStatusResponse;
import io.velokv.proto.KvServiceGrpc;
import io.velokv.server.VeloKvServer;
import io.velokv.server.config.NodeConfig;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

// Starts real VeloKV server processes (in this JVM) on free localhost ports for integration tests.
final class TestCluster implements AutoCloseable {

  final Map<String, Integer> ports = new LinkedHashMap<>();
  final Map<String, VeloKvServer> servers = new LinkedHashMap<>();
  private final Map<String, ManagedChannel> channels = new LinkedHashMap<>();
  private final Path dir;
  private final int shards;
  final Properties extra = new Properties();

  // Reserves ports for size nodes under the given data directory.
  TestCluster(Path dir, int size, int shards) {
    this.dir = dir;
    this.shards = shards;
    for (int i = 1; i <= size; i++) {
      ports.put("n" + i, freePort());
    }
  }

  // Returns a currently free TCP port.
  static int freePort() {
    try (ServerSocket s = new ServerSocket(0)) {
      return s.getLocalPort();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // Builds the config of one node.
  NodeConfig config(String id) {
    List<String> peers = new ArrayList<>();
    ports.forEach((pid, port) -> peers.add(pid + "@localhost:" + port));
    Properties p = new Properties();
    p.setProperty("node.id", id);
    p.setProperty("grpc.port", Integer.toString(ports.get(id)));
    p.setProperty("data.dir", dir.resolve(id).toString());
    p.setProperty("peers", String.join(",", peers));
    p.setProperty("shards", Integer.toString(shards));
    p.setProperty("raft.fsync", "false");
    p.setProperty("metrics.port", "0");
    p.putAll(extra);
    return NodeConfig.fromProperties(p, Map.of());
  }

  // Starts every node.
  void startAll() {
    for (String id : ports.keySet()) {
      start(id);
    }
  }

  // Starts (or restarts) one node.
  void start(String id) {
    servers.put(id, VeloKvServer.start(config(id)));
  }

  // Stops one node.
  void stop(String id) {
    VeloKvServer s = servers.remove(id);
    if (s != null) {
      s.shutdownGracefully(Duration.ofSeconds(2));
    }
  }

  // Returns a channel to a node.
  ManagedChannel channel(String id) {
    return channels.computeIfAbsent(
        id, k -> NettyChannelBuilder.forAddress("localhost", ports.get(k)).usePlaintext().build());
  }

  // Returns a KV stub with a 5 second deadline.
  KvServiceGrpc.KvServiceBlockingStub kv(String id) {
    return KvServiceGrpc.newBlockingStub(channel(id)).withDeadlineAfter(5, TimeUnit.SECONDS);
  }

  // Returns the status reported by a node.
  ClusterStatusResponse status(String id) {
    return AdminServiceGrpc.newBlockingStub(channel(id))
        .withDeadlineAfter(2, TimeUnit.SECONDS)
        .clusterStatus(ClusterStatusRequest.getDefaultInstance());
  }

  // Waits until some running node reports itself leader of the shard; returns its id.
  String awaitLeader(int shard, long millis) throws InterruptedException {
    long deadline = System.currentTimeMillis() + millis;
    while (System.currentTimeMillis() < deadline) {
      for (String id : servers.keySet()) {
        ClusterStatusResponse s = status(id);
        if (s.getShardsCount() > shard && s.getShards(shard).getRole().equals("LEADER")) {
          return id;
        }
      }
      Thread.sleep(20);
    }
    throw new AssertionError("no leader for shard " + shard);
  }

  // Stops every node and closes channels.
  @Override
  public void close() {
    channels.values().forEach(ManagedChannel::shutdownNow);
    for (String id : List.copyOf(servers.keySet())) {
      stop(id);
    }
  }
}
