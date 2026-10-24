package io.velokv.client;

import static org.assertj.core.api.Assertions.assertThat;

import io.velokv.proto.ClusterStatusResponse;
import io.velokv.proto.KeyValue;
import io.velokv.proto.ShardStatus;
import io.velokv.server.VeloKvServer;
import io.velokv.server.config.NodeConfig;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

// Three real nodes with four shards (four Raft groups per node), driven by the smart client.
class ShardedClusterTest {

  @TempDir Path dir;
  private final Map<String, Integer> ports = new LinkedHashMap<>();
  private final Map<String, VeloKvServer> servers = new LinkedHashMap<>();

  // Returns a free TCP port.
  private static int freePort() {
    try (ServerSocket s = new ServerSocket(0)) {
      return s.getLocalPort();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // Starts one node of the cluster.
  private void start(String id) {
    List<String> peers = new ArrayList<>();
    ports.forEach((pid, port) -> peers.add(pid + "@localhost:" + port));
    Properties p = new Properties();
    p.setProperty("node.id", id);
    p.setProperty("grpc.port", Integer.toString(ports.get(id)));
    p.setProperty("data.dir", dir.resolve(id).toString());
    p.setProperty("peers", String.join(",", peers));
    p.setProperty("shards", "4");
    p.setProperty("raft.fsync", "false");
    p.setProperty("metrics.port", "0");
    servers.put(id, VeloKvServer.start(NodeConfig.fromProperties(p, Map.of())));
  }

  @AfterEach
  void stopAll() {
    servers.values().forEach(s -> s.shutdownGracefully(Duration.ofSeconds(2)));
  }

  // Encodes text.
  private static byte[] b(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  // Returns the seed list for the client.
  private String seeds() {
    List<String> out = new ArrayList<>();
    ports.values().forEach(p -> out.add("localhost:" + p));
    return String.join(",", out);
  }

  @Test
  void smartClientRoutesAcrossShardsAndSurvivesANodeLoss() throws Exception {
    for (int i = 1; i <= 3; i++) {
      ports.put("n" + i, freePort());
    }
    ports.keySet().forEach(this::start);
    try (VeloKvClient client = VeloKvClient.connect(seeds(), Duration.ofSeconds(3))) {
      for (int i = 0; i < 300; i++) {
        client.put(b(String.format("user:%04d", i)), b("v" + i));
      }
      for (int i = 0; i < 300; i += 7) {
        assertThat(client.get(b(String.format("user:%04d", i))))
            .hasValueSatisfying(v -> assertThat(v).isNotEmpty());
      }
      // SCAN fans out to every shard and merges in key order.
      List<KeyValue> page = client.scan(b("user:0100"), b("user:0110"), 100);
      assertThat(page)
          .extracting(kv -> kv.getKey().toStringUtf8())
          .containsExactly(
              "user:0100",
              "user:0101",
              "user:0102",
              "user:0103",
              "user:0104",
              "user:0105",
              "user:0106",
              "user:0107",
              "user:0108",
              "user:0109");
      assertThat(client.scan(b("user:"), b(""), 5)).hasSize(5);
      assertThat(client.cas(b("lock"), null, b("me"))).isTrue();
      assertThat(client.cas(b("lock"), null, b("you"))).isFalse();
      client.delete(b("user:0000"));
      assertThat(client.get(b("user:0000"))).isEmpty();

      // Every node hosts every shard; each shard has exactly one leader.
      ClusterStatusResponse status = client.status();
      assertThat(status.getShardsCount()).isEqualTo(4);
      Set<String> leaderNodes = new HashSet<>();
      for (ShardStatus s : status.getShardsList()) {
        assertThat(s.getLeaderId()).isNotEmpty();
        leaderNodes.add(s.getLeaderId());
      }
      assertThat(client.config().getShardCount()).isEqualTo(4);
      assertThat(client.knownAddresses()).hasSize(3);

      // Losing one node of three keeps every shard writable and readable.
      String victim = leaderNodes.iterator().next();
      servers.remove(victim).shutdownGracefully(Duration.ofSeconds(2));
      for (int i = 300; i < 340; i++) {
        client.put(b(String.format("user:%04d", i)), b("v" + i));
      }
      for (int i = 1; i < 340; i += 13) {
        assertThat(client.get(b(String.format("user:%04d", i)))).isPresent();
      }
    }
  }
}
