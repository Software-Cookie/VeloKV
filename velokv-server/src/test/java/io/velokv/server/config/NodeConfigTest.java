package io.velokv.server.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NodeConfigTest {

  @TempDir Path dir;

  @Test
  void loadsFileAndAppliesEnvironmentOverrides() throws Exception {
    Path file = dir.resolve("node.properties");
    Files.writeString(
        file,
        "node.id=n2\ngrpc.port=9092\npeers=n1@a:9091,n2@b:9092,n3@c:9093\nshards=8\n"
            + "advertise.host=b\nread.mode=LEASE\n");
    Properties p = new Properties();
    try (var r = Files.newBufferedReader(file)) {
      p.load(r);
    }
    NodeConfig c = NodeConfig.fromProperties(p, Map.of("VELOKV_SHARDS", "2"));
    assertThat(c.nodeId()).isEqualTo("n2");
    assertThat(c.peers()).containsOnlyKeys("n1", "n3");
    assertThat(c.shards()).isEqualTo(2);
    assertThat(c.readMode()).isEqualTo("lease");
    assertThat(c.advertiseAddress()).isEqualTo("b:9092");
    assertThat(c.members()).containsKeys("n1", "n2", "n3");
    assertThat(NodeConfig.load(file).grpcPort()).isEqualTo(9092);
    assertThat(NodeConfig.load(null).nodeId()).isNotBlank();
  }

  @Test
  void rejectsInvalidSettings() {
    assertThatThrownBy(() -> NodeConfig.parsePeers("bad-entry", "n1"))
        .isInstanceOf(IllegalArgumentException.class);
    Properties p = new Properties();
    p.setProperty("read.mode", "maybe");
    assertThatThrownBy(() -> NodeConfig.fromProperties(p, Map.of()))
        .isInstanceOf(IllegalArgumentException.class);
    Properties q = new Properties();
    q.setProperty("shards", "0");
    assertThatThrownBy(() -> NodeConfig.fromProperties(q, Map.of()))
        .isInstanceOf(IllegalArgumentException.class);
    Properties t = new Properties();
    t.setProperty("raft.heartbeat.ms", "500");
    assertThatThrownBy(() -> NodeConfig.fromProperties(t, Map.of()))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
