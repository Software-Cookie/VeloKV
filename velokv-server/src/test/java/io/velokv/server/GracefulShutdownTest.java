package io.velokv.server;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.velokv.proto.GetRequest;
import io.velokv.proto.KvServiceGrpc;
import io.velokv.server.config.NodeConfig;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class GracefulShutdownTest {

  @TempDir Path dir;

  @Test
  void serverStartsOnFreePortServesAndShutsDownCleanly() {
    Properties p = new Properties();
    p.setProperty("grpc.port", "0");
    p.setProperty("metrics.port", "0");
    p.setProperty("standalone", "true");
    p.setProperty("data.dir", dir.toString());
    NodeConfig config = NodeConfig.fromProperties(p, Map.of());
    VeloKvServer server = VeloKvServer.start(config);
    assertThat(server.port()).isPositive();
    assertThat(server.config().standalone()).isTrue();
    ManagedChannel ch =
        NettyChannelBuilder.forAddress("localhost", server.port()).usePlaintext().build();
    var stub = KvServiceGrpc.newBlockingStub(ch);
    assertThat(
            stub.get(
                    GetRequest.newBuilder()
                        .setKey(com.google.protobuf.ByteString.copyFromUtf8("k"))
                        .build())
                .getFound())
        .isFalse();
    ch.shutdownNow();
    server.shutdownGracefully(Duration.ofSeconds(2));
    server.shutdownGracefully(Duration.ofSeconds(2));
    server.blockUntilShutdown();
    assertThat(VeloKvServer.parseConfigPath(new String[] {"--config", "a.properties"}))
        .isEqualTo(Path.of("a.properties"));
    assertThat(VeloKvServer.parseConfigPath(new String[] {"--config=b.properties"}))
        .isEqualTo(Path.of("b.properties"));
    assertThat(VeloKvServer.parseConfigPath(new String[] {})).isNull();
  }
}
