package io.velokv.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.velokv.proto.GetRequest;
import io.velokv.proto.KvServiceGrpc;
import io.velokv.proto.PutRequest;
import io.velokv.proto.RequestHeader;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

// Runs the real velokv-server Docker image (built with `docker compose build`) as a single node
// and talks to it over gRPC. Skipped when Docker is not running or the image has not been built.
class DockerImageTest {

  static final DockerImageName IMAGE = DockerImageName.parse("velokv/velokv-server:local");

  // Returns true if Docker is reachable and the local image exists.
  private static boolean imageAvailable() {
    try {
      if (!DockerClientFactory.instance().isDockerAvailable()) {
        return false;
      }
      DockerClientFactory.instance().client().inspectImageCmd(IMAGE.asCanonicalNameString()).exec();
      return true;
    } catch (RuntimeException e) {
      return false;
    }
  }

  @Test
  void containerStartsHealthyAndServesReadsAndWrites() {
    assumeTrue(imageAvailable(), "Docker or the velokv-server:local image is not available");
    try (GenericContainer<?> node =
        new GenericContainer<>(IMAGE)
            .withEnv("VELOKV_SHARDS", "2")
            .withExposedPorts(9091, 9100)
            .waitingFor(Wait.forHttp("/health").forPort(9100).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(2))) {
      node.start();
      ManagedChannel ch =
          NettyChannelBuilder.forAddress(node.getHost(), node.getMappedPort(9091))
              .usePlaintext()
              .build();
      try {
        var kv = KvServiceGrpc.newBlockingStub(ch).withDeadlineAfter(10, TimeUnit.SECONDS);
        kv.put(
            PutRequest.newBuilder()
                .setHeader(
                    RequestHeader.newBuilder().setClientId("tc").setSequence(1).setShardId(-1))
                .setKey(ByteString.copyFromUtf8("from-testcontainers"))
                .setValue(ByteString.copyFromUtf8("hello"))
                .build());
        var r =
            kv.get(
                GetRequest.newBuilder()
                    .setKey(ByteString.copyFromUtf8("from-testcontainers"))
                    .build());
        assertThat(r.getValue().toStringUtf8()).isEqualTo("hello");
        assertThat(node.getLogs()).contains("listening on port 9091 (raft mode)");
      } finally {
        ch.shutdownNow();
      }
    }
  }
}
