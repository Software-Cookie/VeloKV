package io.velokv.server.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.velokv.proto.AdminServiceGrpc;
import io.velokv.proto.ClusterStatusRequest;
import io.velokv.proto.GetRequest;
import io.velokv.proto.KvServiceGrpc;
import io.velokv.proto.PutRequest;
import io.velokv.proto.RequestHeader;
import io.velokv.server.VeloKvServer;
import io.velokv.server.config.NodeConfig;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

// A single-node Raft server exposes Prometheus metrics, a health check, and node metrics in
// ClusterStatus.
class MetricsEndpointTest {

  @TempDir Path dir;

  // Fetches a URL and returns status and body.
  private static HttpResponse<String> get(String url) throws Exception {
    return HttpClient.newHttpClient()
        .send(
            HttpRequest.newBuilder(URI.create(url)).build(), HttpResponse.BodyHandlers.ofString());
  }

  @Test
  void exposesPrometheusMetricsHealthAndNodeMetrics() throws Exception {
    Properties p = new Properties();
    p.setProperty("grpc.port", "0");
    p.setProperty("metrics.port", "0");
    p.setProperty("shards", "2");
    p.setProperty("data.dir", dir.toString());
    VeloKvServer server = VeloKvServer.start(NodeConfig.fromProperties(p, Map.of()));
    ManagedChannel ch =
        NettyChannelBuilder.forAddress("localhost", server.port()).usePlaintext().build();
    try {
      String base = "http://localhost:" + server.metricsPort();
      long deadline = System.currentTimeMillis() + 5000;
      while (get(base + "/health").statusCode() != 200 && System.currentTimeMillis() < deadline) {
        Thread.sleep(50);
      }
      assertThat(get(base + "/health").statusCode()).isEqualTo(200);
      var kv = KvServiceGrpc.newBlockingStub(ch);
      for (int i = 0; i < 20; i++) {
        kv.put(
            PutRequest.newBuilder()
                .setHeader(
                    RequestHeader.newBuilder().setClientId("m").setSequence(i).setShardId(-1))
                .setKey(ByteString.copyFromUtf8("k" + i))
                .setValue(ByteString.copyFromUtf8("v"))
                .build());
      }
      // A plain client that never sets shard_id must work for keys on every shard.
      for (int i = 0; i < 20; i++) {
        var r = kv.get(GetRequest.newBuilder().setKey(ByteString.copyFromUtf8("k" + i)).build());
        assertThat(r.getFound()).as("k%d", i).isTrue();
      }
      String metrics = get(base + "/metrics").body();
      assertThat(metrics)
          .contains("velokv_request_seconds_bucket", "op=\"put\"")
          .contains("raft_term{", "raft_commit_lag{", "raft_is_leader{")
          .contains("flush_count{", "compaction_bytes{", "sstable_count{")
          .contains("node=\"n1\"", "shard=\"1\"");
      var status =
          AdminServiceGrpc.newBlockingStub(ch)
              .clusterStatus(ClusterStatusRequest.getDefaultInstance());
      assertThat(status.getMetrics().getOpsTotal()).isGreaterThanOrEqualTo(20);
      assertThat(status.getMetrics().getWritesTotal()).isGreaterThanOrEqualTo(20);
      assertThat(status.getMetrics().getP99LatencyMs()).isPositive();
    } finally {
      ch.shutdownNow();
      server.shutdownGracefully(Duration.ofSeconds(2));
    }
  }
}
