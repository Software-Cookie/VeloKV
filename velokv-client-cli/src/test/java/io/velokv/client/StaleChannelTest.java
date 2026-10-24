package io.velokv.client;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.velokv.proto.AdminServiceGrpc;
import io.velokv.proto.ClusterConfigRequest;
import io.velokv.proto.ClusterConfigResponse;
import io.velokv.proto.ClusterStatusRequest;
import io.velokv.proto.ClusterStatusResponse;
import io.velokv.proto.KvServiceGrpc;
import io.velokv.proto.PutRequest;
import io.velokv.proto.PutResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

// When a host name moves to a new IP (a recreated container), a cached gRPC channel can keep
// talking to whatever node now owns the old IP. The client must notice and rebuild the channel.
class StaleChannelTest {

  @Test
  void selfPointingLeaderHintRebuildsTheChannelInsteadOfLooping() throws Exception {
    AtomicInteger puts = new AtomicInteger();
    int[] port = new int[1];
    Server server =
        NettyServerBuilder.forPort(0)
            .addService(
                new KvServiceGrpc.KvServiceImplBase() {
                  // Fails the first put with a NOT_LEADER hint naming this very address.
                  @Override
                  public void put(PutRequest r, StreamObserver<PutResponse> o) {
                    if (puts.incrementAndGet() == 1) {
                      Metadata t = new Metadata();
                      t.put(ShardRouter.ERROR, "NOT_LEADER");
                      t.put(ShardRouter.LEADER, "localhost:" + port[0]);
                      o.onError(Status.FAILED_PRECONDITION.asRuntimeException(t));
                      return;
                    }
                    o.onNext(PutResponse.getDefaultInstance());
                    o.onCompleted();
                  }
                })
            .addService(new SingleShardAdmin("elsewhere:1"))
            .build()
            .start();
    port[0] = server.getPort();
    try (VeloKvClient client =
        VeloKvClient.connect("localhost:" + port[0], Duration.ofSeconds(2))) {
      client.put("k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8));
      assertThat(puts.get()).isEqualTo(2);
      // A node advertising another address triggers one channel rebuild and a retry, not a loop.
      ClusterStatusResponse s = client.status("localhost:" + port[0]);
      assertThat(s.getAddress()).isEqualTo("elsewhere:1");
    } finally {
      server.shutdownNow();
    }
  }

  // Admin service with a one-shard layout that advertises a fixed address.
  private static final class SingleShardAdmin extends AdminServiceGrpc.AdminServiceImplBase {
    private final String advertised;

    SingleShardAdmin(String advertised) {
      this.advertised = advertised;
    }

    // Reports one shard so every key routes to this server.
    @Override
    public void clusterConfig(ClusterConfigRequest r, StreamObserver<ClusterConfigResponse> o) {
      o.onNext(ClusterConfigResponse.newBuilder().setShardCount(1).setVirtualNodes(1).build());
      o.onCompleted();
    }

    // Reports a status whose advertised address differs from the one the client dialled.
    @Override
    public void clusterStatus(ClusterStatusRequest r, StreamObserver<ClusterStatusResponse> o) {
      o.onNext(ClusterStatusResponse.newBuilder().setNodeId("n9").setAddress(advertised).build());
      o.onCompleted();
    }
  }
}
