package io.velokv.server.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.velokv.raft.message.RaftMessages;
import io.velokv.server.api.GrpcErrors;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

// A Raft request that reaches the wrong node (stale IP) must be refused, and the sender must
// rebuild its channel so the host name is resolved again.
class TargetNodeTest {

  @Test
  void requestForAnotherNodeIsRefusedAndTheChannelIsRebuilt() throws Exception {
    // The server is node n2 but the client believes this address belongs to n3.
    Server server =
        NettyServerBuilder.forPort(0)
            .addService(
                ServerInterceptors.intercept(
                    new RaftServiceImpl(groupId -> null), new TargetNodeInterceptor("n2")))
            .build()
            .start();
    PeerChannels channels = new PeerChannels(Map.of("n3", "localhost:" + server.getPort()));
    try {
      GrpcRaftTransport transport = new GrpcRaftTransport(0, channels, 2000, 2000);
      ManagedChannel before = channels.channel("n3");
      var request = new RaftMessages.AppendEntriesRequest(1, "n1", 0, 0, List.of(), 0);
      assertThatThrownBy(() -> transport.appendEntries("n3", request).join())
          .isInstanceOf(CompletionException.class)
          .satisfies(
              e -> {
                assertThat(Status.fromThrowable(e).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
                assertThat(Status.trailersFromThrowable(e).get(GrpcErrors.ERROR))
                    .isEqualTo(TargetNodeInterceptor.WRONG_NODE);
              });
      assertThat(channels.channel("n3")).isNotSameAs(before);
      // A request addressed to the right node passes the interceptor (and then finds no group 0).
      PeerChannels right = new PeerChannels(Map.of("n2", "localhost:" + server.getPort()));
      GrpcRaftTransport ok = new GrpcRaftTransport(0, right, 2000, 2000);
      assertThatThrownBy(() -> ok.appendEntries("n2", request).join())
          .satisfies(
              e -> assertThat(Status.fromThrowable(e).getCode()).isEqualTo(Status.Code.NOT_FOUND));
      right.close();
    } finally {
      channels.close();
      server.shutdownNow();
    }
  }
}
