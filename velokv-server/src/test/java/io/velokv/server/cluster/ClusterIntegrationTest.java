package io.velokv.server.cluster;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.velokv.proto.CasRequest;
import io.velokv.proto.GetRequest;
import io.velokv.proto.PutRequest;
import io.velokv.proto.RequestHeader;
import io.velokv.proto.ScanRequest;
import io.velokv.server.api.GrpcErrors;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

// Three real nodes talking gRPC on localhost: replication, redirects and leader failover.
class ClusterIntegrationTest {

  @TempDir Path dir;

  // Builds a write header.
  private static RequestHeader header(String client, long seq) {
    return RequestHeader.newBuilder().setClientId(client).setSequence(seq).setShardId(-1).build();
  }

  // Encodes text.
  private static ByteString b(String s) {
    return ByteString.copyFromUtf8(s);
  }

  @Test
  void replicatesRedirectsAndSurvivesLeaderFailure() throws Exception {
    try (TestCluster c = new TestCluster(dir, 3, 1)) {
      c.startAll();
      String leader = c.awaitLeader(0, 10_000);
      for (int i = 0; i < 100; i++) {
        c.kv(leader)
            .put(
                PutRequest.newBuilder()
                    .setHeader(header("w", i))
                    .setKey(b("k" + i))
                    .setValue(b("v" + i))
                    .build());
      }
      // A follower refuses and names the leader in the trailers.
      String follower =
          c.ports.keySet().stream().filter(id -> !id.equals(leader)).findFirst().orElseThrow();
      assertThatThrownBy(() -> c.kv(follower).get(GetRequest.newBuilder().setKey(b("k1")).build()))
          .isInstanceOfSatisfying(
              StatusRuntimeException.class,
              e -> {
                assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
                assertThat(e.getTrailers().get(GrpcErrors.ERROR)).isEqualTo("NOT_LEADER");
                assertThat(e.getTrailers().get(GrpcErrors.LEADER))
                    .isEqualTo("localhost:" + c.ports.get(leader));
              });
      // Kill the leader; the survivors elect a new one that has every acknowledged write.
      long t0 = System.nanoTime();
      c.stop(leader);
      String next = c.awaitLeader(0, 10_000);
      long failoverMillis = (System.nanoTime() - t0) / 1_000_000;
      assertThat(next).isNotEqualTo(leader);
      assertThat(failoverMillis).isLessThan(5000);
      for (int i = 0; i < 100; i++) {
        var r = c.kv(next).get(GetRequest.newBuilder().setKey(b("k" + i)).build());
        assertThat(r.getValue().toStringUtf8()).isEqualTo("v" + i);
      }
      var scan =
          c.kv(next).scan(ScanRequest.newBuilder().setStartKey(b("k")).setLimit(1000).build());
      assertThat(scan.getEntriesCount()).isEqualTo(100);
      // CAS with a retried id is applied once.
      CasRequest cas =
          CasRequest.newBuilder()
              .setHeader(header("cas-client", 1))
              .setKey(b("lock"))
              .setExpectAbsent(true)
              .setNewValue(b("me"))
              .build();
      assertThat(c.kv(next).cas(cas).getSucceeded()).isTrue();
      assertThat(c.kv(next).cas(cas).getSucceeded()).isTrue();
      // The old leader rejoins and catches up from the log.
      c.start(leader);
      long target = c.status(next).getShards(0).getCommitIndex();
      long deadline = System.currentTimeMillis() + 10_000;
      while (c.status(leader).getShards(0).getLastApplied() < target
          && System.currentTimeMillis() < deadline) {
        Thread.sleep(50);
      }
      assertThat(c.status(leader).getShards(0).getLastApplied()).isGreaterThanOrEqualTo(target);
    }
  }

  @Test
  void singleNodeRaftModeServesReadsAndWrites() throws Exception {
    try (TestCluster c = new TestCluster(dir, 1, 1)) {
      c.startAll();
      String leader = c.awaitLeader(0, 5000);
      c.kv(leader)
          .put(
              PutRequest.newBuilder()
                  .setHeader(header("s", 1))
                  .setKey(b("a"))
                  .setValue(b("1"))
                  .build());
      assertThat(c.kv(leader).get(GetRequest.newBuilder().setKey(b("a")).build()).getFound())
          .isTrue();
      assertThat(c.status(leader).getShards(0).getRole()).isEqualTo("LEADER");
    }
  }
}
