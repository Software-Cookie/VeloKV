package io.velokv.server.cluster;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.velokv.proto.GetRequest;
import io.velokv.proto.PutRequest;
import io.velokv.proto.RequestHeader;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

// Snapshots over real gRPC: a follower that missed many writes catches up with InstallSnapshot,
// and a full restart rebuilds every replica from its snapshot plus the log after it.
class SnapshotRecoveryTest {

  @TempDir Path dir;

  // Writes keys [from, to) to the given node.
  private static void write(TestCluster c, String node, int from, int to) {
    for (int i = from; i < to; i++) {
      c.kv(node)
          .put(
              PutRequest.newBuilder()
                  .setHeader(
                      RequestHeader.newBuilder().setClientId("w").setSequence(i).setShardId(-1))
                  .setKey(ByteString.copyFromUtf8("key-" + i))
                  .setValue(ByteString.copyFromUtf8("value-" + i))
                  .build());
    }
  }

  // Waits until the condition holds or the timeout passes.
  private static void await(java.util.function.BooleanSupplier condition, long millis)
      throws InterruptedException {
    long deadline = System.currentTimeMillis() + millis;
    while (!condition.getAsBoolean() && System.currentTimeMillis() < deadline) {
      Thread.sleep(50);
    }
  }

  @Test
  void laggingFollowerInstallsSnapshotAndClusterRestartRecovers() throws Exception {
    try (TestCluster c = new TestCluster(dir, 3, 1)) {
      c.extra.setProperty("snapshot.threshold", "50");
      c.startAll();
      String leader = c.awaitLeader(0, 10_000);
      write(c, leader, 0, 100);
      String lagger =
          c.ports.keySet().stream().filter(id -> !id.equals(leader)).findFirst().orElseThrow();
      c.stop(lagger);
      write(c, leader, 100, 400);
      await(() -> c.status(leader).getShards(0).getSnapshotIndex() >= 300, 10_000);
      assertThat(c.status(leader).getShards(0).getSnapshotIndex()).isGreaterThanOrEqualTo(300);
      c.start(lagger);
      long target = c.status(leader).getShards(0).getCommitIndex();
      await(() -> c.status(lagger).getShards(0).getLastApplied() >= target, 15_000);
      assertThat(c.status(lagger).getShards(0).getLastApplied()).isGreaterThanOrEqualTo(target);
      assertThat(c.status(lagger).getShards(0).getSnapshotIndex()).isPositive();

      for (String id : c.ports.keySet()) {
        c.stop(id);
      }
      c.startAll();
      String next = c.awaitLeader(0, 10_000);
      for (int i = 0; i < 400; i++) {
        var r =
            c.kv(next)
                .get(GetRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + i)).build());
        assertThat(r.getValue().toStringUtf8()).as("key-%d", i).isEqualTo("value-" + i);
      }
    }
  }
}
