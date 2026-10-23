package io.velokv.raft;

import static io.velokv.raft.ReplicationTest.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.velokv.raft.sim.KvTestStateMachine;
import io.velokv.raft.sim.SimCluster;
import io.velokv.raft.snapshot.FileSnapshotStore;
import io.velokv.raft.snapshot.MemorySnapshotStore;
import io.velokv.raft.snapshot.SnapshotStore;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SnapshotTest {

  @TempDir Path dir;

  // Proposes count puts with ~2 KB values and waits for all of them.
  private static void writeMany(SimCluster c, RaftNode leader, int from, int count) {
    String big = "x".repeat(2048);
    List<CompletableFuture<byte[]>> fs = new ArrayList<>();
    for (int i = from; i < from + count; i++) {
      fs.add(leader.propose(KvTestStateMachine.put("w", i, "k" + i, big + i)));
    }
    c.clock().runUntil(() -> fs.stream().allMatch(CompletableFuture::isDone), 10_000);
    fs.forEach(CompletableFuture::join);
  }

  @Test
  void laggingFollowerCatchesUpThroughInstallSnapshot() {
    SimCluster c = SimCluster.create(3, 51, cfg -> cfg.withSnapshotThreshold(50));
    RaftNode leader = c.awaitLeader(3000);
    String lagger =
        c.ids().stream()
            .filter(id -> !id.equals(leader.config().nodeId()))
            .findFirst()
            .orElseThrow();
    c.crash(lagger);
    writeMany(c, leader, 0, 400);
    c.runFor(500);
    // The leader snapshotted (more than 512 KB, so several chunks) and discarded its log prefix.
    assertThat(leader.status().snapshotIndex()).isGreaterThanOrEqualTo(350);
    assertThat(c.member(leader.config().nodeId()).snapshots().latest().orElseThrow().sizeBytes())
        .isGreaterThan(SnapshotHandler.CHUNK_BYTES);
    c.restart(lagger);
    c.clock()
        .runUntil(
            () ->
                c.member(lagger).stateMachine().data().size() == 400
                    && c.member(lagger).log().snapshotIndex() > 0,
            10_000);
    var follower = c.member(lagger);
    assertThat(follower.stateMachine().snapshotsRestored()).isPositive();
    assertThat(follower.stateMachine().data())
        .isEqualTo(c.member(leader.config().nodeId()).stateMachine().data());
    assertThat(follower.log().snapshotIndex()).isPositive();
    // Replication continues normally after the snapshot.
    writeMany(c, leader, 400, 10);
    c.runFor(500);
    assertThat(follower.stateMachine().data()).hasSize(410);
  }

  @Test
  void wholeClusterRestartRecoversFromSnapshotsAndLog() {
    SimCluster c = SimCluster.create(3, 52, cfg -> cfg.withSnapshotThreshold(30));
    RaftNode leader = c.awaitLeader(3000);
    writeMany(c, leader, 0, 100);
    c.runFor(500);
    for (String id : c.ids()) {
      c.crash(id);
    }
    for (String id : c.ids()) {
      c.restart(id);
    }
    RaftNode next = c.awaitLeader(5000);
    // A linearizable read on the new leader sees every acknowledged write.
    await(c, next.readIndex(), 3000);
    assertThat(c.member(next.config().nodeId()).stateMachine().data()).hasSize(100);
    assertThat(c.member(next.config().nodeId()).stateMachine().snapshotsRestored()).isEqualTo(1);
    // Dedup state survived too: retrying an old command does not apply it again.
    byte[] retry = KvTestStateMachine.cas("w", 5, "k5", null, "overwrite");
    assertThat(ReplicationTest.text(await(c, next.propose(retry), 2000))).isEqualTo("OK");
  }

  @Test
  void fileSnapshotStoreCommitsAtomicallyAndKeepsOnlyTheNewest() throws IOException {
    FileSnapshotStore store = new FileSnapshotStore(dir);
    assertThat(store.latest()).isEmpty();
    assertThatThrownBy(store::openLatest).isInstanceOf(IllegalStateException.class);
    SnapshotStore.Writer w = store.begin(10, 2);
    w.stream().write(new byte[] {1, 2, 3});
    assertThat(w.bytesWritten()).isEqualTo(3);
    assertThat(store.latest()).isEmpty();
    SnapshotStore.Meta m = w.commit();
    assertThat(m).isEqualTo(new SnapshotStore.Meta(10, 2, 3));
    SnapshotStore.Writer w2 = store.begin(20, 3);
    w2.stream().write(new byte[] {9, 9});
    w2.commit();
    assertThat(store.latest().orElseThrow().index()).isEqualTo(20);
    try (var files = Files.list(dir)) {
      assertThat(files.count()).isEqualTo(1);
    }
    try (InputStream in = store.openLatest()) {
      assertThat(in.readAllBytes()).containsExactly(9, 9);
    }
    assertThat(store.readChunk(store.latest().orElseThrow(), 1, 10)).containsExactly(9);
    SnapshotStore.Writer aborted = store.begin(30, 3);
    aborted.stream().write(1);
    aborted.abort();
    assertThat(new FileSnapshotStore(dir).latest().orElseThrow().index()).isEqualTo(20);
    assertThat(aborted.index()).isEqualTo(30);
    assertThat(aborted.term()).isEqualTo(3);
  }

  @Test
  void memorySnapshotStoreRejectsReadsOfReplacedSnapshots() throws IOException {
    MemorySnapshotStore store = new MemorySnapshotStore();
    assertThatThrownBy(store::openLatest).isInstanceOf(IllegalStateException.class);
    SnapshotStore.Writer w = store.begin(5, 1);
    w.stream().write(new byte[] {4, 5, 6});
    SnapshotStore.Meta old = w.commit();
    assertThat(store.readChunk(old, 0, 2)).containsExactly(4, 5);
    SnapshotStore.Writer w2 = store.begin(6, 1);
    w2.stream().write(7);
    w2.commit();
    assertThatThrownBy(() -> store.readChunk(old, 0, 2)).isInstanceOf(IllegalStateException.class);
    SnapshotStore.Writer w3 = store.begin(7, 1);
    w3.abort();
    assertThat(w3.bytesWritten()).isZero();
    assertThat(w3.index()).isEqualTo(7);
    assertThat(w3.term()).isEqualTo(1);
  }
}
