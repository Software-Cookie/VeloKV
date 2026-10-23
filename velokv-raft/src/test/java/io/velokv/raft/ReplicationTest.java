package io.velokv.raft;

import static org.assertj.core.api.Assertions.assertThat;

import io.velokv.raft.log.HardStateStore;
import io.velokv.raft.log.LogEntry;
import io.velokv.raft.sim.KvTestStateMachine;
import io.velokv.raft.sim.SimCluster;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

class ReplicationTest {

  // Runs the simulation until the future completes (or fails the test after maxMillis).
  static <T> T await(SimCluster c, CompletableFuture<T> f, long maxMillis) {
    c.clock().runUntil(f::isDone, maxMillis);
    assertThat(f).as("future did not complete in %d ms", maxMillis).isDone();
    return f.join();
  }

  // Decodes a state machine result.
  static String text(byte[] b) {
    return new String(b, StandardCharsets.UTF_8);
  }

  @Test
  void proposalsAreAppliedInTheSameOrderOnEveryNode() {
    SimCluster c = SimCluster.create(3, 21);
    RaftNode leader = c.awaitLeader(3000);
    List<CompletableFuture<byte[]>> futures = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      futures.add(leader.propose(KvTestStateMachine.put("c1", i, "k" + (i % 10), "v" + i)));
    }
    c.clock().runUntil(() -> futures.stream().allMatch(CompletableFuture::isDone), 5000);
    for (CompletableFuture<byte[]> f : futures) {
      assertThat(text(f.join())).isEqualTo("OK");
    }
    c.runFor(500);
    List<Long> reference = c.member(leader.config().nodeId()).stateMachine().appliedIndexes();
    assertThat(reference).hasSize(100);
    for (String id : c.ids()) {
      assertThat(c.member(id).stateMachine().appliedIndexes()).isEqualTo(reference);
      assertThat(c.member(id).stateMachine().get("k3")).isEqualTo("v93");
    }
  }

  @Test
  void followerRejectsProposalsWithLeaderHint() {
    SimCluster c = SimCluster.create(3, 22);
    RaftNode leader = c.awaitLeader(3000);
    c.runFor(300);
    RaftNode follower =
        c.runningNodes().stream().filter(n -> !n.isLeader()).findFirst().orElseThrow();
    CompletableFuture<byte[]> f = follower.propose(KvTestStateMachine.put("c", 1, "k", "v"));
    c.runFor(10);
    assertThat(f).isCompletedExceptionally();
    try {
      f.join();
    } catch (CompletionException e) {
      assertThat(((NotLeaderException) e.getCause()).leaderId())
          .isEqualTo(leader.config().nodeId());
    }
  }

  @Test
  void duplicateCommandIsAppliedOnce() {
    SimCluster c = SimCluster.create(3, 23);
    RaftNode leader = c.awaitLeader(3000);
    byte[] cas = KvTestStateMachine.cas("c9", 1, "x", null, "first");
    assertThat(text(await(c, leader.propose(cas), 2000))).isEqualTo("TRUE");
    // A retry of the same command returns the cached result instead of re-running CAS.
    assertThat(text(await(c, leader.propose(cas), 2000))).isEqualTo("TRUE");
    byte[] other = KvTestStateMachine.cas("c9", 2, "x", null, "second");
    assertThat(text(await(c, leader.propose(other), 2000))).isEqualTo("FALSE");
    assertThat(c.member(leader.config().nodeId()).stateMachine().get("x")).isEqualTo("first");
  }

  @Test
  void crashedFollowerCatchesUpAfterRestart() {
    SimCluster c = SimCluster.create(3, 24);
    RaftNode leader = c.awaitLeader(3000);
    String lagger =
        c.ids().stream()
            .filter(id -> !id.equals(leader.config().nodeId()))
            .findFirst()
            .orElseThrow();
    c.crash(lagger);
    for (int i = 0; i < 300; i++) {
      leader.propose(KvTestStateMachine.put("c", i, "k" + i, "v" + i));
    }
    c.runFor(2000);
    c.restart(lagger);
    c.clock().runUntil(() -> c.member(lagger).stateMachine().data().size() == 300, 5000);
    assertThat(c.member(lagger).stateMachine().data())
        .isEqualTo(c.member(leader.config().nodeId()).stateMachine().data());
    assertThat(c.member(lagger).log().lastIndex()).isEqualTo(leader.status().lastLogIndex());
  }

  @Test
  void divergentFollowerLogsConvergeToTheLeader() {
    SimCluster c = SimCluster.create(5, 25);
    c.awaitLeader(3000);
    for (String id : c.ids()) {
      c.crash(id);
    }
    // Hand-made divergent histories in the style of Figure 7: extra, missing and conflicting
    // entries. Every member's stored term is at least its newest log term, as Raft guarantees.
    long[][] terms = {
      {1, 1, 1, 4, 4, 5, 5, 6, 6, 6},
      {1, 1, 1, 4, 4, 5, 5, 6, 6},
      {1, 1, 1, 4},
      {1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3},
      {1, 1, 1, 4, 4, 4, 4}
    };
    for (int m = 0; m < 5; m++) {
      String id = "n" + (m + 1);
      var log = c.member(id).log();
      log.resetTo(0, 0);
      List<LogEntry> entries = new ArrayList<>();
      for (int i = 0; i < terms[m].length; i++) {
        entries.add(new LogEntry(i + 1, terms[m][i], LogEntry.Type.NOOP, new byte[0]));
      }
      log.append(entries);
      c.member(id).hardState().save(new HardStateStore.HardState(6, null));
    }
    for (String id : c.ids()) {
      c.restart(id);
    }
    c.clock().runUntil(() -> c.leader().isPresent(), 10_000);
    RaftNode leader = c.leader().orElseThrow();
    // Whoever wins must have a log at least as up to date as a majority of members.
    long winnerLastTerm = c.member(leader.config().nodeId()).log().lastTerm();
    assertThat(winnerLastTerm).isGreaterThanOrEqualTo(4);
    c.runFor(2000);
    var reference = c.member(leader.config().nodeId()).log();
    for (String id : c.ids()) {
      var log = c.member(id).log();
      assertThat(log.lastIndex()).as(id).isEqualTo(reference.lastIndex());
      for (long i = 1; i <= reference.lastIndex(); i++) {
        assertThat(log.termAt(i)).as("%s index %d", id, i).isEqualTo(reference.termAt(i));
      }
    }
    assertThat(leader.status().commitIndex()).isEqualTo(reference.lastIndex());
  }
}
