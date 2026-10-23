package io.velokv.raft;

import static io.velokv.raft.ReplicationTest.await;
import static org.assertj.core.api.Assertions.assertThat;

import io.velokv.raft.sim.KvTestStateMachine;
import io.velokv.raft.sim.SimCluster;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class ReadIndexTest {

  @Test
  void readAfterWriteSeesTheWrite() {
    SimCluster c = SimCluster.create(3, 41);
    RaftNode leader = c.awaitLeader(3000);
    await(c, leader.propose(KvTestStateMachine.put("c", 1, "k", "v1")), 2000);
    long index = await(c, leader.readIndex(), 2000);
    assertThat(index).isGreaterThanOrEqualTo(2);
    assertThat(c.member(leader.config().nodeId()).stateMachine().get("k")).isEqualTo("v1");
  }

  @Test
  void deposedLeaderCannotServeReadsWhilePartitioned() {
    SimCluster c = SimCluster.create(3, 42);
    RaftNode old = c.awaitLeader(3000);
    c.runFor(300);
    String oldId = old.config().nodeId();
    c.network().isolate(Set.of(oldId));
    CompletableFuture<Long> staleRead = old.readIndex();
    // The majority side elects a new leader and accepts a write the old leader never sees.
    c.clock()
        .runUntil(
            () -> c.leader().map(l -> !l.config().nodeId().equals(oldId)).orElse(false), 3000);
    RaftNode fresh = c.leader().orElseThrow();
    await(c, fresh.propose(KvTestStateMachine.put("c", 1, "k", "new")), 2000);
    c.runFor(1000);
    // The isolated node never got a majority for its read round, so the read failed.
    assertThat(staleRead).isCompletedExceptionally();
    assertThat(old.isLeader()).isFalse();
    c.network().heal();
    c.runFor(1000);
    assertThat(c.member(oldId).stateMachine().get("k")).isEqualTo("new");
  }

  @Test
  void readsBeforeTheFirstCommitOfANewTermWaitForTheNoOp() {
    SimCluster c = SimCluster.create(3, 43);
    RaftNode leader = c.awaitLeader(3000);
    CompletableFuture<Long> early = leader.readIndex();
    await(c, early, 2000);
    assertThat(early.join()).isGreaterThanOrEqualTo(1);
  }

  @Test
  void leaseReadsWorkAndExpireWhenIsolated() {
    SimCluster c = SimCluster.create(3, 44, cfg -> cfg.withReadMode(RaftConfig.ReadMode.LEASE));
    RaftNode leader = c.awaitLeader(3000);
    await(c, leader.propose(KvTestStateMachine.put("c", 1, "k", "v")), 2000);
    c.runFor(200);
    long before = c.network().counters()[0];
    long idx = await(c, leader.readIndex(), 50);
    assertThat(idx).isPositive();
    // A lease read sends no extra messages.
    assertThat(c.network().counters()[0]).isEqualTo(before);
    c.network().isolate(Set.of(leader.config().nodeId()));
    c.runFor(400);
    CompletableFuture<Long> late = leader.readIndex();
    c.runFor(1000);
    assertThat(late).isCompletedExceptionally();
  }

  @Test
  void singleNodeGroupServesReadsAndWritesAlone() {
    SimCluster c = SimCluster.create(1, 45);
    RaftNode leader = c.awaitLeader(1000);
    await(c, leader.propose(KvTestStateMachine.put("c", 1, "k", "solo")), 500);
    await(c, leader.readIndex(), 500);
    assertThat(c.member("n1").stateMachine().get("k")).isEqualTo("solo");
  }
}
