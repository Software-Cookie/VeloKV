package io.velokv.raft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.velokv.raft.message.RaftMessages.AppendEntriesRequest;
import io.velokv.raft.message.RaftMessages.RequestVoteRequest;
import io.velokv.raft.sim.SimCluster;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class LeaderElectionTest {

  @ParameterizedTest
  @ValueSource(ints = {1, 3, 5})
  void electsExactlyOneLeaderAndEveryoneAgrees(int size) {
    SimCluster c = SimCluster.create(size, 42);
    RaftNode leader = c.awaitLeader(3000);
    c.runFor(500);
    long leaders = c.runningNodes().stream().filter(RaftNode::isLeader).count();
    assertThat(leaders).isEqualTo(1);
    for (RaftNode n : c.runningNodes()) {
      assertThat(n.term()).isEqualTo(leader.term());
      assertThat(n.leaderId()).isEqualTo(leader.config().nodeId());
    }
    // The leader's no-op is replicated and committed everywhere.
    c.runFor(500);
    for (RaftNode n : c.runningNodes()) {
      assertThat(n.status().commitIndex()).isGreaterThanOrEqualTo(1);
    }
  }

  @Test
  void reElectsAfterLeaderCrashWithHigherTerm() {
    SimCluster c = SimCluster.create(3, 7);
    RaftNode first = c.awaitLeader(3000);
    String firstId = first.config().nodeId();
    c.crash(firstId);
    c.clock()
        .runUntil(
            () -> c.leader().map(l -> !l.config().nodeId().equals(firstId)).orElse(false), 3000);
    RaftNode second = c.leader().orElseThrow();
    assertThat(second.config().nodeId()).isNotEqualTo(firstId);
    assertThat(second.term()).isGreaterThan(first.term());
    // The old leader comes back and follows the new one.
    c.restart(firstId);
    c.runFor(1000);
    RaftNode back = c.node(firstId).orElseThrow();
    assertThat(back.isLeader()).isFalse();
    assertThat(back.leaderId()).isEqualTo(second.config().nodeId());
  }

  @Test
  void nodeWithStaleLogCannotWin() {
    for (long seed = 1; seed <= 20; seed++) {
      SimCluster c = SimCluster.create(3, seed);
      RaftNode leader = c.awaitLeader(3000);
      String leaderId = leader.config().nodeId();
      List<String> followers = c.ids().stream().filter(id -> !id.equals(leaderId)).toList();
      String stale = followers.get(0);
      String fresh = followers.get(1);
      // Take one follower down, then force a new election so the fresh follower receives a
      // newer no-op entry that the stale follower never sees.
      c.crash(stale);
      c.crash(leaderId);
      c.restart(leaderId);
      c.clock()
          .runUntil(
              () ->
                  c.leader().isPresent()
                      && c.member(fresh).log().lastIndex() > c.member(stale).log().lastIndex(),
              3000);
      assertThat(c.member(fresh).log().lastIndex())
          .isGreaterThan(c.member(stale).log().lastIndex());
      // Now only the stale node and the fresh node run: the fresh one must be the leader.
      c.crash(leaderId);
      c.restart(stale);
      c.clock().runUntil(() -> c.leader().isPresent(), 5000);
      RaftNode winner = c.leader().orElseThrow();
      assertThat(winner.config().nodeId()).as("seed %d", seed).isEqualTo(fresh);
    }
  }

  @Test
  void neverTwoLeadersInTheSameTermUnderRandomCrashes() {
    for (long seed = 100; seed < 200; seed++) {
      SimCluster c = SimCluster.create(5, seed);
      Map<Long, String> leaderOfTerm = new HashMap<>();
      for (int round = 0; round < 15; round++) {
        String victim = c.ids().get(c.clock().random().nextInt(5));
        if (c.clock().random().nextBoolean()) {
          c.crash(victim);
        } else {
          c.restart(victim);
        }
        long end = c.clock().now() + 300;
        while (c.clock().now() < end && c.clock().step()) {
          for (RaftNode n : c.runningNodes()) {
            if (n.isLeader()) {
              String prev = leaderOfTerm.putIfAbsent(n.term(), n.config().nodeId());
              assertThat(prev == null || prev.equals(n.config().nodeId()))
                  .as("two leaders in term %d (seed %d)", n.term(), seed)
                  .isTrue();
            }
          }
        }
      }
    }
  }

  @Test
  void leaderStepsDownWhenItSeesAHigherTerm() {
    SimCluster c = SimCluster.create(3, 11);
    RaftNode leader = c.awaitLeader(3000);
    long term = leader.term();
    leader.handleAppendEntries(new AppendEntriesRequest(term + 5, "intruder", 0, 0, List.of(), 0));
    c.runFor(1);
    assertThat(leader.isLeader()).isFalse();
    assertThat(leader.term()).isEqualTo(term + 5);
    // A stale request is rejected and reveals the current term.
    var stale = leader.handleRequestVote(new RequestVoteRequest(term, "x", 100, 100, false));
    c.runFor(1);
    assertThat(stale.join().voteGranted()).isFalse();
    assertThat(stale.join().term()).isEqualTo(term + 5);
  }

  @Test
  void preVoteStopsAPartitionedNodeFromDisruptingTheLeader() {
    SimCluster c = SimCluster.create(3, 5);
    RaftNode leader = c.awaitLeader(3000);
    c.runFor(500);
    long term = leader.term();
    String loner =
        c.ids().stream()
            .filter(id -> !id.equals(leader.config().nodeId()))
            .findFirst()
            .orElseThrow();
    c.network().isolate(Set.of(loner));
    c.runFor(5000);
    // Pre-votes never succeed while isolated, so its term does not run away.
    assertThat(c.node(loner).orElseThrow().term()).isEqualTo(term);
    c.network().heal();
    c.runFor(2000);
    assertThat(c.leader().orElseThrow().config().nodeId()).isEqualTo(leader.config().nodeId());
    assertThat(c.leader().orElseThrow().term()).isEqualTo(term);
  }

  @Test
  void configValidation() {
    assertThatThrownBy(() -> RaftConfig.defaults("n1", 0, List.of("n1")))
        .isInstanceOf(IllegalArgumentException.class);
    RaftConfig ok = RaftConfig.defaults("n1", 0, List.of("n2", "n3"));
    assertThat(ok.quorum()).isEqualTo(2);
    assertThatThrownBy(() -> ok.withTimeouts(100, 50, 10))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> ok.withTimeouts(100, 200, 100))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(ok.withSnapshotThreshold(5).snapshotThreshold()).isEqualTo(5);
    assertThat(ok.withReadMode(RaftConfig.ReadMode.LEASE).readMode())
        .isEqualTo(RaftConfig.ReadMode.LEASE);
    assertThat(new NotLeaderException(null).getMessage()).contains("unknown");
    assertThat(new NotLeaderException("n2").leaderId()).isEqualTo("n2");
  }
}
