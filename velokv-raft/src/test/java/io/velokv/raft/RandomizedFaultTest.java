package io.velokv.raft;

import static org.assertj.core.api.Assertions.assertThat;

import io.velokv.raft.check.History;
import io.velokv.raft.check.LinearizabilityChecker;
import io.velokv.raft.log.RaftLog;
import io.velokv.raft.sim.SimClient;
import io.velokv.raft.sim.SimCluster;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

// Randomized fault injection over 200 seeds. Each seed runs a 5-node group with 5 clients for 20
// seconds of virtual time while the network drops, delays and reorders messages, partitions
// nodes, and nodes crash and restart. Snapshots are taken often so InstallSnapshot runs under
// faults too. Afterwards the history must be linearizable, every replica must reach the same
// state, and all logs must agree on committed entries. A failing seed replays exactly.
class RandomizedFaultTest {

  private static final List<String> KEYS = List.of("a", "b", "c", "d", "e", "f");
  private static final List<String> SUMMARY = new ArrayList<>();

  // The 200 seeds.
  static LongStream seeds() {
    return LongStream.rangeClosed(1, 200);
  }

  @ParameterizedTest(name = "seed {0}")
  @MethodSource("seeds")
  void historyIsLinearizableUnderFaults(long seed) {
    SimCluster c = SimCluster.create(5, seed, cfg -> cfg.withSnapshotThreshold(40));
    Random rnd = new Random(seed ^ 0x5DEECE66DL);
    History history = new History();
    List<SimClient> clients = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      SimClient client = new SimClient("c" + i, c, history, KEYS, seed * 100 + i);
      clients.add(client);
      client.start();
    }
    Set<String> down = new HashSet<>();
    long faultsEnd = c.clock().now() + 20_000;
    int faults = 0;
    while (c.clock().now() < faultsEnd) {
      c.runFor(300 + rnd.nextInt(900));
      injectFault(c, rnd, down);
      faults++;
    }
    // Heal everything and let the system settle.
    c.network().heal();
    c.network().setDropRate(0);
    c.network().setDelayRange(1, 5);
    for (String id : c.ids()) {
      c.restart(id);
    }
    c.runFor(3000);
    clients.forEach(SimClient::stop);
    c.runFor(3000);
    finalReads(c, history);
    history.closeOpen();

    LinearizabilityChecker.Result result = LinearizabilityChecker.check(history.operations());
    assertThat(result.ok())
        .as(
            "seed %d: key %s not linearizable: %s",
            seed, result.failingKey(), result.failingHistory())
        .isTrue();
    int ok = clients.stream().mapToInt(SimClient::completed).sum();
    assertThat(ok).as("seed %d made progress", seed).isGreaterThan(20);
    assertReplicasConverged(c, seed);
    assertLogsMatchOnCommittedPrefix(c, seed);
    synchronized (SUMMARY) {
      SUMMARY.add(String.format("seed %3d: %4d ops ok, %3d faults, %s", seed, ok, faults, "PASS"));
    }
  }

  // Applies one random fault: crash, restart, partition, heal, message loss or delay.
  private static void injectFault(SimCluster c, Random rnd, Set<String> down) {
    String node = c.ids().get(rnd.nextInt(c.ids().size()));
    switch (rnd.nextInt(7)) {
      case 0 -> {
        if (down.size() < 2) {
          c.crash(node);
          down.add(node);
        }
      }
      case 1 -> {
        c.restart(node);
        down.remove(node);
      }
      case 2 -> {
        Set<String> side = new HashSet<>();
        for (String id : c.ids()) {
          if (rnd.nextBoolean()) {
            side.add(id);
          }
        }
        c.network().partition(side);
      }
      case 3 -> c.network().heal();
      case 4 -> c.network().setDropRate(rnd.nextDouble() * 0.2);
      case 5 -> c.network().setDelayRange(1, 5 + rnd.nextInt(60));
      default -> c.network().isolate(Set.of(node));
    }
  }

  // Reads every key once more through the leader so acknowledged writes must be visible.
  private static void finalReads(SimCluster c, History history) {
    SimClient finalReader = new SimClient("final", c, history, KEYS, 1);
    for (String key : KEYS) {
      RaftNode leader = c.awaitLeader(5000);
      int id =
          history.invoke(
              "final", io.velokv.raft.check.Operation.Kind.READ, key, null, null, c.clock().now());
      var f = leader.readIndex();
      c.clock().runUntil(f::isDone, 3000);
      if (f.isDone() && !f.isCompletedExceptionally()) {
        history.ok(id, c.member(leader.config().nodeId()).stateMachine().get(key), c.clock().now());
      } else {
        history.fail(id);
      }
    }
    finalReader.stop();
  }

  // Every replica must apply the same commands and end with the same data.
  private static void assertReplicasConverged(SimCluster c, long seed) {
    RaftNode leader = c.awaitLeader(5000);
    c.clock()
        .runUntil(
            () ->
                c.runningNodes().stream()
                    .allMatch(n -> n.status().lastApplied() >= leader.status().commitIndex()),
            10_000);
    var reference = c.member(leader.config().nodeId()).stateMachine().data();
    for (String id : c.ids()) {
      assertThat(c.member(id).stateMachine().data())
          .as("seed %d replica %s", seed, id)
          .isEqualTo(reference);
    }
  }

  // Log Matching: any two logs agree on every entry both hold up to the commit index.
  private static void assertLogsMatchOnCommittedPrefix(SimCluster c, long seed) {
    long commit =
        c.runningNodes().stream().mapToLong(n -> n.status().commitIndex()).min().orElse(0);
    for (String a : c.ids()) {
      for (String b : c.ids()) {
        RaftLog la = c.member(a).log();
        RaftLog lb = c.member(b).log();
        long from = Math.max(la.firstIndex(), lb.firstIndex());
        for (long i = from; i <= commit; i++) {
          assertThat(la.termAt(i))
              .as("seed %d index %d %s vs %s", seed, i, a, b)
              .isEqualTo(lb.termAt(i));
        }
      }
    }
  }

  @AfterAll
  static void writeSummary() throws Exception {
    Path out = Path.of("build", "fault-test-summary.txt");
    Files.createDirectories(out.getParent());
    List<String> lines = new ArrayList<>(SUMMARY);
    lines.sort(null);
    lines.add(0, "Randomized fault test: " + SUMMARY.size() + " seeds passed");
    Files.write(out, lines, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
  }
}
