package io.velokv.raft;

import static org.assertj.core.api.Assertions.assertThat;

import io.velokv.raft.log.HardStateStore;
import io.velokv.raft.log.RaftLog;
import io.velokv.raft.message.RaftMessages.AppendEntriesRequest;
import io.velokv.raft.message.RaftMessages.AppendEntriesResponse;
import io.velokv.raft.message.RaftMessages.InstallSnapshotRequest;
import io.velokv.raft.message.RaftMessages.InstallSnapshotResponse;
import io.velokv.raft.message.RaftMessages.RequestVoteRequest;
import io.velokv.raft.message.RaftMessages.RequestVoteResponse;
import io.velokv.raft.sim.KvTestStateMachine;
import io.velokv.raft.snapshot.FileSnapshotStore;
import io.velokv.raft.time.EventLoop;
import io.velokv.raft.transport.RaftTransport;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

// Runs three nodes on real event-loop threads with file-backed storage and a direct in-process
// transport, to check the code outside the single-threaded simulator.
class RealThreadClusterTest {

  @TempDir Path dir;
  private final Map<String, RaftNode> nodes = new ConcurrentHashMap<>();
  private final List<EventLoop> loops = new ArrayList<>();
  private final List<RaftLog> logs = new ArrayList<>();

  // Transport that calls the target node's handler directly.
  private RaftTransport transport() {
    return new RaftTransport() {
      // Delivers a vote request in-process.
      @Override
      public CompletableFuture<RequestVoteResponse> requestVote(String peer, RequestVoteRequest r) {
        RaftNode n = nodes.get(peer);
        return n == null
            ? CompletableFuture.failedFuture(new IllegalStateException("down"))
            : n.handleRequestVote(r);
      }

      // Delivers an AppendEntries request in-process.
      @Override
      public CompletableFuture<AppendEntriesResponse> appendEntries(
          String peer, AppendEntriesRequest r) {
        RaftNode n = nodes.get(peer);
        return n == null
            ? CompletableFuture.failedFuture(new IllegalStateException("down"))
            : n.handleAppendEntries(r);
      }

      // Delivers a snapshot chunk in-process.
      @Override
      public CompletableFuture<InstallSnapshotResponse> installSnapshot(
          String peer, InstallSnapshotRequest r) {
        RaftNode n = nodes.get(peer);
        return n == null
            ? CompletableFuture.failedFuture(new IllegalStateException("down"))
            : n.handleInstallSnapshot(r);
      }
    };
  }

  // Starts one node with file-backed storage under dir/id.
  private RaftNode startNode(String id, List<String> all) {
    List<String> peers = new ArrayList<>(all);
    peers.remove(id);
    EventLoop loop = new EventLoop("raft-0-" + id);
    RaftLog log = RaftLog.open(dir.resolve(id), true);
    loops.add(loop);
    logs.add(log);
    RaftNode node =
        new RaftNode(
            RaftConfig.defaults(id, 0, peers),
            new RaftNode.Dependencies(
                log,
                HardStateStore.open(dir.resolve(id), true),
                transport(),
                loop,
                new KvTestStateMachine(),
                loop::execute,
                new FileSnapshotStore(dir.resolve(id).resolve("snapshots"))));
    nodes.put(id, node);
    node.start();
    return node;
  }

  @AfterEach
  void stopAll() {
    nodes.values().forEach(RaftNode::close);
    loops.forEach(EventLoop::close);
    logs.forEach(RaftLog::close);
  }

  // Waits up to the timeout for exactly one leader and returns it.
  private RaftNode awaitLeader(long millis) throws InterruptedException {
    long deadline = System.currentTimeMillis() + millis;
    while (System.currentTimeMillis() < deadline) {
      List<RaftNode> leaders = nodes.values().stream().filter(RaftNode::isLeader).toList();
      if (leaders.size() == 1) {
        return leaders.get(0);
      }
      Thread.sleep(10);
    }
    throw new AssertionError("no single leader");
  }

  @Test
  void electsLeaderAndFailsOverOnRealThreads() throws Exception {
    List<String> ids = List.of("n1", "n2", "n3");
    for (String id : ids) {
      startNode(id, ids);
    }
    RaftNode leader = awaitLeader(5000);
    long failoverStart = System.nanoTime();
    String oldId = leader.config().nodeId();
    nodes.remove(oldId).close();
    RaftNode next = awaitLeader(5000);
    long failoverMillis = (System.nanoTime() - failoverStart) / 1_000_000;
    assertThat(next.config().nodeId()).isNotEqualTo(oldId);
    assertThat(next.term()).isGreaterThan(leader.term());
    assertThat(failoverMillis).isLessThan(3000);
    RaftStatus s = next.status();
    assertThat(s.role()).isEqualTo(Role.LEADER);
    assertThat(s.peers()).containsKey(oldId);
  }
}
