package io.velokv.raft.sim;

import io.velokv.raft.RaftNode;
import io.velokv.raft.message.RaftMessages.AppendEntriesRequest;
import io.velokv.raft.message.RaftMessages.AppendEntriesResponse;
import io.velokv.raft.message.RaftMessages.InstallSnapshotRequest;
import io.velokv.raft.message.RaftMessages.InstallSnapshotResponse;
import io.velokv.raft.message.RaftMessages.RequestVoteRequest;
import io.velokv.raft.message.RaftMessages.RequestVoteResponse;
import io.velokv.raft.transport.RaftTransport;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

// In-process network for the simulator. Each message (request and response separately) gets a
// random delay, which also reorders messages; it can be dropped at random, and partitions block
// traffic between groups of nodes. A lost message makes the caller's future fail after rpcTimeout,
// like a real RPC deadline.
public final class SimNetwork {

  private final SimClock clock;
  private final Map<String, RaftNode> nodes = new HashMap<>();
  private final Map<String, Integer> partitionOf = new HashMap<>();
  private double dropRate;
  private long minDelay = 1;
  private long maxDelay = 5;
  private long rpcTimeout = 100;
  private long delivered;
  private long dropped;

  // Creates a network driven by the given clock.
  public SimNetwork(SimClock clock) {
    this.clock = clock;
  }

  // Registers (or replaces after a restart) the node that receives messages for an id.
  public void attach(String id, RaftNode node) {
    nodes.put(id, node);
  }

  // Removes a node, as if its process died: messages to it are lost.
  public void detach(String id) {
    nodes.remove(id);
  }

  // Sets the probability that any single message is lost.
  public void setDropRate(double probability) {
    dropRate = probability;
  }

  // Sets the delivery delay range, which also causes reordering.
  public void setDelayRange(long minMillis, long maxMillis) {
    minDelay = minMillis;
    maxDelay = maxMillis;
  }

  // Sets how long a caller waits before a lost message fails its future.
  public void setRpcTimeout(long millis) {
    rpcTimeout = millis;
  }

  // Splits the cluster in two: the listed nodes on one side, everyone else on the other.
  public void partition(Set<String> group) {
    partitionOf.clear();
    for (String id : group) {
      partitionOf.put(id, 1);
    }
  }

  // Isolates each node of the set from everyone (each in its own group).
  public void isolate(Set<String> ids) {
    partitionOf.clear();
    int g = 2;
    for (String id : ids) {
      partitionOf.put(id, g++);
    }
  }

  // Removes all partitions so every node can talk again.
  public void heal() {
    partitionOf.clear();
  }

  // Returns counters of delivered and dropped messages.
  public long[] counters() {
    return new long[] {delivered, dropped};
  }

  // Returns true if a message between the two nodes would pass the partition rules.
  private boolean connected(String a, String b) {
    return partitionOf.getOrDefault(a, 0).equals(partitionOf.getOrDefault(b, 0));
  }

  // Returns the transport that node "from" uses to reach its peers.
  public RaftTransport transportFor(String from) {
    return new RaftTransport() {
      // Sends a vote request through the simulated network.
      @Override
      public CompletableFuture<RequestVoteResponse> requestVote(String peer, RequestVoteRequest r) {
        return send(from, peer, n -> n.handleRequestVote(r));
      }

      // Sends an AppendEntries request through the simulated network.
      @Override
      public CompletableFuture<AppendEntriesResponse> appendEntries(
          String peer, AppendEntriesRequest r) {
        return send(from, peer, n -> n.handleAppendEntries(r));
      }

      // Sends a snapshot chunk through the simulated network.
      @Override
      public CompletableFuture<InstallSnapshotResponse> installSnapshot(
          String peer, InstallSnapshotRequest r) {
        return send(from, peer, n -> n.handleInstallSnapshot(r));
      }
    };
  }

  // Delivers a request after a delay, then its response after another delay; either leg can be
  // lost, in which case the caller's future fails after the RPC timeout.
  private <T> CompletableFuture<T> send(
      String from, String to, Function<RaftNode, CompletableFuture<T>> call) {
    CompletableFuture<T> result = new CompletableFuture<>();
    clock.schedule(
        () -> result.completeExceptionally(new TimeoutException("rpc timeout")), rpcTimeout);
    if (lost(from, to)) {
      return result;
    }
    clock.schedule(
        () -> {
          RaftNode target = nodes.get(to);
          if (target == null || !connected(from, to)) {
            dropped++;
            return;
          }
          delivered++;
          call.apply(target)
              .whenComplete(
                  (resp, err) -> {
                    if (err != null || lost(to, from)) {
                      return;
                    }
                    clock.schedule(
                        () -> {
                          if (nodes.containsKey(from) && connected(from, to)) {
                            result.complete(resp);
                          }
                        },
                        delay());
                  });
        },
        delay());
    return result;
  }

  // Decides whether a message is dropped by the random drop rate or a partition.
  private boolean lost(String from, String to) {
    if (!connected(from, to) || clock.random().nextDouble() < dropRate) {
      dropped++;
      return true;
    }
    return false;
  }

  // Returns a random delivery delay in the configured range.
  private long delay() {
    return minDelay + (long) (clock.random().nextDouble() * (maxDelay - minDelay + 1));
  }
}
