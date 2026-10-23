package io.velokv.raft;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;

// Linearizable reads without writing to the log (Raft thesis section 6.4).
//
// ReadIndex:
//   1. The leader must have committed an entry in its current term (its no-op); before that it
//      does not know the full commit index, so reads wait.
//   2. readIndex = commitIndex.
//   3. The leader confirms it is still leader: a fresh heartbeat round must be acknowledged by a
//      majority. Requests carry the round number they were sent in, so an old in-flight reply
//      cannot confirm a newer read.
//   4. Once lastApplied >= readIndex, local state reflects every write that completed before the
//      read started, and the read can be served.
//
// Lease (optional): if a majority acknowledged a heartbeat sent less than ~90% of the minimum
// election timeout ago, no other leader can exist yet (peers reject pre-votes while they hear from
// a leader), so step 3 is skipped. This trades a network round trip for an assumption of bounded
// clock drift (ADR-004).
final class ReadIndexHandler {

  // Fraction of the election timeout a lease may use, leaving margin for clock drift.
  static final double LEASE_FRACTION = 0.9;

  // A read waiting for its heartbeat round to be confirmed.
  private record PendingRead(long readIndex, long round, CompletableFuture<Long> future) {}

  private final RaftNode node;
  private final List<CompletableFuture<Long>> awaitingLeaderCommit = new ArrayList<>();
  private final List<PendingRead> awaitingRound = new ArrayList<>();
  private final TreeMap<Long, List<CompletableFuture<Long>>> awaitingApply = new TreeMap<>();
  private long round;

  // Creates the read logic for a node.
  ReadIndexHandler(RaftNode node) {
    this.node = node;
  }

  // Event thread: starts a linearizable read; the future completes with the read index once the
  // state machine may be read.
  void readIndex(CompletableFuture<Long> future) {
    if (node.role != Role.LEADER) {
      future.completeExceptionally(new NotLeaderException(node.leaderId));
      return;
    }
    if (!committedInCurrentTerm()) {
      awaitingLeaderCommit.add(future);
      return;
    }
    start(future);
  }

  // Returns true once an entry of the leader's own term is committed.
  private boolean committedInCurrentTerm() {
    return node.log.hasTermAt(node.commitIndex)
        && node.log.termAt(node.commitIndex) == node.currentTerm;
  }

  // Records the read index and confirms leadership via a lease or a new heartbeat round.
  private void start(CompletableFuture<Long> future) {
    long readIndex = node.commitIndex;
    boolean lease = node.config.readMode() == RaftConfig.ReadMode.LEASE && leaseValid();
    if (node.config.clusterSize() == 1 || lease) {
      waitForApply(readIndex, future);
      return;
    }
    round++;
    awaitingRound.add(new PendingRead(readIndex, round, future));
    node.replication.broadcastAppendEntries();
  }

  // Returns true if a majority acknowledged a heartbeat sent within the lease window.
  private boolean leaseValid() {
    long[] sent = new long[node.progress.size()];
    int i = 0;
    for (FollowerProgress p : node.progress.values()) {
      sent[i++] = p.lastAckSentMillis;
    }
    Arrays.sort(sent);
    int needed = node.config.quorum() - 1;
    long majorityAck = sent[sent.length - needed];
    long leaseMillis = (long) (node.config.electionTimeoutMinMillis() * LEASE_FRACTION);
    return node.loop.nowMillis() < majorityAck + leaseMillis;
  }

  // Returns the current round number; requests sent now carry it.
  long currentRound() {
    return round;
  }

  // Returns true if reads are waiting for a round newer than this follower has confirmed.
  boolean needsRound(FollowerProgress p) {
    return !awaitingRound.isEmpty() && p.ackedReadRound < round;
  }

  // Records that a follower answered a request sent in the given round (in the current term) and
  // confirms every read whose round now has a majority.
  void onAck(FollowerProgress peer, long sentRound) {
    peer.ackedReadRound = Math.max(peer.ackedReadRound, sentRound);
    Iterator<PendingRead> it = awaitingRound.iterator();
    while (it.hasNext()) {
      PendingRead r = it.next();
      int acks = 1;
      for (FollowerProgress p : node.progress.values()) {
        if (p.ackedReadRound >= r.round()) {
          acks++;
        }
      }
      if (acks >= node.config.quorum()) {
        it.remove();
        waitForApply(r.readIndex(), r.future());
      }
    }
  }

  // Starts reads that were waiting for the leader's first commit in its term.
  void onCommitAdvanced() {
    if (node.role == Role.LEADER && !awaitingLeaderCommit.isEmpty() && committedInCurrentTerm()) {
      List<CompletableFuture<Long>> ready = new ArrayList<>(awaitingLeaderCommit);
      awaitingLeaderCommit.clear();
      ready.forEach(this::start);
    }
  }

  // Completes confirmed reads whose read index is now applied.
  void onApplied(long lastApplied) {
    while (!awaitingApply.isEmpty() && awaitingApply.firstKey() <= lastApplied) {
      Map.Entry<Long, List<CompletableFuture<Long>>> e = awaitingApply.pollFirstEntry();
      e.getValue().forEach(f -> f.complete(e.getKey()));
    }
  }

  // Completes now if the state machine is caught up, otherwise waits for the apply loop.
  private void waitForApply(long readIndex, CompletableFuture<Long> future) {
    if (node.lastApplied >= readIndex) {
      future.complete(readIndex);
    } else {
      awaitingApply.computeIfAbsent(readIndex, k -> new ArrayList<>()).add(future);
    }
  }

  // Fails every waiting read (leadership lost or node stopped).
  void failAll(RuntimeException reason) {
    awaitingLeaderCommit.forEach(f -> f.completeExceptionally(reason));
    awaitingLeaderCommit.clear();
    awaitingRound.forEach(r -> r.future().completeExceptionally(reason));
    awaitingRound.clear();
    awaitingApply.values().forEach(l -> l.forEach(f -> f.completeExceptionally(reason)));
    awaitingApply.clear();
  }
}
