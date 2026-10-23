package io.velokv.raft;

import io.velokv.raft.log.LogEntry;
import io.velokv.raft.message.RaftMessages.AppendEntriesRequest;
import io.velokv.raft.message.RaftMessages.AppendEntriesResponse;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

// Log replication (Raft paper section 5.3) with fast backup and the Figure 8 commit rule.
//
// Leader: keeps one AppendEntries in flight per follower. On success it advances matchIndex and
// sends the next batch at once; on a mismatch it jumps nextIndex back a whole term using the
// follower's conflict hint instead of one entry per round trip.
// Follower: checks that its log holds prevLogIndex with prevLogTerm (the Log Matching property),
// deletes any conflicting suffix, appends the new entries, then advances its commitIndex.
final class ReplicationHandler {

  private final RaftNode node;

  // Creates the replication logic for a node.
  ReplicationHandler(RaftNode node) {
    this.node = node;
  }

  // Leader heartbeat: steps down if a majority has gone silent (check-quorum), otherwise sends
  // AppendEntries to every follower that has nothing in flight.
  void onHeartbeatTick() {
    long now = node.loop.nowMillis();
    int alive = 1;
    for (FollowerProgress p : node.progress.values()) {
      if (now - p.lastContactMillis <= node.config.electionTimeoutMaxMillis()) {
        alive++;
      }
    }
    if (alive < node.config.quorum()) {
      node.becomeFollower(node.currentTerm, null);
      return;
    }
    broadcastAppendEntries();
  }

  // Sends AppendEntries to every follower, with entries if they are behind, or empty otherwise.
  void broadcastAppendEntries() {
    for (String peer : node.config.peers()) {
      replicateTo(peer);
    }
  }

  // Builds and sends one AppendEntries request with prevLogIndex, prevLogTerm, a batch of
  // entries and the leader's commit index.
  void replicateTo(String peer) {
    FollowerProgress p = node.progress.get(peer);
    if (p == null || p.inFlight || node.role != Role.LEADER) {
      return;
    }
    if (p.nextIndex <= node.log.snapshotIndex()) {
      node.snapshots.sendSnapshot(peer, p);
      return;
    }
    long prevIndex = p.nextIndex - 1;
    List<LogEntry> entries =
        node.log.entriesFrom(
            p.nextIndex, node.config.maxEntriesPerAppend(), node.config.maxBytesPerAppend());
    AppendEntriesRequest req =
        new AppendEntriesRequest(
            node.currentTerm,
            node.config.nodeId(),
            prevIndex,
            node.log.termAt(prevIndex),
            entries,
            node.commitIndex);
    p.inFlight = true;
    Sent sent = new Sent(node.currentTerm, node.loop.nowMillis(), node.reads.currentRound());
    node.transport
        .appendEntries(peer, req)
        .whenComplete((resp, err) -> node.run(() -> onAppendResponse(peer, sent, req, resp, err)));
  }

  // What the leader remembers about a request it sent: term, send time and read round.
  private record Sent(long term, long atMillis, long readRound) {}

  // Leader side: on success updates progress and tries to advance the commit index; on failure
  // jumps nextIndex back using the conflict hint and retries immediately.
  private void onAppendResponse(
      String peer, Sent sent, AppendEntriesRequest req, AppendEntriesResponse resp, Throwable err) {
    FollowerProgress p = node.progress.get(peer);
    if (p != null && node.currentTerm == sent.term()) {
      p.inFlight = false;
    }
    if (err != null || node.stepDownIfHigherTerm(resp.term())) {
      return;
    }
    if (node.role != Role.LEADER || node.currentTerm != sent.term() || p == null) {
      return;
    }
    p.lastContactMillis = node.loop.nowMillis();
    p.lastAckSentMillis = Math.max(p.lastAckSentMillis, sent.atMillis());
    node.reads.onAck(p, sent.readRound());
    if (resp.success()) {
      p.onSuccess(resp.matchIndex());
      advanceCommitIndex();
    } else if (req.prevLogIndex() == p.nextIndex - 1) {
      p.onConflict(nextIndexAfterConflict(resp));
    }
    if (p.nextIndex <= node.log.lastIndex() || node.reads.needsRound(p)) {
      replicateTo(peer);
    }
  }

  // Fast backup: if the leader has entries of the follower's conflicting term, resume right after
  // its last one; otherwise skip the follower's whole conflicting term.
  private long nextIndexAfterConflict(AppendEntriesResponse resp) {
    if (resp.conflictTerm() == 0) {
      return resp.conflictIndex();
    }
    long last = node.log.lastIndexOfTerm(resp.conflictTerm());
    return last > 0 ? last + 1 : resp.conflictIndex();
  }

  // Figure 8 rule. The leader commits index N only if a majority stores N AND the entry at N is
  // from the current term. An entry from an older term may sit on a majority and still be
  // overwritten by a later leader (Figure 8, case c->d), so counting replicas is not enough for
  // it. Older entries become committed indirectly once a current-term entry after them commits;
  // that is why every new leader appends a no-op right away.
  //
  // Complexity: O(n log n) for n members (sort of match indexes).
  void advanceCommitIndex() {
    long[] matches = new long[node.config.clusterSize()];
    matches[0] = node.log.lastIndex();
    int i = 1;
    for (Map.Entry<String, FollowerProgress> e : node.progress.entrySet()) {
      matches[i++] = e.getValue().matchIndex;
    }
    Arrays.sort(matches);
    long majorityIndex = matches[matches.length - node.config.quorum()];
    if (majorityIndex > node.commitIndex
        && node.log.hasTermAt(majorityIndex)
        && node.log.termAt(majorityIndex) == node.currentTerm) {
      node.commitIndex = majorityIndex;
      node.onCommitAdvanced();
    }
  }

  // Follower side: rejects stale terms, checks the previous entry matches, removes conflicting
  // entries, appends new ones, and advances commitIndex.
  AppendEntriesResponse handleAppendEntries(AppendEntriesRequest req) {
    if (req.term() < node.currentTerm) {
      return new AppendEntriesResponse(node.currentTerm, false, 0, 0, 0);
    }
    if (req.term() > node.currentTerm || node.role != Role.FOLLOWER) {
      node.becomeFollower(req.term(), req.leaderId());
    } else {
      node.leaderId = req.leaderId();
      node.resetElectionTimer();
    }
    node.lastLeaderContactMillis = node.loop.nowMillis();
    if (node.snapshots.installing) {
      return new AppendEntriesResponse(node.currentTerm, false, 0, 0, node.log.lastIndex() + 1);
    }

    long prevIndex = req.prevLogIndex();
    List<LogEntry> entries = req.entries();
    if (prevIndex < node.log.snapshotIndex()) {
      // Entries up to the snapshot are committed and therefore identical; skip them.
      int skip = (int) Math.min(entries.size(), node.log.snapshotIndex() - prevIndex);
      entries = entries.subList(skip, entries.size());
      prevIndex = node.log.snapshotIndex();
    } else {
      if (prevIndex > node.log.lastIndex()) {
        return new AppendEntriesResponse(node.currentTerm, false, 0, 0, node.log.lastIndex() + 1);
      }
      long localTerm = node.log.termAt(prevIndex);
      if (localTerm != req.prevLogTerm()) {
        long conflictIndex = node.log.firstIndexOfTerm(prevIndex);
        return new AppendEntriesResponse(node.currentTerm, false, 0, localTerm, conflictIndex);
      }
    }
    appendNewEntries(entries);
    long lastNew = prevIndex + entries.size();
    if (req.leaderCommit() > node.commitIndex && lastNew > node.commitIndex) {
      node.commitIndex = Math.min(req.leaderCommit(), lastNew);
      node.onCommitAdvanced();
    }
    return new AppendEntriesResponse(node.currentTerm, true, lastNew, 0, 0);
  }

  // Appends entries the log does not have yet, truncating at the first conflicting term. A
  // committed entry can never conflict; seeing one means a safety bug, so it fails loudly.
  private void appendNewEntries(List<LogEntry> entries) {
    List<LogEntry> toAppend = new ArrayList<>();
    for (LogEntry e : entries) {
      if (!toAppend.isEmpty() || e.index() > node.log.lastIndex()) {
        toAppend.add(e);
      } else if (node.log.termAt(e.index()) != e.term()) {
        if (e.index() <= node.commitIndex) {
          throw new IllegalStateException("leader tried to overwrite committed entry " + e.index());
        }
        node.log.truncateFrom(e.index());
        toAppend.add(e);
      }
    }
    node.log.append(toAppend);
  }
}
