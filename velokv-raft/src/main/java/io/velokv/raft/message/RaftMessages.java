package io.velokv.raft.message;

import io.velokv.raft.log.LogEntry;
import java.util.List;

// The Raft RPC messages (Figure 2 of the paper, plus pre-vote and fast-backup fields). The raft
// module stays independent of protobuf; the server converts these records to and from gRPC.
public final class RaftMessages {

  private RaftMessages() {}

  // Candidate asks for a vote. preVote = true asks without anyone changing their term.
  public record RequestVoteRequest(
      long term, String candidateId, long lastLogIndex, long lastLogTerm, boolean preVote) {}

  // Answer to a vote request; term lets a stale candidate step down.
  public record RequestVoteResponse(long term, boolean voteGranted) {}

  // Leader replicates entries (or sends an empty heartbeat).
  public record AppendEntriesRequest(
      long term,
      String leaderId,
      long prevLogIndex,
      long prevLogTerm,
      List<LogEntry> entries,
      long leaderCommit) {

    public AppendEntriesRequest {
      entries = List.copyOf(entries);
    }
  }

  // Follower's answer. On failure, conflictTerm/conflictIndex enable fast backup: conflictTerm is
  // the follower's term at prevLogIndex (0 if its log is too short) and conflictIndex the first
  // index it has for that term (or its log length + 1).
  public record AppendEntriesResponse(
      long term, boolean success, long matchIndex, long conflictTerm, long conflictIndex) {}

  // One chunk of a snapshot.
  public record InstallSnapshotRequest(
      long term,
      String leaderId,
      long lastIncludedIndex,
      long lastIncludedTerm,
      long offset,
      byte[] data,
      boolean done) {}

  // Answer to a snapshot chunk.
  public record InstallSnapshotResponse(long term, boolean success) {}
}
