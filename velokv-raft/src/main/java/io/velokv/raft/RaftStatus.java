package io.velokv.raft;

import java.util.Map;

// A point-in-time view of a Raft member, for the admin API, dashboard and tests.
public record RaftStatus(
    String nodeId,
    int groupId,
    Role role,
    long term,
    String leaderId,
    long commitIndex,
    long lastApplied,
    long lastLogIndex,
    long snapshotIndex,
    Map<String, Peer> peers) {

  // Replication state of one follower as seen by the leader (empty on followers).
  public record Peer(long matchIndex, long nextIndex, long millisSinceContact) {}
}
