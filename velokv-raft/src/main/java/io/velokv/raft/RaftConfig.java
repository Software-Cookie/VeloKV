package io.velokv.raft;

import java.util.List;

// Settings for one Raft group member.
//
//   electionTimeoutMin/Max - a follower that hears nothing from a leader for a random time in
//                            this range starts an election (randomization avoids split votes)
//   heartbeatMillis        - how often a leader sends AppendEntries, empty or not
//   maxEntriesPerAppend / maxBytesPerAppend - batching limits for one AppendEntries RPC
//   snapshotThreshold      - take a snapshot once this many entries were applied since the last
//   preVote                - ask "would you vote for me?" before bumping the term (thesis 9.6)
//   readMode               - READ_INDEX (always safe) or LEASE (faster, assumes bounded drift)
public record RaftConfig(
    String nodeId,
    int groupId,
    List<String> peers,
    int electionTimeoutMinMillis,
    int electionTimeoutMaxMillis,
    int heartbeatMillis,
    int maxEntriesPerAppend,
    long maxBytesPerAppend,
    long snapshotThreshold,
    boolean preVote,
    ReadMode readMode) {

  // How linearizable reads are served.
  public enum ReadMode {
    READ_INDEX,
    LEASE
  }

  public RaftConfig {
    peers = List.copyOf(peers);
    if (peers.contains(nodeId)) {
      throw new IllegalArgumentException("peers must not include the node itself");
    }
    if (heartbeatMillis <= 0 || electionTimeoutMinMillis <= heartbeatMillis) {
      throw new IllegalArgumentException("need 0 < heartbeat < election timeout min");
    }
    if (electionTimeoutMaxMillis <= electionTimeoutMinMillis) {
      throw new IllegalArgumentException("election timeout max must exceed min");
    }
    if (readMode == ReadMode.LEASE && !preVote) {
      throw new IllegalArgumentException("lease reads require pre-vote (see ADR-004)");
    }
  }

  // Returns the paper's defaults: 150-300 ms elections, 50 ms heartbeats, ReadIndex reads.
  public static RaftConfig defaults(String nodeId, int groupId, List<String> peers) {
    return new RaftConfig(
        nodeId,
        groupId,
        peers,
        150,
        300,
        50,
        512,
        4L * 1024 * 1024,
        10_000,
        true,
        ReadMode.READ_INDEX);
  }

  // Returns a copy with a different snapshot threshold.
  public RaftConfig withSnapshotThreshold(long entries) {
    return new RaftConfig(
        nodeId,
        groupId,
        peers,
        electionTimeoutMinMillis,
        electionTimeoutMaxMillis,
        heartbeatMillis,
        maxEntriesPerAppend,
        maxBytesPerAppend,
        entries,
        preVote,
        readMode);
  }

  // Returns a copy with a different read mode.
  public RaftConfig withReadMode(ReadMode mode) {
    return new RaftConfig(
        nodeId,
        groupId,
        peers,
        electionTimeoutMinMillis,
        electionTimeoutMaxMillis,
        heartbeatMillis,
        maxEntriesPerAppend,
        maxBytesPerAppend,
        snapshotThreshold,
        preVote,
        mode);
  }

  // Returns a copy with different election and heartbeat timing.
  public RaftConfig withTimeouts(int minMillis, int maxMillis, int heartbeat) {
    return new RaftConfig(
        nodeId,
        groupId,
        peers,
        minMillis,
        maxMillis,
        heartbeat,
        maxEntriesPerAppend,
        maxBytesPerAppend,
        snapshotThreshold,
        preVote,
        readMode);
  }

  // Returns the number of voting members, including this node.
  public int clusterSize() {
    return peers.size() + 1;
  }

  // Returns how many members form a majority.
  public int quorum() {
    return clusterSize() / 2 + 1;
  }
}
