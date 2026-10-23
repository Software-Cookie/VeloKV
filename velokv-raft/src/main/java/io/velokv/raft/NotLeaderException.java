package io.velokv.raft;

// Thrown to a client when this node cannot serve the request because it is not the leader.
// leaderId is the node this member believes is leader, or null if it does not know.
public final class NotLeaderException extends RuntimeException {

  private final String leaderId;

  // Creates the exception with an optional leader hint.
  public NotLeaderException(String leaderId) {
    super(
        leaderId == null ? "not the leader; leader unknown" : "not the leader; try " + leaderId,
        null,
        false,
        false);
    this.leaderId = leaderId;
  }

  // Returns the id of the leader this node knows about, or null.
  public String leaderId() {
    return leaderId;
  }
}
