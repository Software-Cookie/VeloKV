package io.velokv.server.api;

// Errors that tell a client to send its request somewhere else. They carry the hints a smart
// client needs to retry without asking around.
public abstract sealed class RoutingException extends RuntimeException
    permits RoutingException.NotLeader, RoutingException.WrongShard, RoutingException.NoLeader {

  private final int shardId;

  // Creates the exception for the given shard.
  RoutingException(String message, int shardId) {
    super(message, null, false, false);
    this.shardId = shardId;
  }

  // Returns the shard the request belongs to.
  public int shardId() {
    return shardId;
  }

  // This node is not the shard's leader; leaderAddress is a hint (null if unknown).
  public static final class NotLeader extends RoutingException {
    private final String leaderAddress;

    // Creates a redirect to the given leader address.
    public NotLeader(int shardId, String leaderAddress) {
      super("not the leader of shard " + shardId, shardId);
      this.leaderAddress = leaderAddress;
    }

    // Returns the address of the leader this node knows about, or null.
    public String leaderAddress() {
      return leaderAddress;
    }
  }

  // The request named a shard that does not own the key.
  public static final class WrongShard extends RoutingException {
    // Creates the error pointing at the shard that owns the key.
    public WrongShard(int correctShard) {
      super("key belongs to shard " + correctShard, correctShard);
    }
  }

  // The shard currently has no leader (election in progress or no majority).
  public static final class NoLeader extends RoutingException {
    // Creates the error for the given shard.
    public NoLeader(int shardId) {
      super("shard " + shardId + " has no leader right now", shardId);
    }
  }
}
