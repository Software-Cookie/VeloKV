package io.velokv.server.cluster;

import com.google.protobuf.ByteString;
import io.velokv.proto.CasOp;
import io.velokv.proto.ClusterConfigResponse;
import io.velokv.proto.ClusterStatusResponse;
import io.velokv.proto.DeleteOp;
import io.velokv.proto.KvCommand;
import io.velokv.proto.KvResult;
import io.velokv.proto.NodeInfo;
import io.velokv.proto.PeerStatus;
import io.velokv.proto.PutOp;
import io.velokv.proto.ShardStatus;
import io.velokv.raft.NotLeaderException;
import io.velokv.raft.RaftNode;
import io.velokv.raft.RaftStatus;
import io.velokv.routing.ConsistentHashRing;
import io.velokv.server.api.KvBackend;
import io.velokv.server.api.RoutingException;
import io.velokv.server.config.NodeConfig;
import io.velokv.server.metrics.VeloKvMetrics;
import io.velokv.server.transport.PeerChannels;
import io.velokv.storage.engine.KeyValue;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;

// KvBackend for clusters. The key space is split into shards by a consistent-hash ring; every
// node hosts one replica of every shard, each shard being its own Raft group with its own log,
// leader and LSM engine. Writes become Raft proposals in the owning group, reads wait for
// ReadIndex. Raft's NotLeaderException becomes a routing error carrying the leader's address, and
// a request that names the wrong shard is answered with WRONG_SHARD.
//
// Leaders of different shards are elected independently, so leadership (and write load) spreads
// over the nodes instead of piling onto one.
public final class RaftBackend implements KvBackend {

  private final NodeConfig config;
  private final PeerChannels channels;
  private final List<RaftGroup> groups;
  private final ConsistentHashRing ring;
  private final long startedAt = System.currentTimeMillis();

  private RaftBackend(NodeConfig config, PeerChannels channels, List<RaftGroup> groups) {
    this.config = config;
    this.channels = channels;
    this.groups = groups;
    this.ring = new ConsistentHashRing(groups.size(), config.virtualNodes());
  }

  // Opens one Raft group per shard; callbacks runs result handling off the Raft threads.
  public static RaftBackend open(NodeConfig config, Executor callbacks) {
    PeerChannels channels = new PeerChannels(config.peers());
    List<RaftGroup> groups = new ArrayList<>();
    for (int shard = 0; shard < config.shards(); shard++) {
      groups.add(RaftGroup.open(shard, config, channels, callbacks));
    }
    return new RaftBackend(config, channels, groups);
  }

  // Starts every Raft group (call after the gRPC server accepts Raft RPCs).
  public void start() {
    groups.forEach(RaftGroup::start);
  }

  // Returns the Raft node of a group, or null if this node does not host it.
  public RaftNode groupNode(int groupId) {
    return groupId >= 0 && groupId < groups.size() ? groups.get(groupId).node() : null;
  }

  // Returns the group that owns the key, or throws WRONG_SHARD if the client named another shard.
  RaftGroup groupFor(int shardHint, byte[] key) {
    int shard = ring.shardFor(key);
    if (shardHint >= 0 && shardHint != shard) {
      throw new RoutingException.WrongShard(shard);
    }
    return groups.get(shard);
  }

  // Returns the shard that owns the key.
  public int shardFor(byte[] key) {
    return ring.shardFor(key);
  }

  // Replicates a put through the owning group's Raft log.
  @Override
  public CompletableFuture<Void> put(WriteId id, byte[] key, byte[] value) {
    KvCommand cmd =
        header(id)
            .setPut(
                PutOp.newBuilder()
                    .setKey(ByteString.copyFrom(key))
                    .setValue(ByteString.copyFrom(value)))
            .build();
    RaftGroup g = groupFor(id.shardHint(), key);
    return translate(g, g.propose(cmd)).thenAccept(RaftBackend::checked);
  }

  // Replicates a delete through the owning group's Raft log.
  @Override
  public CompletableFuture<Void> delete(WriteId id, byte[] key) {
    KvCommand cmd =
        header(id).setDelete(DeleteOp.newBuilder().setKey(ByteString.copyFrom(key))).build();
    RaftGroup g = groupFor(id.shardHint(), key);
    return translate(g, g.propose(cmd)).thenAccept(RaftBackend::checked);
  }

  // Replicates a compare-and-set and returns whether it applied.
  @Override
  public CompletableFuture<Boolean> cas(WriteId id, byte[] key, byte[] expected, byte[] newValue) {
    CasOp.Builder op = CasOp.newBuilder().setKey(ByteString.copyFrom(key));
    if (expected == null) {
      op.setExpectAbsent(true);
    } else {
      op.setExpected(ByteString.copyFrom(expected));
    }
    if (newValue == null) {
      op.setDelete(true);
    } else {
      op.setNewValue(ByteString.copyFrom(newValue));
    }
    RaftGroup g = groupFor(id.shardHint(), key);
    return translate(g, g.propose(header(id).setCas(op).build()))
        .thenApply(r -> checked(r).getCasSucceeded());
  }

  // Reads a key linearizably from the owning group.
  @Override
  public CompletableFuture<Optional<byte[]>> get(int shardHint, byte[] key) {
    RaftGroup g = groupFor(shardHint, key);
    return translate(g, g.get(key));
  }

  // Scans one group linearizably.
  @Override
  public CompletableFuture<List<KeyValue>> scan(int shardId, byte[] start, byte[] end, int limit) {
    if (shardId < 0 && groups.size() > 1) {
      return CompletableFuture.failedFuture(
          new IllegalArgumentException("scan needs a shard id when there are several shards"));
    }
    int id = Math.max(0, shardId);
    if (id >= groups.size()) {
      return CompletableFuture.failedFuture(new IllegalArgumentException("no shard " + shardId));
    }
    RaftGroup g = groups.get(id);
    return translate(g, g.scan(start, end, limit));
  }

  // Starts a command builder carrying the client's id and sequence.
  private static KvCommand.Builder header(WriteId id) {
    return KvCommand.newBuilder().setClientId(id.clientId()).setSequence(id.sequence());
  }

  // Throws if the state machine reported an error, otherwise returns the result.
  private static KvResult checked(KvResult r) {
    if (!r.getError().isEmpty()) {
      throw new IllegalStateException(r.getError());
    }
    return r;
  }

  // Turns Raft's NotLeaderException into a routing error with the leader's address.
  private <T> CompletableFuture<T> translate(RaftGroup g, CompletableFuture<T> f) {
    return f.handle(
        (value, error) -> {
          if (error == null) {
            return value;
          }
          Throwable cause =
              error instanceof CompletionException && error.getCause() != null
                  ? error.getCause()
                  : error;
          if (cause instanceof NotLeaderException nl) {
            throw nl.leaderId() == null
                ? new RoutingException.NoLeader(g.id())
                : new RoutingException.NotLeader(g.id(), config.members().get(nl.leaderId()));
          }
          throw cause instanceof RuntimeException re ? re : new CompletionException(cause);
        });
  }

  // Reports Raft and storage status of every group.
  @Override
  public ClusterStatusResponse status() {
    ClusterStatusResponse.Builder b =
        ClusterStatusResponse.newBuilder()
            .setNodeId(config.nodeId())
            .setAddress(config.advertiseAddress())
            .setUptimeMillis(System.currentTimeMillis() - startedAt);
    for (RaftGroup g : groups) {
      RaftStatus s = g.node().status();
      ShardStatus.Builder sb =
          ShardStatus.newBuilder()
              .setShardId(g.id())
              .setRole(s.role().name())
              .setTerm(s.term())
              .setLeaderId(s.leaderId() == null ? "" : s.leaderId())
              .setCommitIndex(s.commitIndex())
              .setLastApplied(s.lastApplied())
              .setLastLogIndex(s.lastLogIndex())
              .setSnapshotIndex(s.snapshotIndex())
              .setSstableCount(g.stateMachine().engine().tableCount());
      for (Map.Entry<String, RaftStatus.Peer> p : s.peers().entrySet()) {
        sb.addPeers(
            PeerStatus.newBuilder()
                .setNodeId(p.getKey())
                .setMatchIndex(p.getValue().matchIndex())
                .setNextIndex(p.getValue().nextIndex())
                .setMillisSinceContact(p.getValue().millisSinceContact()));
      }
      b.addShards(sb);
    }
    return b.build();
  }

  // Reports shard count, virtual nodes, node addresses and known leaders.
  @Override
  public ClusterConfigResponse config() {
    ClusterConfigResponse.Builder b =
        ClusterConfigResponse.newBuilder()
            .setShardCount(groups.size())
            .setVirtualNodes(config.virtualNodes());
    config
        .members()
        .forEach((id, addr) -> b.addNodes(NodeInfo.newBuilder().setNodeId(id).setAddress(addr)));
    for (RaftGroup g : groups) {
      String leader = g.node().leaderId();
      if (leader != null) {
        b.putLeaders(g.id(), leader);
      }
    }
    return b.build();
  }

  // Registers Raft and storage gauges for every shard.
  @Override
  public void bindMetrics(VeloKvMetrics metrics) {
    for (RaftGroup g : groups) {
      metrics.bindRaft(g.id(), g.node()::status);
      metrics.bindStorage(g.id(), g::engineStats);
    }
  }

  // Healthy once every shard on this node knows who its leader is.
  @Override
  public boolean healthy() {
    return groups.stream().allMatch(g -> g.node().leaderId() != null);
  }

  // Closes every group and the peer channels.
  @Override
  public void close() {
    groups.forEach(RaftGroup::close);
    channels.close();
  }
}
