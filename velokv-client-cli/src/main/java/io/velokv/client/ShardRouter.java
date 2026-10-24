package io.velokv.client;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.velokv.proto.AdminServiceGrpc;
import io.velokv.proto.ClusterConfigRequest;
import io.velokv.proto.ClusterConfigResponse;
import io.velokv.proto.KvServiceGrpc;
import io.velokv.proto.NodeInfo;
import io.velokv.routing.ConsistentHashRing;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

// Smart-client routing (ADR-006). The client downloads the cluster layout once (shard count,
// virtual nodes, node addresses, leader hints), builds the same consistent-hash ring as the
// servers, and sends each request straight to the leader of the key's shard: no extra hop through
// a router or placement service.
//
// The cached view is corrected lazily:
//   NOT_LEADER (+ leader address)               -> remember the new leader and retry there
//   WRONG_SHARD                                 -> re-download the layout and retry
//   UNAVAILABLE / NO_LEADER / DEADLINE_EXCEEDED -> forget the leader, back off, try another node
// Writes keep their (clientId, sequence) across retries, so the server applies them once.
final class ShardRouter implements AutoCloseable {

  static final Metadata.Key<String> ERROR =
      Metadata.Key.of("velokv-error", Metadata.ASCII_STRING_MARSHALLER);
  static final Metadata.Key<String> LEADER =
      Metadata.Key.of("velokv-leader", Metadata.ASCII_STRING_MARSHALLER);
  static final int MAX_ATTEMPTS = 25;

  private final Set<String> knownAddresses = ConcurrentHashMap.newKeySet();
  private final Map<String, ManagedChannel> channels = new ConcurrentHashMap<>();
  private final Map<Integer, String> leaders = new ConcurrentHashMap<>();
  private final AtomicInteger roundRobin = new AtomicInteger();
  private final List<String> seeds;
  private final Duration timeout;
  private volatile ConsistentHashRing ring;
  private volatile int shardCount;

  // Creates a router that bootstraps from the given seed addresses.
  ShardRouter(List<String> seeds, Duration timeout) {
    if (seeds.isEmpty()) {
      throw new IllegalArgumentException("at least one server address is required");
    }
    this.seeds = List.copyOf(seeds);
    this.knownAddresses.addAll(seeds);
    this.timeout = timeout;
  }

  // Downloads the layout from the first reachable node and rebuilds the ring and leader cache.
  synchronized void refreshConfig() {
    StatusRuntimeException last = null;
    Set<String> candidates = new LinkedHashSet<>(seeds);
    candidates.addAll(knownAddresses);
    for (String address : candidates) {
      try {
        apply(
            AdminServiceGrpc.newBlockingStub(channel(address))
                .withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS)
                .clusterConfig(ClusterConfigRequest.getDefaultInstance()));
        return;
      } catch (StatusRuntimeException e) {
        last = e;
      }
    }
    throw last;
  }

  // Installs a downloaded layout.
  private void apply(ClusterConfigResponse cfg) {
    Map<String, String> addressOf = new ConcurrentHashMap<>();
    for (NodeInfo n : cfg.getNodesList()) {
      addressOf.put(n.getNodeId(), n.getAddress());
      knownAddresses.add(n.getAddress());
    }
    leaders.clear();
    cfg.getLeadersMap()
        .forEach(
            (shard, nodeId) -> {
              String addr = addressOf.get(nodeId);
              if (addr != null) {
                leaders.put(shard, addr);
              }
            });
    shardCount = cfg.getShardCount();
    ring = new ConsistentHashRing(cfg.getShardCount(), cfg.getVirtualNodes());
  }

  // Returns the shard that owns the key, loading the layout on first use.
  int shardFor(byte[] key) {
    if (ring == null) {
      refreshConfig();
    }
    return ring.shardFor(key);
  }

  // Returns the number of shards, loading the layout on first use.
  int shardCount() {
    if (ring == null) {
      refreshConfig();
    }
    return shardCount;
  }

  // Runs a call against the leader of the key's shard (or of fixedShard when key is null),
  // following redirects and retrying transient failures.
  <T> T call(
      byte[] key, int fixedShard, BiFunction<KvServiceGrpc.KvServiceBlockingStub, Integer, T> fn) {
    StatusRuntimeException last = null;
    for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
      int shard = key == null ? fixedShard : shardFor(key);
      String address = leaders.getOrDefault(shard, nextAddress());
      KvServiceGrpc.KvServiceBlockingStub stub =
          KvServiceGrpc.newBlockingStub(channel(address))
              .withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS);
      try {
        T result = fn.apply(stub, shard);
        leaders.put(shard, address);
        return result;
      } catch (StatusRuntimeException e) {
        last = e;
        if (!handle(e, shard, address, attempt)) {
          throw e;
        }
      }
    }
    throw last;
  }

  // Updates the cached view after a failure; returns false if the error is not retryable.
  private boolean handle(StatusRuntimeException e, int shard, String address, int attempt) {
    Metadata trailers = e.getTrailers();
    String kind = trailers == null ? null : trailers.get(ERROR);
    if ("NOT_LEADER".equals(kind)) {
      String leader = trailers.get(LEADER);
      if (address.equals(leader)) {
        // The node we reached says the leader lives at the address we just called: our channel
        // points at a stale IP for that host name. Rebuild it so the name is resolved again.
        resetChannel(address);
        backoff(attempt);
        return true;
      }
      if (leader != null) {
        knownAddresses.add(leader);
        leaders.put(shard, leader);
      } else {
        leaders.remove(shard);
        backoff(attempt);
      }
      return true;
    }
    if ("WRONG_SHARD".equals(kind)) {
      refreshConfig();
      return true;
    }
    Status.Code code = e.getStatus().getCode();
    if (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED) {
      leaders.remove(shard);
      backoff(attempt);
      return true;
    }
    return false;
  }

  // Sleeps a little longer after each failed attempt (20 ms growing to 500 ms).
  private static void backoff(int attempt) {
    try {
      Thread.sleep(Math.min(500, 20L * (attempt + 1)));
    } catch (InterruptedException ie) {
      Thread.currentThread().interrupt();
    }
  }

  // Picks the next known address in round-robin order.
  private String nextAddress() {
    List<String> all = new ArrayList<>(knownAddresses);
    return all.get(Math.floorMod(roundRobin.getAndIncrement(), all.size()));
  }

  // Returns (creating once) the channel to an address.
  ManagedChannel channel(String address) {
    return channels.computeIfAbsent(
        address,
        a ->
            NettyChannelBuilder.forTarget(a)
                .usePlaintext()
                .maxInboundMessageSize(16 * 1024 * 1024)
                .build());
  }

  // Drops the channel to an address so the next call resolves the host name again. Needed when a
  // node restarts with a new IP (e.g. a recreated container): gRPC may otherwise reconnect to the
  // cached old IP, which can now belong to a different node.
  void resetChannel(String address) {
    ManagedChannel old = channels.remove(address);
    if (old != null) {
      old.shutdownNow();
    }
  }

  // Returns the first seed address, used for node-specific admin calls.
  String firstSeed() {
    return seeds.get(0);
  }

  // Returns the addresses this router knows about.
  List<String> addresses() {
    return List.copyOf(knownAddresses);
  }

  // Closes every channel.
  @Override
  public void close() {
    for (ManagedChannel ch : channels.values()) {
      ch.shutdownNow();
    }
    for (ManagedChannel ch : channels.values()) {
      try {
        ch.awaitTermination(2, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }
}
