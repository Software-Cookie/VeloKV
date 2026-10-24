package io.velokv.server.standalone;

import io.velokv.proto.ClusterConfigResponse;
import io.velokv.proto.ClusterStatusResponse;
import io.velokv.proto.NodeInfo;
import io.velokv.proto.ShardStatus;
import io.velokv.server.api.KvBackend;
import io.velokv.server.metrics.VeloKvMetrics;
import io.velokv.storage.engine.KeyValue;
import io.velokv.storage.engine.LsmEngine;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

// Development mode: one node, one LSM engine, no replication. Durability comes from the engine's
// WAL. Useful for trying the API and for storage benchmarks; clusters use the Raft backend.
public final class StandaloneBackend implements KvBackend {

  private final LsmEngine engine;
  private final String nodeId;
  private final String address;
  private final long startedAt = System.currentTimeMillis();

  // Wraps an open engine.
  public StandaloneBackend(LsmEngine engine, String nodeId, String address) {
    this.engine = engine;
    this.nodeId = nodeId;
    this.address = address;
  }

  // Writes the value straight into the engine.
  @Override
  public CompletableFuture<Void> put(WriteId id, byte[] key, byte[] value) {
    return run(() -> engine.put(key, value));
  }

  // Deletes the key from the engine.
  @Override
  public CompletableFuture<Void> delete(WriteId id, byte[] key) {
    return run(() -> engine.delete(key));
  }

  // Reads the key from the engine.
  @Override
  public CompletableFuture<Optional<byte[]>> get(int shardHint, byte[] key) {
    return supply(() -> engine.get(key));
  }

  // Scans one key range of the engine.
  @Override
  public CompletableFuture<List<KeyValue>> scan(int shardId, byte[] start, byte[] end, int limit) {
    return supply(() -> engine.scan(start, end, limit));
  }

  // Runs compare-and-set on the engine.
  @Override
  public CompletableFuture<Boolean> cas(WriteId id, byte[] key, byte[] expected, byte[] newValue) {
    return supply(() -> engine.compareAndSet(key, expected, newValue));
  }

  // Reports a single standalone shard.
  @Override
  public ClusterStatusResponse status() {
    return ClusterStatusResponse.newBuilder()
        .setNodeId(nodeId)
        .setAddress(address)
        .setUptimeMillis(System.currentTimeMillis() - startedAt)
        .addShards(
            ShardStatus.newBuilder()
                .setShardId(0)
                .setRole("STANDALONE")
                .setLeaderId(nodeId)
                .setSstableCount(engine.tableCount()))
        .build();
  }

  // Reports one node and one shard for smart clients.
  @Override
  public ClusterConfigResponse config() {
    return ClusterConfigResponse.newBuilder()
        .setShardCount(1)
        .setVirtualNodes(1)
        .addNodes(NodeInfo.newBuilder().setNodeId(nodeId).setAddress(address))
        .putLeaders(0, nodeId)
        .build();
  }

  // Registers the engine's storage gauges as shard 0.
  @Override
  public void bindMetrics(VeloKvMetrics metrics) {
    metrics.bindStorage(0, engine::stats);
  }

  // A standalone node is healthy while it runs.
  @Override
  public boolean healthy() {
    return true;
  }

  // Closes the engine.
  @Override
  public void close() {
    engine.close();
  }

  // Runs a blocking engine call and returns a completed (or failed) future.
  private static CompletableFuture<Void> run(Runnable r) {
    return supply(
        () -> {
          r.run();
          return null;
        });
  }

  // Calls the supplier and wraps its result or exception in a future.
  private static <T> CompletableFuture<T> supply(java.util.function.Supplier<T> s) {
    try {
      return CompletableFuture.completedFuture(s.get());
    } catch (RuntimeException e) {
      return CompletableFuture.failedFuture(e);
    }
  }
}
