package io.velokv.server.api;

import io.velokv.proto.ClusterConfigResponse;
import io.velokv.proto.ClusterStatusResponse;
import io.velokv.server.metrics.VeloKvMetrics;
import io.velokv.storage.engine.KeyValue;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

// What the gRPC layer needs from the node. Two implementations exist: a standalone backend that
// talks to one LSM engine directly, and the sharded Raft backend used in clusters.
public interface KvBackend extends AutoCloseable {

  // Identifies one client write for de-duplication of retries; shardHint is -1 if unknown.
  record WriteId(String clientId, long sequence, int shardHint) {}

  // Stores a value.
  CompletableFuture<Void> put(WriteId id, byte[] key, byte[] value);

  // Deletes a key.
  CompletableFuture<Void> delete(WriteId id, byte[] key);

  // Reads a key with linearizable semantics.
  CompletableFuture<Optional<byte[]>> get(int shardHint, byte[] key);

  // Returns up to limit live entries of one shard in [start, end).
  CompletableFuture<List<KeyValue>> scan(int shardId, byte[] start, byte[] end, int limit);

  // Compare-and-set; expected == null means the key must be absent, newValue == null deletes.
  CompletableFuture<Boolean> cas(WriteId id, byte[] key, byte[] expected, byte[] newValue);

  // Returns live status of every shard on this node.
  ClusterStatusResponse status();

  // Returns routing information for smart clients.
  ClusterConfigResponse config();

  // Registers this backend's Raft and storage gauges.
  void bindMetrics(VeloKvMetrics metrics);

  // Returns true when storage is open and every shard knows its leader.
  boolean healthy();

  // Releases storage and stops background work.
  @Override
  void close();
}
