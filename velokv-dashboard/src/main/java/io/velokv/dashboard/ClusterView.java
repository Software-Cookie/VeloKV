package io.velokv.dashboard;

import java.util.List;

// Everything the dashboard page shows, serialized to JSON for the browser.
public record ClusterView(
    long updatedAtMillis,
    List<NodeView> nodes,
    List<ShardView> shards,
    double opsPerSecond,
    double p99Millis,
    List<Double> opsHistory,
    List<Double> p99History) {

  // One node: reachability, uptime and request metrics.
  public record NodeView(
      String nodeId,
      String address,
      boolean up,
      long uptimeSeconds,
      long opsTotal,
      double opsPerSecond,
      double p50Millis,
      double p99Millis,
      long errorsTotal) {}

  // One shard as reported by its leader (or by any node if no leader is known).
  public record ShardView(
      int shardId,
      String leader,
      long term,
      long commitIndex,
      long lastApplied,
      long sstables,
      List<ReplicaView> replicas) {}

  // One replica of a shard on one node.
  public record ReplicaView(
      String nodeId, String role, long term, long commitIndex, long lastApplied) {}
}
