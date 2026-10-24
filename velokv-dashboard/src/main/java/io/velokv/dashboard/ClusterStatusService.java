package io.velokv.dashboard;

import io.velokv.client.VeloKvClient;
import io.velokv.dashboard.ClusterView.NodeView;
import io.velokv.dashboard.ClusterView.ReplicaView;
import io.velokv.dashboard.ClusterView.ShardView;
import io.velokv.proto.ClusterStatusResponse;
import io.velokv.proto.ShardStatus;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

// Polls ClusterStatus on every configured node once per second, combines the answers into one
// ClusterView, derives ops/sec from the change in each node's request counter, and keeps five
// minutes of history for the charts.
@Service
public class ClusterStatusService {

  static final int HISTORY_POINTS = 300;

  private final List<String> addresses;
  private final VeloKvClient client;
  private final Map<String, long[]> lastCounters = new HashMap<>();
  private final Deque<Double> opsHistory = new ArrayDeque<>();
  private final Deque<Double> p99History = new ArrayDeque<>();
  private final List<Consumer<ClusterView>> listeners = new CopyOnWriteArrayList<>();
  private volatile ClusterView current =
      new ClusterView(0, List.of(), List.of(), 0, 0, List.of(), List.of());

  // Creates the service for the comma-separated node addresses in velokv.servers.
  public ClusterStatusService(@Value("${velokv.servers}") String servers) {
    this.addresses = new ArrayList<>();
    for (String s : servers.split(",")) {
      if (!s.isBlank()) {
        addresses.add(s.trim());
      }
    }
    this.client = VeloKvClient.connect(servers, Duration.ofMillis(800));
  }

  // Calls ClusterStatus on every node on a fixed schedule and publishes the combined view.
  @Scheduled(fixedDelayString = "${velokv.poll-millis:1000}")
  public void poll() {
    long now = System.currentTimeMillis();
    Map<String, ClusterStatusResponse> answers = new TreeMap<>();
    List<NodeView> nodes = new ArrayList<>();
    for (String address : addresses) {
      try {
        ClusterStatusResponse s = client.status(address);
        answers.put(s.getNodeId(), s);
        nodes.add(nodeView(address, s, now));
      } catch (RuntimeException e) {
        nodes.add(new NodeView("?", address, false, 0, 0, 0, 0, 0, 0));
      }
    }
    double ops = nodes.stream().mapToDouble(NodeView::opsPerSecond).sum();
    double p99 = nodes.stream().mapToDouble(NodeView::p99Millis).max().orElse(0);
    push(opsHistory, ops);
    push(p99History, p99);
    current =
        new ClusterView(
            now,
            nodes,
            shards(answers),
            ops,
            p99,
            List.copyOf(opsHistory),
            List.copyOf(p99History));
    listeners.forEach(l -> l.accept(current));
  }

  // Builds the view of one node and its ops/sec since the previous poll.
  private NodeView nodeView(String address, ClusterStatusResponse s, long now) {
    long ops = s.getMetrics().getOpsTotal();
    long[] last = lastCounters.put(address, new long[] {ops, now});
    double rate = opsPerSecond(last, ops, now);
    return new NodeView(
        s.getNodeId(),
        address,
        true,
        s.getUptimeMillis() / 1000,
        ops,
        rate,
        s.getMetrics().getP50LatencyMs(),
        s.getMetrics().getP99LatencyMs(),
        s.getMetrics().getErrorsTotal());
  }

  // Returns the request rate between two polls; 0 for the first poll or after a counter reset.
  static double opsPerSecond(long[] previous, long ops, long now) {
    if (previous == null || now <= previous[1] || ops < previous[0]) {
      return 0;
    }
    return (ops - previous[0]) * 1000.0 / (now - previous[1]);
  }

  // Merges every node's shard reports into one row per shard with a column per replica.
  static List<ShardView> shards(Map<String, ClusterStatusResponse> answers) {
    Map<Integer, List<ReplicaView>> replicas = new TreeMap<>();
    Map<Integer, ShardStatus> best = new HashMap<>();
    for (ClusterStatusResponse node : answers.values()) {
      for (ShardStatus s : node.getShardsList()) {
        replicas
            .computeIfAbsent(s.getShardId(), k -> new ArrayList<>())
            .add(
                new ReplicaView(
                    node.getNodeId(),
                    s.getRole(),
                    s.getTerm(),
                    s.getCommitIndex(),
                    s.getLastApplied()));
        ShardStatus prev = best.get(s.getShardId());
        boolean leader = s.getRole().equals("LEADER") || s.getRole().equals("STANDALONE");
        if (prev == null || leader) {
          best.put(s.getShardId(), s);
        }
      }
    }
    List<ShardView> out = new ArrayList<>();
    replicas.forEach(
        (id, list) -> {
          ShardStatus s = best.get(id);
          out.add(
              new ShardView(
                  id,
                  s.getLeaderId().isEmpty() ? "-" : s.getLeaderId(),
                  s.getTerm(),
                  s.getCommitIndex(),
                  s.getLastApplied(),
                  s.getSstableCount(),
                  list));
        });
    return out;
  }

  // Appends a point and keeps at most HISTORY_POINTS.
  private static void push(Deque<Double> history, double value) {
    history.addLast(value);
    while (history.size() > HISTORY_POINTS) {
      history.removeFirst();
    }
  }

  // Returns the most recent combined cluster view.
  public ClusterView current() {
    return current;
  }

  // Registers a callback that receives every new view.
  public void subscribe(Consumer<ClusterView> listener) {
    listeners.add(listener);
  }

  // Removes a callback.
  public void unsubscribe(Consumer<ClusterView> listener) {
    listeners.remove(listener);
  }

  // Closes the gRPC client on shutdown.
  @PreDestroy
  public void close() {
    client.close();
  }
}
