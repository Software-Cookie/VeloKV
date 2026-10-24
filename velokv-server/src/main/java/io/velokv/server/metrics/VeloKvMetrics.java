package io.velokv.server.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.distribution.HistogramSnapshot;
import io.micrometer.core.instrument.distribution.ValueAtPercentile;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.velokv.proto.NodeMetrics;
import io.velokv.raft.RaftStatus;
import io.velokv.server.api.KvServiceImpl;
import io.velokv.storage.engine.EngineStats;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

// All metrics of one node, exported in Prometheus text format.
//
//   velokv_request_seconds{op}      latency histogram per operation (put, get, delete, scan, cas)
//   velokv_requests_errors_total     failed requests
//   raft_term{shard}                 current Raft term of each shard on this node
//   raft_is_leader{shard}            1 if this node leads the shard
//   raft_commit_index / raft_last_applied / raft_commit_lag{shard}
//   flush_count / compaction_count / compaction_bytes{shard}   LSM background work
//   sstable_count / sstable_bytes / block_cache_hit_rate{shard}
public final class VeloKvMetrics implements KvServiceImpl.RequestObserver {

  private final PrometheusMeterRegistry registry =
      new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
  private final Map<String, Timer> timers = new ConcurrentHashMap<>();
  private final Timer all;
  private final Counter errors;
  private final Counter reads;
  private final Counter writes;

  // Creates the registry with a node tag on every meter.
  public VeloKvMetrics(String nodeId) {
    registry.config().commonTags("node", nodeId);
    all =
        Timer.builder("velokv.requests.all")
            .description("latency of every request on this node")
            .publishPercentiles(0.5, 0.99)
            .distributionStatisticExpiry(Duration.ofSeconds(30))
            .register(registry);
    errors = Counter.builder("velokv.requests.errors").register(registry);
    reads = Counter.builder("velokv.requests.reads").register(registry);
    writes = Counter.builder("velokv.requests.writes").register(registry);
  }

  // Records one finished request (called by the gRPC service).
  @Override
  public void onRequest(String operation, long nanos, boolean success) {
    timers.computeIfAbsent(operation, this::opTimer).record(nanos, TimeUnit.NANOSECONDS);
    all.record(nanos, TimeUnit.NANOSECONDS);
    if (!success) {
      errors.increment();
    }
    if (operation.equals("get") || operation.equals("scan")) {
      reads.increment();
    } else {
      writes.increment();
    }
  }

  // Returns a timer with a Prometheus histogram for one operation type such as put or get.
  Timer opTimer(String operation) {
    return Timer.builder("velokv.request")
        .tag("op", operation)
        .publishPercentileHistogram()
        .minimumExpectedValue(Duration.ofNanos(50_000))
        .maximumExpectedValue(Duration.ofSeconds(10))
        .register(registry);
  }

  // Registers Raft gauges (term, leadership, commit index, applied index, lag) for one shard.
  public void bindRaft(int shard, Supplier<RaftStatus> status) {
    Tags tags = Tags.of("shard", Integer.toString(shard));
    Gauge.builder("raft.term", () -> status.get().term()).tags(tags).register(registry);
    Gauge.builder("raft.is.leader", () -> status.get().role().name().equals("LEADER") ? 1 : 0)
        .tags(tags)
        .register(registry);
    Gauge.builder("raft.commit.index", () -> status.get().commitIndex())
        .tags(tags)
        .register(registry);
    Gauge.builder("raft.last.applied", () -> status.get().lastApplied())
        .tags(tags)
        .register(registry);
    Gauge.builder(
            "raft.commit.lag",
            () -> {
              RaftStatus s = status.get();
              return Math.max(0, s.commitIndex() - s.lastApplied());
            })
        .tags(tags)
        .register(registry);
    Gauge.builder("raft.snapshot.index", () -> status.get().snapshotIndex())
        .tags(tags)
        .register(registry);
  }

  // Registers storage gauges (flushes, compactions, tables, cache) for one shard's engine.
  public void bindStorage(int shard, Supplier<EngineStats> stats) {
    Tags tags = Tags.of("shard", Integer.toString(shard));
    Gauge.builder("flush.count", () -> stats.get().flushCount()).tags(tags).register(registry);
    Gauge.builder("compaction.count", () -> stats.get().compactionCount())
        .tags(tags)
        .register(registry);
    Gauge.builder("compaction.bytes", () -> stats.get().compactionBytesWritten())
        .tags(tags)
        .register(registry);
    Gauge.builder("sstable.count", () -> stats.get().tableCount()).tags(tags).register(registry);
    Gauge.builder("sstable.bytes", () -> stats.get().sstBytes()).tags(tags).register(registry);
    Gauge.builder("block.cache.hit.rate", () -> stats.get().blockCacheHitRate())
        .tags(tags)
        .register(registry);
  }

  // Returns node-level counters and latency percentiles for the admin API and dashboard.
  public NodeMetrics snapshot() {
    HistogramSnapshot s = all.takeSnapshot();
    double p50 = 0;
    double p99 = 0;
    for (ValueAtPercentile v : s.percentileValues()) {
      if (v.percentile() == 0.5) {
        p50 = v.value(TimeUnit.MILLISECONDS);
      } else if (v.percentile() == 0.99) {
        p99 = v.value(TimeUnit.MILLISECONDS);
      }
    }
    return NodeMetrics.newBuilder()
        .setOpsTotal(all.count())
        .setReadsTotal((long) reads.count())
        .setWritesTotal((long) writes.count())
        .setErrorsTotal((long) errors.count())
        .setP50LatencyMs(p50)
        .setP99LatencyMs(p99)
        .build();
  }

  // Returns every meter in Prometheus text format.
  public String scrape() {
    return registry.scrape();
  }
}
