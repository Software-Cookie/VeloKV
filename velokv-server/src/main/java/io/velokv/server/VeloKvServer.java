package io.velokv.server;

import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.velokv.server.api.AdminServiceImpl;
import io.velokv.server.api.DeadlineInterceptor;
import io.velokv.server.api.KvBackend;
import io.velokv.server.api.KvServiceImpl;
import io.velokv.server.cluster.RaftBackend;
import io.velokv.server.config.NodeConfig;
import io.velokv.server.metrics.MetricsHttpServer;
import io.velokv.server.metrics.VeloKvMetrics;
import io.velokv.server.standalone.StandaloneBackend;
import io.velokv.server.transport.RaftServiceImpl;
import io.velokv.server.transport.TargetNodeInterceptor;
import io.velokv.storage.engine.EngineOptions;
import io.velokv.storage.engine.LsmEngine;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// Main class of a VeloKV node: reads config, opens storage, starts the gRPC server and shuts
// everything down gracefully on SIGTERM / Ctrl+C.
//
// gRPC handlers run on virtual threads: a handler that blocks (waiting for Raft commit, a disk
// read) parks cheaply instead of pinning a platform thread, so thousands of in-flight requests
// need no thread-pool tuning.
public final class VeloKvServer implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(VeloKvServer.class);

  // Default deadline for calls that arrive without one.
  static final long DEFAULT_DEADLINE_MILLIS = 10_000;

  private final NodeConfig config;
  private final KvBackend backend;
  private final Server grpc;
  private final ExecutorService handlers;
  private final ScheduledExecutorService scheduler;
  private final MetricsHttpServer metricsServer;

  private VeloKvServer(
      NodeConfig config,
      KvBackend backend,
      Server grpc,
      ExecutorService handlers,
      ScheduledExecutorService scheduler,
      MetricsHttpServer metricsServer) {
    this.config = config;
    this.backend = backend;
    this.grpc = grpc;
    this.handlers = handlers;
    this.scheduler = scheduler;
    this.metricsServer = metricsServer;
  }

  // Reads config, starts the server, registers a shutdown hook, and blocks until termination.
  public static void main(String[] args) {
    // Peers are found by host name; keep DNS answers short-lived so a moved node is found again.
    java.security.Security.setProperty("networkaddress.cache.ttl", "5");
    NodeConfig config = NodeConfig.load(parseConfigPath(args));
    VeloKvServer server = start(config);
    Runtime.getRuntime()
        .addShutdownHook(
            Thread.ofPlatform()
                .name("shutdown")
                .unstarted(() -> server.shutdownGracefully(Duration.ofSeconds(10))));
    server.blockUntilShutdown();
  }

  // Returns the path given with --config, or null when the flag is absent.
  static Path parseConfigPath(String[] args) {
    for (int i = 0; i < args.length; i++) {
      if (args[i].equals("--config") && i + 1 < args.length) {
        return Path.of(args[i + 1]);
      }
      if (args[i].startsWith("--config=")) {
        return Path.of(args[i].substring("--config=".length()));
      }
    }
    return null;
  }

  // Opens storage, builds the gRPC server with all services, and starts listening.
  public static VeloKvServer start(NodeConfig config) {
    ScheduledExecutorService scheduler =
        Executors.newScheduledThreadPool(
            2, r -> Thread.ofPlatform().daemon().name("server-timer").unstarted(r));
    ExecutorService handlers = Executors.newVirtualThreadPerTaskExecutor();
    RaftBackend raft = config.standalone() ? null : RaftBackend.open(config, handlers);
    KvBackend backend = raft != null ? raft : createStandaloneBackend(config);
    VeloKvMetrics metrics = new VeloKvMetrics(config.nodeId());
    backend.bindMetrics(metrics);
    DeadlineInterceptor deadlines = new DeadlineInterceptor(DEFAULT_DEADLINE_MILLIS, scheduler);
    NettyServerBuilder builder =
        NettyServerBuilder.forPort(config.grpcPort())
            .executor(handlers)
            .maxInboundMessageSize(16 * 1024 * 1024)
            .addService(
                ServerInterceptors.intercept(new KvServiceImpl(backend, metrics), deadlines))
            .addService(
                ServerInterceptors.intercept(
                    new AdminServiceImpl(backend, metrics::snapshot), deadlines));
    if (raft != null) {
      builder.addService(
          ServerInterceptors.intercept(
              new RaftServiceImpl(raft::groupNode), new TargetNodeInterceptor(config.nodeId())));
    }
    Server grpc = builder.build();
    try {
      grpc.start();
    } catch (IOException e) {
      backend.close();
      throw new UncheckedIOException("cannot bind gRPC port " + config.grpcPort(), e);
    }
    if (raft != null) {
      raft.start();
    }
    MetricsHttpServer metricsServer =
        MetricsHttpServer.start(config.metricsPort(), metrics, backend::healthy);
    LOG.info(
        "VeloKV node {} listening on port {} ({} mode), metrics on port {}",
        config.nodeId(),
        grpc.getPort(),
        raft == null ? "standalone" : "raft",
        metricsServer.port());
    return new VeloKvServer(config, backend, grpc, handlers, scheduler, metricsServer);
  }

  // Creates the single-engine development backend (standalone=true).
  static KvBackend createStandaloneBackend(NodeConfig config) {
    EngineOptions options =
        EngineOptions.builder(config.dataDir().resolve("standalone"))
            .memTableBytes(config.memTableBytes())
            .build();
    return new StandaloneBackend(
        LsmEngine.open(options), config.nodeId(), config.advertiseAddress());
  }

  // Returns the port the server is bound to (useful when the config asked for port 0).
  public int port() {
    return grpc.getPort();
  }

  // Returns the port of the metrics HTTP server.
  public int metricsPort() {
    return metricsServer.port();
  }

  // Returns the configuration this node runs with.
  public NodeConfig config() {
    return config;
  }

  // Stops accepting new calls, waits for in-flight calls up to the timeout, then closes storage.
  public void shutdownGracefully(Duration timeout) {
    if (grpc.isTerminated()) {
      return;
    }
    LOG.info("shutting down node {}", config.nodeId());
    grpc.shutdown();
    try {
      if (!grpc.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
        LOG.warn("in-flight calls did not finish in {}; cancelling them", timeout);
        grpc.shutdownNow();
        grpc.awaitTermination(1, TimeUnit.SECONDS);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      grpc.shutdownNow();
    }
    metricsServer.close();
    backend.close();
    handlers.shutdown();
    scheduler.shutdownNow();
  }

  // Blocks the calling thread until the server terminates.
  public void blockUntilShutdown() {
    try {
      grpc.awaitTermination();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  // Shuts down with a five-second grace period.
  @Override
  public void close() {
    shutdownGracefully(Duration.ofSeconds(5));
  }
}
