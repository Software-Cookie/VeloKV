package io.velokv.server.metrics;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.function.BooleanSupplier;

// Tiny HTTP server (JDK built-in) on the metrics port:
//   GET /metrics - Prometheus text format, scraped by Prometheus every few seconds
//   GET /health  - 200 when storage is open and every shard knows a leader, otherwise 503;
//                  used by Docker health checks and load balancers
public final class MetricsHttpServer implements AutoCloseable {

  private final HttpServer server;

  private MetricsHttpServer(HttpServer server) {
    this.server = server;
  }

  // Starts the HTTP server on the port with the metrics and health endpoints.
  public static MetricsHttpServer start(int port, VeloKvMetrics metrics, BooleanSupplier healthy) {
    try {
      HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
      server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
      server.createContext("/metrics", ex -> handleMetrics(ex, metrics));
      server.createContext("/health", ex -> handleHealth(ex, healthy));
      server.start();
      return new MetricsHttpServer(server);
    } catch (IOException e) {
      throw new UncheckedIOException("cannot bind metrics port " + port, e);
    }
  }

  // Writes the Prometheus text output for every registered meter.
  static void handleMetrics(HttpExchange ex, VeloKvMetrics metrics) throws IOException {
    respond(ex, 200, "text/plain; version=0.0.4; charset=utf-8", metrics.scrape());
  }

  // Replies 200 when the node is healthy, otherwise 503.
  static void handleHealth(HttpExchange ex, BooleanSupplier healthy) throws IOException {
    boolean ok = healthy.getAsBoolean();
    respond(ex, ok ? 200 : 503, "text/plain; charset=utf-8", ok ? "OK\n" : "NOT READY\n");
  }

  // Sends a complete response.
  private static void respond(HttpExchange ex, int status, String type, String body)
      throws IOException {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    ex.getResponseHeaders().set("Content-Type", type);
    ex.sendResponseHeaders(status, bytes.length);
    try (OutputStream out = ex.getResponseBody()) {
      out.write(bytes);
    }
  }

  // Returns the bound port.
  public int port() {
    return server.getAddress().getPort();
  }

  // Stops the server.
  @Override
  public void close() {
    server.stop(0);
  }
}
