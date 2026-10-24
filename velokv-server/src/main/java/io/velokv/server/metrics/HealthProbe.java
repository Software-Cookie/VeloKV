package io.velokv.server.metrics;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

// Command-line health check for container images that have no curl:
//   java -cp ... io.velokv.server.metrics.HealthProbe [port]
// Exits 0 when http://localhost:<port>/health answers 200, otherwise 1.
public final class HealthProbe {

  private HealthProbe() {}

  // Calls the local health endpoint and exits with 0 (healthy) or 1.
  public static void main(String[] args) {
    String port =
        args.length > 0 ? args[0] : System.getenv().getOrDefault("VELOKV_METRICS_PORT", "9100");
    try {
      HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
      HttpResponse<String> r =
          client.send(
              HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/health"))
                  .timeout(Duration.ofSeconds(2))
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      System.exit(r.statusCode() == 200 ? 0 : 1);
    } catch (Exception e) {
      System.exit(1);
    }
  }
}
