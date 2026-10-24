package io.velokv.dashboard;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

// Spring Boot entry point for the VeloKV web dashboard.
@SpringBootApplication
@EnableScheduling
public class DashboardApplication {

  // Starts the Spring Boot application.
  public static void main(String[] args) {
    // Nodes are polled by host name; keep DNS answers short-lived so a moved node is found again.
    java.security.Security.setProperty("networkaddress.cache.ttl", "5");
    SpringApplication.run(DashboardApplication.class, args);
  }
}
