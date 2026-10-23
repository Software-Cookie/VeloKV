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
    SpringApplication.run(DashboardApplication.class, args);
  }
}
