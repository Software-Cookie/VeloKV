import org.springframework.boot.gradle.plugin.SpringBootPlugin

plugins {
    alias(libs.plugins.spring.boot)
}

description = "Spring Boot web dashboard showing live cluster state."

dependencies {
    implementation(platform(SpringBootPlugin.BOM_COORDINATES))
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    implementation(project(":velokv-client-cli"))
    implementation(libs.grpc.netty)

    testImplementation("org.springframework.boot:spring-boot-starter-test")
}

// Only the executable Spring Boot jar is needed (keeps the Docker COPY unambiguous).
tasks.named<Jar>("jar") { enabled = false }
