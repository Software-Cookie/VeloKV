plugins {
    application
}

description = "VeloKV node: gRPC server, KV state machine, sharding and metrics."

dependencies {
    implementation(project(":velokv-proto"))
    implementation(project(":velokv-storage"))
    implementation(project(":velokv-raft"))
    implementation(libs.grpc.netty)
    implementation(libs.micrometer.core)
    implementation(libs.micrometer.prometheus)
    implementation(libs.slf4j.api)
    runtimeOnly(libs.logback.classic)
    runtimeOnly(libs.logstash.encoder)

    testImplementation(testFixtures(project(":velokv-raft")))
    testImplementation(libs.grpc.inprocess)
    testImplementation(libs.testcontainers)
    testImplementation(libs.testcontainers.junit)
    testRuntimeOnly(libs.logback.classic)
}

application {
    mainClass.set("io.velokv.server.VeloKvServer")
    applicationName = "velokv-server"
}
