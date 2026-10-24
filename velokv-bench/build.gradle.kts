plugins {
    application
    alias(libs.plugins.jmh)
}

description = "JMH storage benchmarks, a YCSB-style load generator and a cluster benchmark."

dependencies {
    implementation(project(":velokv-storage"))
    implementation(project(":velokv-proto"))
    implementation(project(":velokv-client-cli"))
    implementation(project(":velokv-server"))
    implementation(libs.hdrhistogram)
    implementation(libs.grpc.netty)
}

jmh {
    warmupIterations.set(2)
    warmup.set("3s")
    iterations.set(3)
    timeOnIteration.set("5s")
    fork.set(1)
    resultFormat.set("JSON")
    jvmArgs.set(listOf("-Xmx2g"))
}

application {
    mainClass.set("io.velokv.bench.load.LoadGenerator")
}

// Runs the in-process 3-node cluster benchmark: ./gradlew :velokv-bench:clusterBenchmark
tasks.register<JavaExec>("clusterBenchmark") {
    group = "benchmark"
    description = "Measures p99 write latency and leader failover on a local 3-node cluster."
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("io.velokv.bench.load.ClusterBenchmark")
    jvmArgs("-Xmx2g")
    environment("VELOKV_LOG_LEVEL", "WARN")
}
