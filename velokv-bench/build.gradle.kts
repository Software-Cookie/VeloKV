plugins {
    application
    alias(libs.plugins.jmh)
}

description = "JMH storage benchmarks and a YCSB-style cluster load generator."

dependencies {
    implementation(project(":velokv-storage"))
    implementation(project(":velokv-client-cli"))
    implementation(libs.hdrhistogram)
    implementation(libs.grpc.netty)
    jmh(project(":velokv-storage"))
}

jmh {
    warmupIterations.set(2)
    warmup.set("2s")
    iterations.set(3)
    timeOnIteration.set("3s")
    fork.set(1)
    resultFormat.set("JSON")
    jvmArgs.set(listOf("-Xmx2g"))
}

application {
    mainClass.set("io.velokv.bench.load.LoadGenerator")
}
