plugins {
    `java-library`
    `java-test-fixtures`
}

description = "Raft consensus: election, replication, snapshots, plus a deterministic simulator."

dependencies {
    implementation(libs.slf4j.api)
    testFixturesImplementation(libs.slf4j.api)
    testRuntimeOnly(libs.logback.classic)
}
