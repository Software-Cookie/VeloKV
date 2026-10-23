plugins {
    `java-library`
}

description = "LSM-tree storage engine: WAL, skip-list memtable, SSTables, Bloom filters, compaction."

dependencies {
    implementation(libs.slf4j.api)
    testRuntimeOnly(libs.logback.classic)
}
