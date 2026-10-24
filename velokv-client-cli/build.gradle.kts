plugins {
    `java-library`
    application
}

description = "The velokv command-line tool and the smart client library."

dependencies {
    api(project(":velokv-proto"))
    implementation(project(":velokv-storage"))
    implementation(libs.picocli)
    implementation(libs.grpc.netty)

    testImplementation(libs.grpc.inprocess)
    testImplementation(project(":velokv-server"))
    testRuntimeOnly(libs.logback.classic)
}

application {
    mainClass.set("io.velokv.cli.VeloKvCli")
    applicationName = "velokv"
}
