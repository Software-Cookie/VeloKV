rootProject.name = "velokv"

dependencyResolutionManagement {
    repositories {
        mavenCentral()
    }
}

include(
    "velokv-proto",
    "velokv-storage",
    "velokv-raft",
    "velokv-server",
    "velokv-client-cli",
    "velokv-dashboard",
    "velokv-bench",
)
