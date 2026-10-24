# syntax=docker/dockerfile:1.7
#
# VeloKV node image (also contains the velokv CLI).
# Build from the repository root:
#   docker build -f velokv-server/Dockerfile -t velokv-server .
#
# Stage 1 runs on the builder's own platform ($BUILDPLATFORM). Java bytecode is portable, so a
# multi-arch build (linux/amd64 + linux/arm64) compiles once natively and only the small runtime
# stage is per-architecture; Gradle never runs under QEMU emulation.
FROM --platform=$BUILDPLATFORM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY gradlew settings.gradle.kts build.gradle.kts ./
COPY gradle gradle
COPY config config
COPY velokv-proto velokv-proto
COPY velokv-storage velokv-storage
COPY velokv-raft velokv-raft
COPY velokv-server velokv-server
COPY velokv-client-cli velokv-client-cli
COPY velokv-dashboard velokv-dashboard
COPY velokv-bench velokv-bench
# The cache mount keeps Gradle's downloads between builds (and between retries).
RUN --mount=type=cache,target=/root/.gradle \
    chmod +x gradlew \
 && ./gradlew --no-daemon --console=plain :velokv-server:installDist :velokv-client-cli:installDist

# Stage 2: JRE only, non-root user, data on a volume.
FROM eclipse-temurin:21-jre
RUN groupadd --system velokv \
 && useradd --system --gid velokv --home-dir /data --shell /usr/sbin/nologin velokv \
 && mkdir -p /data && chown velokv:velokv /data
COPY --from=build /src/velokv-server/build/install/velokv-server /opt/velokv-server
COPY --from=build /src/velokv-client-cli/build/install/velokv /opt/velokv-cli
ENV PATH="/opt/velokv-server/bin:/opt/velokv-cli/bin:${PATH}" \
    VELOKV_DATA_DIR=/data \
    VELOKV_LOG_FORMAT=json \
    JAVA_OPTS="-XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError"
USER velokv
WORKDIR /data
VOLUME ["/data"]
EXPOSE 9091 9100
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=3 \
  CMD ["java", "-cp", "/opt/velokv-server/lib/*", "io.velokv.server.metrics.HealthProbe"]
ENTRYPOINT ["velokv-server"]
