# syntax=docker/dockerfile:1.7
#
# VeloKV dashboard image. Build from the repository root:
#   docker build -f velokv-dashboard/Dockerfile -t velokv-dashboard .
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
 && ./gradlew --no-daemon --console=plain :velokv-dashboard:bootJar \
 && cp velokv-dashboard/build/libs/velokv-dashboard-*.jar /src/app.jar

FROM eclipse-temurin:21-jre
RUN groupadd --system velokv && useradd --system --gid velokv --shell /usr/sbin/nologin velokv
COPY --from=build /src/app.jar /opt/velokv-dashboard/app.jar
ENV VELOKV_SERVERS="velokv-1:9091,velokv-2:9091,velokv-3:9091" \
    JAVA_OPTS="-XX:MaxRAMPercentage=70"
USER velokv
EXPOSE 8080
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /opt/velokv-dashboard/app.jar"]
