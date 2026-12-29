# Stage 1: Build standalone fat/uber JAR with Eclipse Temurin JDK 21
FROM eclipse-temurin:21-jdk AS builder
WORKDIR /app

# Copy Gradle wrapper & build script first to leverage Docker layer caching
COPY gradlew ./
COPY gradle ./gradle
COPY build.gradle ./
RUN printf "rootProject.name = 'voxphone-relay'\n" > settings.gradle \
    && chmod +x gradlew \
    && ./gradlew dependencies --no-daemon

# Copy sources and build the standalone fat/uber JAR
COPY src ./src
RUN ./gradlew clean jar --no-daemon

# Stage 2: Minimal Eclipse Temurin JRE 21 runtime image
FROM eclipse-temurin:21-jre
WORKDIR /app

COPY --from=builder /app/build/libs/voxphone-relay.jar /app/voxphone-relay.jar

ENV PORT=8765
EXPOSE 8765

ENTRYPOINT ["java", "-XX:+UseContainerSupport", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/voxphone-relay.jar"]
