# syntax=docker/dockerfile:1

FROM eclipse-temurin:25-jdk AS builder
WORKDIR /workspace

# Copy Maven wrapper and POM first to cache dependency downloads across code edits
COPY .mvn/ .mvn/
COPY mvnw pom.xml ./

# Ensure LF line endings if checked out on Windows, then pre-fetch dependencies
RUN sed -i 's/\r$//' mvnw .mvn/wrapper/maven-wrapper.properties \
    && chmod +x mvnw \
    && ./mvnw dependency:go-offline -B

COPY src/ src/

# Package executable Spring Boot fat JAR (tests run separately via `make test`)
RUN ./mvnw package -DskipTests -B \
    && find target -maxdepth 1 -name '*.jar' ! -name '*-plain.jar' -exec cp {} /workspace/app.jar \;


FROM eclipse-temurin:25-jre AS runtime
WORKDIR /app

# Install curl for container healthcheck and run as a non-root user
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system appgroup \
    && useradd --system --gid appgroup --no-create-home appuser

COPY --from=builder --chown=appuser:appgroup /workspace/app.jar /app/app.jar

USER appuser
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
    CMD curl -fsS http://localhost:${MANAGEMENT_SERVER_PORT:-8080}/actuator/health || exit 1

ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/app.jar"]
