# Stage 1: Multi-module Maven build
FROM maven:3.9.9-eclipse-temurin-17-alpine AS builder
WORKDIR /build

COPY pom.xml ./
COPY craft-common/pom.xml craft-common/pom.xml
COPY craft-sandbox-pool/pom.xml craft-sandbox-pool/pom.xml
COPY craft-orchestrator/pom.xml craft-orchestrator/pom.xml
COPY craft-llm-gateway/pom.xml craft-llm-gateway/pom.xml
COPY craft-registry/pom.xml craft-registry/pom.xml
COPY craft-app/pom.xml craft-app/pom.xml
RUN mvn -B -q dependency:go-offline

COPY contracts ./contracts
COPY craft-common/src craft-common/src
COPY craft-sandbox-pool/src craft-sandbox-pool/src
COPY craft-orchestrator/src craft-orchestrator/src
COPY craft-llm-gateway/src craft-llm-gateway/src
COPY craft-registry/src craft-registry/src
COPY craft-app/src craft-app/src

RUN mvn -B -DskipTests package

# Stage 2: Minimal non-root JRE runtime
FROM eclipse-temurin:17-jre-alpine AS runtime
WORKDIR /app

RUN apk add --no-cache curl docker-cli \
    && addgroup -S craft \
    && adduser -S -G craft craft

COPY --from=builder /build/craft-app/target/craft-app-*.jar /app/craft-runtime.jar
RUN chown craft:craft /app/craft-runtime.jar

USER craft
EXPOSE 8080

ENV JAVA_OPTS="-XX:+UseContainerSupport -XX:MaxRAMPercentage=75.0"

HEALTHCHECK --interval=15s --timeout=5s --start-period=30s --retries=3 \
  CMD curl -fsS http://localhost:8080/actuator/health || exit 1

ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar /app/craft-runtime.jar"]
