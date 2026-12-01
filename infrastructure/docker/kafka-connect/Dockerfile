# Kafka Connect 4.3.1 + Debezium PostgreSQL connector 3.7.1.Final
# Runtime JDK: Eclipse Temurin 23 (Kafka Connect/Server matrix; not Java 27).
# Docs: https://kafka.apache.org/43/getting-started/compatibility/
# Debezium pin: https://debezium.io/releases/3.7/release-notes.html (built/tested vs Kafka 4.3.1)

ARG KAFKA_IMAGE=apache/kafka:4.3.1
ARG DEBEZIUM_VERSION=3.7.1.Final

FROM ${KAFKA_IMAGE} AS kafka-dist

FROM eclipse-temurin:23-jre-noble

ARG DEBEZIUM_VERSION
ENV DEBEZIUM_VERSION=${DEBEZIUM_VERSION} \
    KAFKA_HOME=/opt/kafka \
    CONNECT_PLUGIN_PATH=/opt/kafka/connect \
    JAVA_HOME=/opt/java/openjdk

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=kafka-dist /opt/kafka /opt/kafka

RUN mkdir -p /opt/kafka/connect /opt/kafka/config /var/log/connect \
    && curl -fsSL \
      "https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz" \
      -o /tmp/debezium-postgres.tar.gz \
    && tar -xzf /tmp/debezium-postgres.tar.gz -C /opt/kafka/connect \
    && rm -f /tmp/debezium-postgres.tar.gz \
    && test -f "/opt/kafka/connect/debezium-connector-postgres/debezium-connector-postgres-${DEBEZIUM_VERSION}.jar"

COPY --chmod=755 entrypoint.sh /entrypoint.sh

WORKDIR /opt/kafka
EXPOSE 8083

ENTRYPOINT ["/entrypoint.sh"]
