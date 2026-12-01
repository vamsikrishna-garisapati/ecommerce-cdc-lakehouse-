#!/usr/bin/env bash
set -euo pipefail

: "${BOOTSTRAP_SERVERS:?BOOTSTRAP_SERVERS is required}"
: "${GROUP_ID:?GROUP_ID is required}"
: "${CONFIG_STORAGE_TOPIC:?CONFIG_STORAGE_TOPIC is required}"
: "${OFFSET_STORAGE_TOPIC:?OFFSET_STORAGE_TOPIC is required}"
: "${STATUS_STORAGE_TOPIC:?STATUS_STORAGE_TOPIC is required}"

CONNECT_CONFIG="${CONNECT_CONFIG:-/opt/kafka/config/connect-distributed.properties}"
LISTENERS="${LISTENERS:-HTTP://0.0.0.0:8083}"
REST_ADVERTISED_HOST_NAME="${REST_ADVERTISED_HOST_NAME:-kafka-connect}"
REST_PORT="${REST_PORT:-8083}"
KEY_CONVERTER="${KEY_CONVERTER:-org.apache.kafka.connect.json.JsonConverter}"
VALUE_CONVERTER="${VALUE_CONVERTER:-org.apache.kafka.connect.json.JsonConverter}"
PLUGIN_PATH="${CONNECT_PLUGIN_PATH:-/opt/kafka/connect}"
CONFIG_STORAGE_REPLICATION_FACTOR="${CONFIG_STORAGE_REPLICATION_FACTOR:-1}"
OFFSET_STORAGE_REPLICATION_FACTOR="${OFFSET_STORAGE_REPLICATION_FACTOR:-1}"
STATUS_STORAGE_REPLICATION_FACTOR="${STATUS_STORAGE_REPLICATION_FACTOR:-1}"
OFFSET_FLUSH_INTERVAL_MS="${OFFSET_FLUSH_INTERVAL_MS:-10000}"
HEAP_OPTS="${HEAP_OPTS:--Xms512m -Xmx1024m}"

cat > "${CONNECT_CONFIG}" <<EOF
bootstrap.servers=${BOOTSTRAP_SERVERS}
group.id=${GROUP_ID}
config.storage.topic=${CONFIG_STORAGE_TOPIC}
offset.storage.topic=${OFFSET_STORAGE_TOPIC}
status.storage.topic=${STATUS_STORAGE_TOPIC}
config.storage.replication.factor=${CONFIG_STORAGE_REPLICATION_FACTOR}
offset.storage.replication.factor=${OFFSET_STORAGE_REPLICATION_FACTOR}
status.storage.replication.factor=${STATUS_STORAGE_REPLICATION_FACTOR}
offset.flush.interval.ms=${OFFSET_FLUSH_INTERVAL_MS}
key.converter=${KEY_CONVERTER}
value.converter=${VALUE_CONVERTER}
key.converter.schemas.enable=false
value.converter.schemas.enable=false
plugin.path=${PLUGIN_PATH}
listeners=${LISTENERS}
rest.advertised.host.name=${REST_ADVERTISED_HOST_NAME}
rest.port=${REST_PORT}
topic.creation.enable=true
EOF

export KAFKA_HEAP_OPTS="${HEAP_OPTS}"
export JAVA_HOME="${JAVA_HOME:-/opt/java/openjdk}"

echo "Starting Kafka Connect ${GROUP_ID} against ${BOOTSTRAP_SERVERS}"
echo "Java runtime: $(java -version 2>&1 | head -n 1)"
exec /opt/kafka/bin/connect-distributed.sh "${CONNECT_CONFIG}"
