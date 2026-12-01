# Kafka (M1)

Local single-node KRaft broker: `apache/kafka:4.3.1`.

- Internal listener for Compose services: `kafka:19092`
- Host listener: `127.0.0.1:9092` (see `KAFKA_HOST_PORT`)
- Replication factor for Connect internal topics: `1` (dev only)

CDC table topics are created by Debezium with prefix `ecommerce` → `ecommerce.public.<table>`.
