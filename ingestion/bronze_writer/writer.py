"""Bronze writer: consume CDC topics → durable object+manifest → commit offsets."""

from __future__ import annotations

import json
import logging
import signal
import time
from typing import Any, Callable

from ingestion.bronze_writer.batch import (
    PartitionBatch,
    build_manifest,
    manifest_key_for,
    object_key,
)
from ingestion.bronze_writer.config import BronzeWriterConfig
from ingestion.bronze_writer.object_store import ObjectStore, S3ObjectStore
from ingestion.bronze_writer.wrapper import (
    build_wrapper,
    kafka_timestamp_iso,
    parse_topic_table,
    utc_now_iso,
    utc_today,
)

logger = logging.getLogger(__name__)

OffsetCommitter = Callable[[str, int, int], None]


class CrashAfterDurable(Exception):
    """Raised by failure-injection after a durable write step."""


class BronzeLandingWriter:
    def __init__(
        self,
        config: BronzeWriterConfig,
        store: ObjectStore,
        *,
        commit_offsets: OffsetCommitter | None = None,
        consumer: Any | None = None,
    ) -> None:
        self.config = config
        self.store = store
        self._commit_offsets = commit_offsets
        self._consumer = consumer
        self._buffers: dict[tuple[str, int], PartitionBatch] = {}
        self._running = True
        self._fi_triggered = False

    def stop(self) -> None:
        self._running = False

    def _buffer_for(self, topic: str, partition: int) -> PartitionBatch:
        key = (topic, partition)
        batch = self._buffers.get(key)
        if batch is None:
            batch = PartitionBatch(
                topic=topic,
                partition=partition,
                max_records=self.config.batch_max_records,
                max_bytes=self.config.batch_max_bytes,
                max_age_seconds=self.config.batch_max_age_seconds,
            )
            self._buffers[key] = batch
        return batch

    def ingest_message(
        self,
        *,
        topic: str,
        partition: int,
        offset: int,
        key_bytes: bytes | None,
        value_bytes: bytes | None,
        timestamp_type: int,
        timestamp_ms: int,
    ) -> None:
        wrapper = build_wrapper(
            topic=topic,
            partition=partition,
            offset=offset,
            key_bytes=key_bytes,
            value_bytes=value_bytes,
            kafka_timestamp=kafka_timestamp_iso(timestamp_type, timestamp_ms),
            ingested_at=utc_now_iso(),
            writer_version=self.config.writer_version,
        )
        batch = self._buffer_for(topic, partition)
        batch.add(offset, wrapper)
        if batch.should_flush():
            self.flush_partition(topic, partition)

    def flush_due(self, *, force: bool = False) -> None:
        for topic, partition in list(self._buffers.keys()):
            batch = self._buffers[(topic, partition)]
            if batch.should_flush(force=force):
                self.flush_partition(topic, partition)

    def flush_partition(self, topic: str, partition: int) -> dict[str, Any] | None:
        key = (topic, partition)
        batch = self._buffers.get(key)
        if batch is None or not batch.records:
            return None

        schema, table = parse_topic_table(topic)
        data_bytes = batch.build_object_bytes()
        ingest_date = utc_today()
        data_key = object_key(
            prefix=self.config.bronze_prefix,
            source_system=self.config.source_system,
            schema=schema,
            table=table,
            ingest_date=ingest_date,
            partition=partition,
            first_offset=batch.first_offset,
            last_offset=batch.last_offset,
        )
        man_key = manifest_key_for(data_key)
        min_ingested, max_ingested = batch.min_max_ingested_at()
        created_at = utc_now_iso()
        manifest = build_manifest(
            topic=topic,
            partition=partition,
            first_offset=batch.first_offset,
            last_offset=batch.last_offset,
            record_count=len(batch.records),
            data_object_key=data_key,
            data_bytes=data_bytes,
            min_ingested_at=min_ingested,
            max_ingested_at=max_ingested,
            writer_version=self.config.writer_version,
            source_system=self.config.source_system,
            source_database=self.config.source_database,
            schema=schema,
            table=table,
            created_at=created_at,
        )
        manifest_body = (
            json.dumps(manifest, separators=(",", ":"), ensure_ascii=False) + "\n"
        ).encode("utf-8")

        # Protocol: object → manifest → Kafka offset commit.
        self.store.put_bytes_immutable(
            data_key, data_bytes, content_type="application/gzip"
        )
        logger.info(
            "bronze_object_durable key=%s records=%s bytes=%s",
            data_key,
            len(batch.records),
            len(data_bytes),
        )
        self._maybe_fi_crash("object")

        self.store.put_json(man_key, manifest_body)
        logger.info(
            "bronze_manifest_durable key=%s batch_id=%s",
            man_key,
            manifest["batch_id"],
        )
        self._maybe_fi_crash("manifest")

        next_offset = batch.last_offset + 1
        self._commit(topic, partition, next_offset)
        logger.info(
            "bronze_offsets_committed topic=%s partition=%s next_offset=%s",
            topic,
            partition,
            next_offset,
        )

        # Clear buffer only after durable object+manifest+commit path succeeds.
        del self._buffers[key]
        return manifest

    def _commit(self, topic: str, partition: int, next_offset: int) -> None:
        if self._commit_offsets is not None:
            self._commit_offsets(topic, partition, next_offset)
            return
        if self._consumer is None:
            raise RuntimeError("no offset committer configured")
        from confluent_kafka import TopicPartition

        self._consumer.commit(
            offsets=[TopicPartition(topic, partition, next_offset)],
            asynchronous=False,
        )

    def _maybe_fi_crash(self, stage: str) -> None:
        if self.config.fi_crash_after != stage or self._fi_triggered:
            return
        self._fi_triggered = True
        raise CrashAfterDurable(
            f"failure-injection crash after durable {stage}"
        )

    def run_forever(self) -> None:
        if self._consumer is None:
            raise RuntimeError("consumer is required for run_forever")
        if self.config.enable_auto_commit:
            raise RuntimeError("BRONZE_AUTO_COMMIT must be false")

        self.store.ensure_bucket()
        self._consumer.subscribe(list(self.config.topics))
        logger.info(
            "bronze_writer_started group=%s topics=%s endpoint=%s bucket=%s",
            self.config.consumer_group,
            ",".join(self.config.topics),
            self.config.object_store_endpoint,
            self.config.bronze_bucket,
        )

        started = time.monotonic()
        try:
            while self._running:
                if (
                    self.config.max_runtime_seconds is not None
                    and (time.monotonic() - started) >= self.config.max_runtime_seconds
                ):
                    logger.info("bronze_writer_max_runtime_reached")
                    break
                msg = self._consumer.poll(self.config.poll_timeout_seconds)
                if msg is None:
                    self.flush_due()
                    continue
                err = msg.error()
                if err is not None:
                    # Partition EOF is not fatal when enable.partition.eof is set.
                    from confluent_kafka import KafkaError

                    if err.code() == KafkaError._PARTITION_EOF:
                        self.flush_due()
                        continue
                    raise RuntimeError(f"kafka poll error: {err}")
                ts_type, ts_ms = msg.timestamp()
                self.ingest_message(
                    topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    key_bytes=msg.key(),
                    value_bytes=msg.value(),
                    timestamp_type=ts_type,
                    timestamp_ms=ts_ms,
                )
                self.flush_due()
        finally:
            try:
                self.flush_due(force=True)
            except CrashAfterDurable:
                raise
            except Exception:
                logger.exception("flush_on_shutdown_failed")
                raise
            self._consumer.close()
            logger.info("bronze_writer_stopped")


def build_consumer(config: BronzeWriterConfig) -> Any:
    from confluent_kafka import Consumer

    return Consumer(
        {
            "bootstrap.servers": config.kafka_bootstrap_servers,
            "group.id": config.consumer_group,
            "enable.auto.commit": False,
            "auto.offset.reset": config.auto_offset_reset,
            "enable.partition.eof": False,
        }
    )


def build_store(config: BronzeWriterConfig) -> S3ObjectStore:
    return S3ObjectStore.from_settings(
        endpoint_url=config.object_store_endpoint,
        region=config.object_store_region,
        access_key=config.object_store_access_key,
        secret_key=config.object_store_secret_key,
        bucket=config.bronze_bucket,
    )


def run(config: BronzeWriterConfig | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    cfg = config or BronzeWriterConfig.from_env()
    if cfg.enable_auto_commit:
        raise SystemExit("Refusing to start with BRONZE_AUTO_COMMIT enabled")
    if not cfg.object_store_secret_key:
        raise SystemExit("OBJECT_STORE_SECRET_KEY / MINIO_ROOT_PASSWORD is required")

    store = build_store(cfg)
    consumer = build_consumer(cfg)
    writer = BronzeLandingWriter(cfg, store, consumer=consumer)

    def _handle_signal(signum: int, _frame: Any) -> None:
        logger.info("signal_received signum=%s stopping", signum)
        writer.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    try:
        writer.run_forever()
    except CrashAfterDurable as exc:
        logger.error("%s", exc)
        return 2
    return 0
