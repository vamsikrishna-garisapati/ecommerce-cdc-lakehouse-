# Bronze writer

Kafka consumer that lands Debezium CDC topics into MinIO as immutable JSONL.gz objects plus completion manifests.

## Protocol

1. Buffer by topic-partition (count / size / age thresholds).
2. Write `batch_<first>_<last>.jsonl.gz`.
3. Write matching `.manifest.json` (completion marker).
4. Commit Kafka offsets **only after** object + manifest are durable.

## Run

```bash
make up-m2
make wait-m2
make bootstrap-minio
make bronze-writer
```

Finite demo run:

```bash
BRONZE_BATCH_MAX_RECORDS=100 BRONZE_BATCH_MAX_AGE_SECONDS=5 BRONZE_MAX_RUNTIME_SECONDS=90 \
  uv run ecommerce-bronze-writer
```

Failure-injection drills (no Kafka):

```bash
make bronze-fi
# or: BRONZE_FI_CRASH_AFTER=object|manifest uv run ecommerce-bronze-writer
```
