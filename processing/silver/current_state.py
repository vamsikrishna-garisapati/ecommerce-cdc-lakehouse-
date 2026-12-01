"""Create Silver *_current Iceberg tables and MERGE latest state."""

from __future__ import annotations

import logging
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from processing.table_specs import SOURCE_TABLES, SourceTableSpec, TECHNICAL_COLUMNS

logger = logging.getLogger(__name__)


def _spark_type_for_column(spec: SourceTableSpec, name: str) -> T.DataType:
    if name in spec.long_columns:
        return T.LongType()
    if name in spec.int_columns:
        return T.IntegerType()
    if name in spec.bool_columns:
        return T.BooleanType()
    for col, precision, scale in spec.decimal_columns:
        if col == name:
            return T.DecimalType(precision, scale)
    if name in spec.timestamp_columns:
        return T.TimestampType()
    return T.StringType()


def silver_table_schema(spec: SourceTableSpec) -> T.StructType:
    fields = [
        T.StructField(col, _spark_type_for_column(spec, col), True)
        for col in spec.business_columns
    ]
    fields.extend(
        [
            T.StructField("is_deleted", T.BooleanType(), False),
            T.StructField("last_event_id", T.StringType(), False),
            T.StructField("last_source_lsn", T.StringType(), True),
            T.StructField("last_source_timestamp", T.TimestampType(), True),
            T.StructField("last_topic", T.StringType(), False),
            T.StructField("last_partition", T.IntegerType(), False),
            T.StructField("last_offset", T.LongType(), False),
            T.StructField("processed_at", T.TimestampType(), False),
        ]
    )
    return T.StructType(fields)


def staging_schema(spec: SourceTableSpec) -> T.StructType:
    fields = [
        T.StructField(col, _spark_type_for_column(spec, col), True)
        for col in spec.business_columns
    ]
    fields.extend(
        [
            T.StructField("op", T.StringType(), False),
            T.StructField("event_id", T.StringType(), False),
            T.StructField("source_lsn", T.StringType(), True),
            T.StructField("source_event_timestamp", T.TimestampType(), True),
            T.StructField("topic", T.StringType(), False),
            T.StructField("partition", T.IntegerType(), False),
            T.StructField("offset", T.LongType(), False),
            T.StructField("processed_at", T.TimestampType(), False),
            T.StructField("is_deleted", T.BooleanType(), False),
        ]
    )
    return T.StructType(fields)


def fq_table(catalog: str, namespace: str, table: str) -> str:
    return f"{catalog}.{namespace}.{table}"


def ensure_namespace(spark: SparkSession, catalog: str, namespace: str) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")


def ensure_silver_tables(spark: SparkSession, catalog: str) -> None:
    ensure_namespace(spark, catalog, "silver")
    for spec in SOURCE_TABLES.values():
        table = fq_table(catalog, "silver", spec.silver_table)
        cols_sql: list[str] = []
        for col in spec.business_columns:
            spark_t = _spark_type_for_column(spec, col).simpleString()
            cols_sql.append(f"{col} {spark_t}")
        cols_sql.extend(
            [
                "is_deleted boolean",
                "last_event_id string",
                "last_source_lsn string",
                "last_source_timestamp timestamp",
                "last_topic string",
                "last_partition int",
                "last_offset bigint",
                "processed_at timestamp",
            ]
        )
        ddl = f"""
        CREATE TABLE IF NOT EXISTS {table} (
            {", ".join(cols_sql)}
        ) USING iceberg
        TBLPROPERTIES (
            'format-version'='2',
            'write.merge.mode'='merge-on-read'
        )
        """
        spark.sql(ddl)
        logger.info("ensured_silver_table table=%s", table)


def _merge_sql(catalog: str, spec: SourceTableSpec, staging_view: str) -> str:
    target = fq_table(catalog, "silver", spec.silver_table)
    key = spec.business_key
    # Apply when event_id is new AND transport position is newer for the entity.
    # Replaying the same event_id is a no-op (idempotent).
    event_newer = (
        "NOT (target.last_event_id <=> source.event_id) AND ("
        "target.last_topic <> source.topic OR "
        "target.last_partition <> source.partition OR "
        "source.offset > target.last_offset)"
    )

    business_update_cols = [
        col for col in spec.business_columns if col != key
    ]
    set_upsert = ", ".join(
        [f"target.{c} = source.{c}" for c in business_update_cols]
        + [
            "target.is_deleted = false",
            "target.last_event_id = source.event_id",
            "target.last_source_lsn = source.source_lsn",
            "target.last_source_timestamp = source.source_event_timestamp",
            "target.last_topic = source.topic",
            "target.last_partition = source.partition",
            "target.last_offset = source.offset",
            "target.processed_at = source.processed_at",
        ]
    )
    set_delete = ", ".join(
        [
            "target.is_deleted = true",
            "target.last_event_id = source.event_id",
            "target.last_source_lsn = source.source_lsn",
            "target.last_source_timestamp = source.source_event_timestamp",
            "target.last_topic = source.topic",
            "target.last_partition = source.partition",
            "target.last_offset = source.offset",
            "target.processed_at = source.processed_at",
        ]
    )
    insert_cols = list(spec.business_columns) + list(TECHNICAL_COLUMNS)
    insert_vals = []
    for col in spec.business_columns:
        insert_vals.append(f"source.{col}")
    insert_vals.extend(
        [
            "false",
            "source.event_id",
            "source.source_lsn",
            "source.source_event_timestamp",
            "source.topic",
            "source.partition",
            "source.offset",
            "source.processed_at",
        ]
    )
    insert_delete_vals = []
    for col in spec.business_columns:
        insert_delete_vals.append(f"source.{col}")
    insert_delete_vals.extend(
        [
            "true",
            "source.event_id",
            "source.source_lsn",
            "source.source_event_timestamp",
            "source.topic",
            "source.partition",
            "source.offset",
            "source.processed_at",
        ]
    )

    return f"""
    MERGE INTO {target} AS target
    USING {staging_view} AS source
    ON target.{key} = source.{key}
    WHEN MATCHED AND {event_newer} AND source.op IN ('r', 'c', 'u') THEN UPDATE SET
      {set_upsert}
    WHEN MATCHED AND {event_newer} AND source.op = 'd' THEN UPDATE SET
      {set_delete}
    WHEN NOT MATCHED AND source.op IN ('r', 'c', 'u') THEN INSERT (
      {", ".join(insert_cols)}
    ) VALUES (
      {", ".join(insert_vals)}
    )
    WHEN NOT MATCHED AND source.op = 'd' THEN INSERT (
      {", ".join(insert_cols)}
    ) VALUES (
      {", ".join(insert_delete_vals)}
    )
    """


def merge_current_state(
    spark: SparkSession,
    catalog: str,
    source_table: str,
    staging_rows: list[dict[str, Any]],
) -> int:
    """MERGE staging rows into silver.<table>_current. Returns staging row count."""
    if source_table not in SOURCE_TABLES:
        raise ValueError(f"unknown source table {source_table}")
    spec = SOURCE_TABLES[source_table]
    if not staging_rows:
        return 0

    schema = staging_schema(spec)
    # Normalize Decimal/timestamp objects for createDataFrame.
    df: DataFrame = spark.createDataFrame(staging_rows, schema=schema)
    view = f"stg_{source_table}_current"
    df.createOrReplaceTempView(view)
    sql = _merge_sql(catalog, spec, view)
    logger.info(
        "merging_silver table=%s rows=%s",
        fq_table(catalog, "silver", spec.silver_table),
        len(staging_rows),
    )
    spark.sql(sql)
    return len(staging_rows)
