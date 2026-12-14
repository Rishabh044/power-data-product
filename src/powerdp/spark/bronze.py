"""
Bronze layer — immutable raw storage.

Tables:
  audit.file_manifest   — one row per fetch attempt
  bronze.raw_rows       — verbatim extracted rows as strings
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

from delta import DeltaTable  # type: ignore[import-untyped]
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, LongType, TimestampType, DateType, BooleanType,
    MapType,
)

from powerdp.models import FileManifestRow, RawRow


# ── Schemas ───────────────────────────────────────────────────────────────────

FILE_MANIFEST_SCHEMA = StructType([
    StructField("file_id", StringType(), False),
    StructField("source_code", StringType(), False),
    StructField("url", StringType(), False),
    StructField("local_path", StringType(), True),
    StructField("http_status", IntegerType(), True),
    StructField("bytes", LongType(), True),
    StructField("retrieved_at_utc", TimestampType(), False),
    StructField("listing_published_at", TimestampType(), True),
    StructField("data_date", DateType(), True),
    StructField("version_rank", IntegerType(), False),
    StructField("superseded_by", StringType(), True),
    StructField("error", StringType(), True),
])

RAW_ROWS_SCHEMA = StructType([
    StructField("file_id", StringType(), False),
    StructField("source_code", StringType(), False),
    StructField("data_date", DateType(), False),
    StructField("sheet_or_page", StringType(), False),
    StructField("row_idx", IntegerType(), False),
    StructField("raw_label", StringType(), False),
    StructField("raw_values", MapType(StringType(), StringType()), False),
    StructField("parser_version", StringType(), False),
])


# ── Helpers ───────────────────────────────────────────────────────────────────

def _manifest_rows_to_df(spark: SparkSession, rows: list[FileManifestRow]) -> DataFrame:
    data = [
        (
            r.file_id,
            r.source_code,
            r.url,
            r.local_path,
            r.http_status,
            r.bytes_,
            r.retrieved_at_utc,
            r.listing_published_at,
            r.data_date,
            r.version_rank,
            r.superseded_by,
            r.error,
        )
        for r in rows
    ]
    return spark.createDataFrame(data, FILE_MANIFEST_SCHEMA)


def _raw_rows_to_df(spark: SparkSession, rows: list[RawRow]) -> DataFrame:
    data = [
        (
            r.file_id,
            r.source_code,
            r.data_date,
            r.sheet_or_page,
            r.row_idx,
            r.raw_label,
            r.raw_values,
            r.parser_version,
        )
        for r in rows
    ]
    return spark.createDataFrame(data, RAW_ROWS_SCHEMA)


# ── Write operations ──────────────────────────────────────────────────────────

def upsert_file_manifest(
    spark: SparkSession,
    rows: list[FileManifestRow],
    table_path: str,
) -> None:
    """
    MERGE new manifest rows into audit.file_manifest.
    Key: file_id.  New file_ids are inserted; existing ones are ignored
    (the same file never changes — it's identified by its content hash).
    """
    if not rows:
        return
    new_df = _manifest_rows_to_df(spark, rows)

    if not DeltaTable.isDeltaTable(spark, table_path):
        (
            new_df.write
            .format("delta")
            .partitionBy("source_code")
            .mode("overwrite")
            .save(table_path)
        )
        # Add version_rank window update after initial write
        _update_version_ranks(spark, table_path)
        return

    dt = DeltaTable.forPath(spark, table_path)
    dt.alias("existing").merge(
        new_df.alias("new"),
        "existing.file_id = new.file_id",
    ).whenNotMatchedInsertAll().execute()

    _update_version_ranks(spark, table_path)


def _update_version_ranks(spark: SparkSession, table_path: str) -> None:
    """
    Recompute version_rank for each (source_code, data_date) group,
    ordered by listing_published_at then retrieved_at_utc.
    Only updates rows where error IS NULL (successful downloads).
    """
    from pyspark.sql.window import Window

    dt = DeltaTable.forPath(spark, table_path)
    df = dt.toDF().filter(F.col("error").isNull() & F.col("data_date").isNotNull())

    window = Window.partitionBy("source_code", "data_date").orderBy(
        F.col("listing_published_at").asc_nulls_last(),
        F.col("retrieved_at_utc").asc(),
    )
    ranked = df.withColumn("version_rank", F.row_number().over(window))

    # Mark superseded rows
    ranked = ranked.withColumn(
        "superseded_by",
        F.when(
            F.lead("file_id").over(window).isNotNull(),
            F.lead("file_id").over(window),
        ).otherwise(F.lit(None)),
    )

    # Update version_rank and superseded_by back via MERGE
    dt.alias("tgt").merge(
        ranked.alias("src"),
        "tgt.file_id = src.file_id",
    ).whenMatchedUpdate(
        set={
            "version_rank": "src.version_rank",
            "superseded_by": "src.superseded_by",
        }
    ).execute()


def append_raw_rows(
    spark: SparkSession,
    rows: list[RawRow],
    table_path: str,
) -> None:
    """
    Append raw rows to bronze.raw_rows.
    Key: (file_id, row_idx).  Uses INSERT ONLY MERGE to avoid duplicates on rerun.
    """
    if not rows:
        return
    new_df = _raw_rows_to_df(spark, rows)

    if not DeltaTable.isDeltaTable(spark, table_path):
        (
            new_df.write
            .format("delta")
            .partitionBy("source_code", "data_date")
            .mode("overwrite")
            .save(table_path)
        )
        return

    dt = DeltaTable.forPath(spark, table_path)
    dt.alias("existing").merge(
        new_df.alias("new"),
        "existing.file_id = new.file_id AND existing.row_idx = new.row_idx",
    ).whenNotMatchedInsertAll().execute()
