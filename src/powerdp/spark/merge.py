"""Reusable Delta MERGE helper and idempotency assertion."""

from __future__ import annotations

from typing import Any

from delta import DeltaTable  # type: ignore[import-untyped]
from pyspark.sql import SparkSession, DataFrame


def merge_insert_only(
    spark: SparkSession,
    new_df: DataFrame,
    table_path: str,
    merge_keys: list[str],
    partition_by: list[str] | None = None,
    schema: Any = None,
) -> None:
    """
    Insert-only MERGE (no updates).  Used for bronze and quarantine tables
    where rows must never be overwritten.
    """
    if not DeltaTable.isDeltaTable(spark, table_path):
        writer = new_df.write.format("delta").mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(table_path)
        return

    condition = " AND ".join(
        f"existing.{k} = new.{k}" for k in merge_keys
    )
    dt = DeltaTable.forPath(spark, table_path)
    dt.alias("existing").merge(
        new_df.alias("new"), condition
    ).whenNotMatchedInsertAll().execute()


def merge_scd2(
    spark: SparkSession,
    new_df: DataFrame,
    table_path: str,
    business_keys: list[str],
    value_cols: list[str],
    valid_from_col: str = "valid_from_ts",
    valid_to_col: str = "valid_to_ts",
    is_current_col: str = "is_current",
    partition_by: list[str] | None = None,
) -> dict[str, int]:
    """
    SCD Type 2 MERGE for the gold fact table.

    For each incoming row:
    - If the business key doesn't exist → INSERT as new current row.
    - If the business key exists and values changed → expire old row,
      INSERT new current row.
    - If the business key exists and values are identical → no-op (idempotent).

    Returns operation metrics: {inserted, updated, unchanged}.
    """
    from pyspark.sql import functions as F
    from datetime import datetime

    now = datetime.utcnow()

    if not DeltaTable.isDeltaTable(spark, table_path):
        init_df = new_df.withColumn(valid_from_col, F.lit(now).cast("timestamp"))
        init_df = init_df.withColumn(valid_to_col, F.lit(None).cast("timestamp"))
        init_df = init_df.withColumn(is_current_col, F.lit(True))
        writer = init_df.write.format("delta").mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(table_path)
        return {"inserted": init_df.count(), "updated": 0, "unchanged": 0}

    dt = DeltaTable.forPath(spark, table_path)

    key_condition = " AND ".join(
        f"existing.{k} = staged.{k}" for k in business_keys
    )

    # Build a change-detection expression: any value column differs
    change_expr = " OR ".join(
        f"existing.{c} <=> staged.{c} = false" for c in value_cols
    )

    staged = new_df.withColumn("_new_valid_from", F.lit(now).cast("timestamp"))

    dt.alias("existing").merge(
        staged.alias("staged"),
        f"{key_condition} AND existing.{is_current_col} = true",
    ).whenMatchedUpdate(
        condition=change_expr,
        set={
            valid_to_col: "staged._new_valid_from",
            is_current_col: "false",
        },
    ).whenNotMatchedInsert(
        values={
            **{c: f"staged.{c}" for c in new_df.columns},
            valid_from_col: "staged._new_valid_from",
            valid_to_col: "null",
            is_current_col: "true",
        }
    ).execute()

    # Insert new current rows where old was just expired
    new_current = staged.withColumn(valid_from_col, F.col("_new_valid_from"))
    new_current = new_current.withColumn(valid_to_col, F.lit(None).cast("timestamp"))
    new_current = new_current.withColumn(is_current_col, F.lit(True))
    new_current = new_current.drop("_new_valid_from")

    # Only insert for rows whose old version was just expired (exists + changed)
    # or brand-new (no existing row)
    new_key_condition = " AND ".join(
        f"existing.{k} = new.{k}" for k in business_keys
    )
    dt.alias("existing").merge(
        new_current.alias("new"),
        f"{new_key_condition} AND existing.{is_current_col} = true",
    ).whenNotMatchedInsertAll().execute()

    history = dt.history(1).select("operationMetrics").collect()
    metrics = history[0]["operationMetrics"] if history else {}
    return {
        "inserted": int(metrics.get("numTargetRowsInserted", 0)),
        "updated": int(metrics.get("numTargetRowsUpdated", 0)),
        "unchanged": int(metrics.get("numTargetRowsMatchedAndNotUpdated", 0)),
    }


def assert_no_data_change(spark: SparkSession, table_path: str) -> None:
    """
    Assert that the most recent MERGE on table_path made zero data changes.
    Used by the idempotency demo.
    """
    dt = DeltaTable.forPath(spark, table_path)
    latest = dt.history(1).select("operationMetrics").collect()
    if not latest:
        return
    metrics = latest[0]["operationMetrics"] or {}
    inserted = int(metrics.get("numTargetRowsInserted", 0))
    updated = int(metrics.get("numTargetRowsUpdated", 0))
    if inserted != 0 or updated != 0:
        raise AssertionError(
            f"Expected zero data change on rerun, got: inserted={inserted}, updated={updated}"
        )
