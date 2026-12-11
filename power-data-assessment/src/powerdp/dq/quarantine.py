"""
Quarantine utilities — read quarantined rows and report them.

The actual quarantine writing happens in silver.py (DQ runs there before
Spark writes).  This module provides read and reporting helpers.
"""

from __future__ import annotations

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F


def read_quarantine(spark: SparkSession, quarantine_path: str) -> DataFrame:
    from delta import DeltaTable  # type: ignore[import-untyped]
    if not DeltaTable.isDeltaTable(spark, quarantine_path):
        return spark.createDataFrame([], schema="source_code STRING, check_name STRING")
    return spark.read.format("delta").load(quarantine_path)


def quarantine_summary(spark: SparkSession, quarantine_path: str) -> None:
    """Print a summary of quarantined rows grouped by check_name."""
    df = read_quarantine(spark, quarantine_path)
    if df.rdd.isEmpty():
        print("Quarantine: empty (no failing rows)")
        return
    print("\nQuarantine summary:")
    (
        df.groupBy("check_name", "source_code")
        .agg(F.count("*").alias("n_rows"))
        .orderBy("check_name")
        .show(truncate=False)
    )
