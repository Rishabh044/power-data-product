"""
Silver layer — typed, standardised, deduplicated observations.

Reads from bronze.raw_rows, casts to DECIMAL, resolves state aliases,
assigns source_version, routes non-state entities and DQ failures.
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DecimalType, DateType, TimestampType, BooleanType,
    ArrayType,
)
from pyspark.sql.window import Window

from delta import DeltaTable  # type: ignore[import-untyped]

from powerdp.config import get_settings
from powerdp.models import SilverObservation, QuarantineRow
from powerdp.spark.merge import merge_insert_only


SILVER_SCHEMA = StructType([
    StructField("source_code", StringType(), False),
    StructField("state_code", StringType(), False),
    StructField("data_date", DateType(), False),
    StructField("file_id", StringType(), False),
    StructField("source_version", IntegerType(), False),
    StructField("energy_supplied_mu", DecimalType(10, 3), True),
    StructField("energy_shortage_mu", DecimalType(10, 3), True),
    StructField("peak_demand_met_mw", DecimalType(10, 1), True),
    StructField("peak_shortage_mw", DecimalType(10, 1), True),
    StructField("energy_requirement_mu", DecimalType(10, 3), True),
    StructField("is_requirement_from_source", BooleanType(), False),
    StructField("energy_requirement_derived_mu", DecimalType(10, 3), True),
    StructField("quality_status", StringType(), False),
    StructField("quality_flags", ArrayType(StringType()), False),
    StructField("ingested_at", TimestampType(), False),
])

QUARANTINE_SCHEMA = StructType([
    StructField("source_code", StringType(), False),
    StructField("state_code", StringType(), True),
    StructField("data_date", DateType(), True),
    StructField("file_id", StringType(), False),
    StructField("check_name", StringType(), False),
    StructField("observed", StringType(), True),
    StructField("expected", StringType(), True),
    StructField("pipeline_run_id", StringType(), False),
    StructField("quarantined_at", TimestampType(), False),
])


def _safe_decimal(raw: str | None, scale: int = 3) -> Decimal | None:
    if not raw or str(raw).strip() in ("", "-", "N/A", "NA", "nil"):
        return None
    try:
        return round(Decimal(str(raw).replace(",", "")), scale)
    except InvalidOperation:
        return None


def _resolve_state(source_code: str, raw_label: str, alias_map: dict[str, dict[str, str]]) -> str | None:
    src_map = alias_map.get(source_code, {})
    return src_map.get(raw_label.strip().upper())


def build_silver(
    spark: SparkSession,
    raw_rows_path: str,
    manifest_path: str,
    silver_path: str,
    quarantine_path: str,
    run_id: str,
) -> None:
    """
    Read bronze.raw_rows, produce silver observations and quarantine rows.
    Uses MERGE to be idempotent on rerun.
    """
    from datetime import datetime

    settings = get_settings()
    alias_map = settings.states.alias_map
    non_state = {p.strip().upper() for p in settings.states.non_state_patterns}

    raw_df = spark.read.format("delta").load(raw_rows_path)
    if DeltaTable.isDeltaTable(spark, manifest_path):
        manifest_df = (
            spark.read.format("delta").load(manifest_path)
            .filter(F.col("error").isNull())
            .select("file_id", "source_code", "data_date", "version_rank")
        )
    else:
        # No manifest table yet — build an empty frame; version_rank defaults to 1 via left join
        manifest_df = spark.createDataFrame([], StructType([
            StructField("file_id", StringType(), False),
            StructField("source_code", StringType(), False),
            StructField("data_date", DateType(), False),
            StructField("version_rank", IntegerType(), False),
        ]))

    # Join to get version_rank onto raw rows
    joined = raw_df.join(manifest_df, on=["file_id", "source_code", "data_date"], how="left")

    # Collect to Python for per-row processing (parsers produce small counts)
    raw_records = joined.collect()

    silver_rows: list[tuple] = []
    quarantine_rows: list[tuple] = []
    now = datetime.utcnow()

    for rec in raw_records:
        rv = rec["raw_values"] or {}
        source_code = rec["source_code"]
        raw_label = rec["raw_label"]
        data_date = rec["data_date"]
        file_id = rec["file_id"]
        version_rank = rec["version_rank"] or 1

        # Skip non-state entities
        if any(pat in raw_label.upper() for pat in non_state):
            continue

        # Resolve state alias
        state_code = _resolve_state(source_code, raw_label, alias_map)
        if state_code is None:
            quarantine_rows.append((
                source_code, None, data_date, file_id,
                "alias_resolution", raw_label, None, run_id, now,
            ))
            continue

        # Cast numeric fields
        energy_supplied = _safe_decimal(rv.get("energy_supplied_mu"))
        energy_shortage = _safe_decimal(rv.get("energy_shortage_mu"))
        peak_met = _safe_decimal(rv.get("peak_demand_met_mw"), scale=1)
        peak_shortage = _safe_decimal(rv.get("peak_shortage_mw"), scale=1)
        req_from_source = _safe_decimal(rv.get("energy_requirement_mu"))

        is_req_from_source = req_from_source is not None

        # Derived requirement = supplied + shortage
        req_derived: Decimal | None = None
        if energy_supplied is not None and energy_shortage is not None:
            req_derived = energy_supplied + energy_shortage

        # Basic non-negativity check
        flags: list[str] = []
        status = "PASS"

        for field_name, val in [
            ("energy_supplied_mu", energy_supplied),
            ("energy_shortage_mu", energy_shortage),
            ("peak_demand_met_mw", peak_met),
            ("peak_shortage_mw", peak_shortage),
        ]:
            if val is not None and val < 0:
                flags.append(f"negative_{field_name}")
                status = "FAIL_QUARANTINED"

        if "_date_mismatch" in rv:
            flags.append(f"date_mismatch:{rv['_date_mismatch']}")
            status = max(status, "WARN") if status == "PASS" else status

        silver_rows.append((
            source_code, state_code, data_date, file_id, version_rank,
            energy_supplied, energy_shortage, peak_met, peak_shortage,
            req_from_source, is_req_from_source, req_derived,
            status, flags, now,
        ))

        # Route negative-value rows to quarantine as well
        if status == "FAIL_QUARANTINED":
            quarantine_rows.append((
                source_code, state_code, data_date, file_id,
                "non_negativity", str(flags), None, run_id, now,
            ))

    if silver_rows:
        silver_df = spark.createDataFrame(silver_rows, SILVER_SCHEMA)
        merge_insert_only(
            spark, silver_df, silver_path,
            merge_keys=["source_code", "state_code", "data_date", "file_id"],
            partition_by=["source_code", "data_date"],
        )

    if quarantine_rows:
        q_df = spark.createDataFrame(quarantine_rows, QUARANTINE_SCHEMA)
        merge_insert_only(
            spark, q_df, quarantine_path,
            merge_keys=["file_id", "check_name", "source_code"],
        )
