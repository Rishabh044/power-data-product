"""
Gold-layer DQ rules — checks run after the gold table is built.

Each rule returns a list[DQResult].  Failing rows are flagged;
they are not deleted (the quarantine pattern is applied in silver.py).
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Callable

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from powerdp.config import get_settings
from powerdp.models import DQResult


RuleFunc = Callable[[SparkSession, DataFrame, str], list[DQResult]]


def _result(
    run_id: str,
    check_name: str,
    severity: str,
    passed: bool,
    state_code: str | None = None,
    data_date: date | None = None,
    source_code: str | None = None,
    observed: str | None = None,
    expected: str | None = None,
) -> DQResult:
    return DQResult(
        run_id=run_id,
        check_name=check_name,
        severity=severity,  # type: ignore[arg-type]
        source_code=source_code,
        state_code=state_code,
        data_date=data_date,
        observed=observed,
        expected=expected,
        passed=passed,
    )


# ── Individual rules ──────────────────────────────────────────────────────────

def check_shortage_lte_requirement(
    spark: SparkSession, gold_df: DataFrame, run_id: str
) -> list[DQResult]:
    """Check 5: energy_shortage_mu <= energy_requirement_mu."""
    failing = (
        gold_df.filter(F.col("is_current") == True)
        .filter(
            F.col("energy_shortage_mu").isNotNull() &
            F.col("energy_requirement_mu").isNotNull() &
            (F.col("energy_shortage_mu") > F.col("energy_requirement_mu"))
        )
        .select("state_code", "data_date", "energy_shortage_mu", "energy_requirement_mu")
        .collect()
    )
    results: list[DQResult] = []
    for row in failing:
        results.append(_result(
            run_id, "shortage_lte_requirement", "FAIL", False,
            state_code=row["state_code"],
            data_date=row["data_date"],
            observed=f"shortage={row['energy_shortage_mu']}",
            expected=f"<= requirement={row['energy_requirement_mu']}",
        ))
    if not failing:
        results.append(_result(run_id, "shortage_lte_requirement", "FAIL", True))
    return results


def check_rldc_identity(
    spark: SparkSession, gold_df: DataFrame, run_id: str
) -> list[DQResult]:
    """
    Check 6: If RLDC provided an explicit requirement, validate the NLDC derivation.
    abs(rldc_req - nldc_supplied - nldc_shortage) <= tolerance.
    """
    settings = get_settings()
    tol = settings.dq.rldc_identity_tolerance_mu

    failing = (
        gold_df.filter(F.col("is_current") == True)
        .filter(F.col("rldc_energy_requirement_mu").isNotNull())
        .withColumn(
            "_delta",
            F.abs(
                F.col("rldc_energy_requirement_mu") -
                F.coalesce(F.col("energy_supplied_mu"), F.lit(0)) -
                F.coalesce(F.col("energy_shortage_mu"), F.lit(0))
            )
        )
        .filter(F.col("_delta") > tol)
        .select("state_code", "data_date", "rldc_energy_requirement_mu",
                "energy_supplied_mu", "energy_shortage_mu", "_delta")
        .collect()
    )
    results: list[DQResult] = []
    for row in failing:
        results.append(_result(
            run_id, "rldc_identity_check", "WARN", False,
            state_code=row["state_code"],
            data_date=row["data_date"],
            observed=f"delta={row['_delta']} MU",
            expected=f"<= {tol} MU",
        ))
    if not failing:
        results.append(_result(run_id, "rldc_identity_check", "WARN", True))
    return results


def check_peak_energy_coherence(
    spark: SparkSession, gold_df: DataFrame, run_id: str
) -> list[DQResult]:
    """Check 7: energy_supplied_mu within plausible range of peak_demand_met_mw × 24h."""
    settings = get_settings()
    upper = float(settings.dq.peak_energy_upper_slack)
    lower = float(settings.dq.peak_energy_lower_ratio)

    failing = (
        gold_df.filter(F.col("is_current") == True)
        .filter(
            F.col("energy_supplied_mu").isNotNull() &
            F.col("peak_demand_met_mw").isNotNull() &
            (F.col("peak_demand_met_mw") > 0)
        )
        .withColumn("_peak_24h_mu", F.col("peak_demand_met_mw") * 24.0 / 1000.0)
        .filter(
            (F.col("energy_supplied_mu") > F.col("_peak_24h_mu") * upper) |
            (F.col("energy_supplied_mu") < F.col("_peak_24h_mu") * lower)
        )
        .select("state_code", "data_date", "energy_supplied_mu", "_peak_24h_mu")
        .collect()
    )
    results: list[DQResult] = []
    for row in failing:
        results.append(_result(
            run_id, "peak_energy_coherence", "WARN", False,
            state_code=row["state_code"],
            data_date=row["data_date"],
            observed=f"energy={row['energy_supplied_mu']} MU",
            expected=f"[{lower}×, {upper}×] peak×24h = {row['_peak_24h_mu']:.3f} MU",
        ))
    if not failing:
        results.append(_result(run_id, "peak_energy_coherence", "WARN", True))
    return results


def check_completeness(
    spark: SparkSession, gold_df: DataFrame, run_id: str
) -> list[DQResult]:
    """Check 9: Every expected (state, date) has a current row."""
    current = (
        gold_df.filter(F.col("is_current") == True)
        .select("state_code", "data_date")
        .collect()
    )
    present = {(r["state_code"], r["data_date"]) for r in current}

    # Determine expected set from whatever dates are present for the target states
    # In a full implementation, the expected window is passed in via settings.
    # Here we report what we have and flag any MISSING rows.
    missing_rows = (
        gold_df.filter(F.col("quality_status") == "MISSING")
        .select("state_code", "data_date")
        .collect()
    )
    results: list[DQResult] = []
    for row in missing_rows:
        results.append(_result(
            run_id, "completeness", "WARN", False,
            state_code=row["state_code"],
            data_date=row["data_date"],
            observed="MISSING",
        ))
    if not missing_rows:
        results.append(_result(run_id, "completeness", "WARN", True))
    return results


def check_cross_source_variance(
    spark: SparkSession, gold_df: DataFrame, run_id: str
) -> list[DQResult]:
    """Check 10: NLDC vs RLDC energy delta within thresholds."""
    settings = get_settings()
    warn_pct = settings.dq.cross_source_warn_pct
    investigate_pct = settings.dq.cross_source_investigate_pct

    high_delta = (
        gold_df.filter(F.col("is_current") == True)
        .filter(
            F.col("cross_source_delta_pct").isNotNull() &
            (F.col("cross_source_delta_pct") > warn_pct)
        )
        .select("state_code", "data_date", "cross_source_delta_pct",
                "source_code", "secondary_source_code")
        .collect()
    )
    results: list[DQResult] = []
    for row in high_delta:
        severity = "WARN" if row["cross_source_delta_pct"] <= investigate_pct else "WARN"
        results.append(_result(
            run_id, "cross_source_variance", severity, False,
            state_code=row["state_code"],
            data_date=row["data_date"],
            source_code=row["source_code"],
            observed=f"{row['cross_source_delta_pct']:.2f}% delta vs {row['secondary_source_code']}",
            expected=f"<= {warn_pct}%",
        ))
    if not high_delta:
        results.append(_result(run_id, "cross_source_variance", "WARN", True))
    return results


# ── Runner ────────────────────────────────────────────────────────────────────

ALL_RULES: list[RuleFunc] = [
    check_shortage_lte_requirement,
    check_rldc_identity,
    check_peak_energy_coherence,
    check_completeness,
    check_cross_source_variance,
]


def run_all(
    spark: SparkSession,
    gold_path: str,
    dq_results_path: str,
    run_id: str,
) -> list[DQResult]:
    """Run all gold-layer DQ rules, write results, print summary."""
    from powerdp.spark.merge import merge_insert_only
    from pyspark.sql.types import (
        StructType, StructField, StringType, DateType, TimestampType, BooleanType
    )
    from datetime import datetime

    gold_df = spark.read.format("delta").load(gold_path)
    all_results: list[DQResult] = []

    for rule in ALL_RULES:
        results = rule(spark, gold_df, run_id)
        all_results.extend(results)

    # Write to Delta
    rows = [
        (
            r.run_id, r.check_name, str(r.severity),
            r.source_code, r.state_code, r.data_date,
            r.observed, r.expected, r.passed, r.checked_at,
        )
        for r in all_results
    ]
    schema = StructType([
        StructField("run_id", StringType(), False),
        StructField("check_name", StringType(), False),
        StructField("severity", StringType(), False),
        StructField("source_code", StringType(), True),
        StructField("state_code", StringType(), True),
        StructField("data_date", DateType(), True),
        StructField("observed", StringType(), True),
        StructField("expected", StringType(), True),
        StructField("passed", BooleanType(), False),
        StructField("checked_at", TimestampType(), False),
    ])
    dq_df = spark.createDataFrame(rows, schema)
    merge_insert_only(spark, dq_df, dq_results_path, ["run_id", "check_name", "state_code", "data_date"])

    _print_summary(all_results)
    return all_results


def _print_summary(results: list[DQResult]) -> None:
    passed = sum(1 for r in results if r.passed)
    failed = [r for r in results if not r.passed]
    print(f"\n{'='*60}")
    print(f"DQ Summary: {passed}/{len(results)} checks passed")
    if failed:
        print(f"\nFailed checks ({len(failed)}):")
        for r in failed:
            loc = f"{r.state_code}/{r.data_date}" if r.state_code else "global"
            print(f"  [{r.severity}] {r.check_name} @ {loc}: {r.observed}")
    print("=" * 60)
