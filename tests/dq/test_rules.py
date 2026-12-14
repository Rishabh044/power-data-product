"""Unit tests for gold-layer DQ rules using in-memory DataFrames."""

from __future__ import annotations

import pytest
from datetime import date, datetime
from decimal import Decimal


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark")
    from powerdp.spark.session import get_spark
    s = get_spark("test-dq")
    yield s
    s.stop()


def _make_gold_df(spark, rows: list[dict]):
    from pyspark.sql.types import (
        StructType, StructField, StringType, DateType, DecimalType,
        BooleanType, IntegerType, TimestampType, ArrayType,
    )
    schema = StructType([
        StructField("state_code", StringType()),
        StructField("data_date", DateType()),
        StructField("energy_requirement_mu", DecimalType(10, 3)),
        StructField("energy_supplied_mu", DecimalType(10, 3)),
        StructField("energy_shortage_mu", DecimalType(10, 3)),
        StructField("peak_demand_met_mw", DecimalType(10, 1)),
        StructField("peak_shortage_mw", DecimalType(10, 1)),
        StructField("cross_source_delta_pct", DecimalType(6, 3)),
        StructField("rldc_energy_requirement_mu", DecimalType(10, 3)),
        StructField("quality_status", StringType()),
        StructField("quality_flags", ArrayType(StringType())),
        StructField("source_code", StringType()),
        StructField("secondary_source_code", StringType()),
        StructField("is_current", BooleanType()),
    ])
    data = [
        (
            r.get("state_code", "IN-MH"),
            r.get("data_date", date(2026, 10, 9)),
            r.get("energy_requirement_mu"),
            r.get("energy_supplied_mu"),
            r.get("energy_shortage_mu"),
            r.get("peak_demand_met_mw"),
            r.get("peak_shortage_mw"),
            r.get("cross_source_delta_pct"),
            r.get("rldc_energy_requirement_mu"),
            r.get("quality_status", "PASS"),
            r.get("quality_flags", []),
            r.get("source_code", "NLDC"),
            r.get("secondary_source_code"),
            r.get("is_current", True),
        )
        for r in rows
    ]
    return spark.createDataFrame(data, schema)


@pytest.mark.spark
class TestShortageLeRequirement:
    def test_passes_when_shortage_lt_requirement(self, spark):
        from powerdp.dq.rules import check_shortage_lte_requirement
        df = _make_gold_df(spark, [{"energy_requirement_mu": Decimal("100"), "energy_shortage_mu": Decimal("5")}])
        results = check_shortage_lte_requirement(spark, df, "run-1")
        assert all(r.passed for r in results)

    def test_fails_when_shortage_gt_requirement(self, spark):
        from powerdp.dq.rules import check_shortage_lte_requirement
        df = _make_gold_df(spark, [{"energy_requirement_mu": Decimal("5"), "energy_shortage_mu": Decimal("10")}])
        results = check_shortage_lte_requirement(spark, df, "run-1")
        assert any(not r.passed for r in results)


@pytest.mark.spark
class TestPeakEnergyCoherence:
    def test_passes_within_range(self, spark):
        from powerdp.dq.rules import check_peak_energy_coherence
        # peak_met=1000 MW → 24h MU = 24. energy=20 MU is within [0.4×24=9.6, 1.05×24=25.2]
        df = _make_gold_df(spark, [{
            "energy_supplied_mu": Decimal("20"),
            "peak_demand_met_mw": Decimal("1000"),
        }])
        results = check_peak_energy_coherence(spark, df, "run-1")
        assert all(r.passed for r in results)

    def test_fails_implausibly_high(self, spark):
        from powerdp.dq.rules import check_peak_energy_coherence
        # energy > peak × 24h × 1.05
        df = _make_gold_df(spark, [{
            "energy_supplied_mu": Decimal("30"),
            "peak_demand_met_mw": Decimal("1000"),
        }])
        results = check_peak_energy_coherence(spark, df, "run-1")
        assert any(not r.passed for r in results)


@pytest.mark.spark
class TestCrossSourceVariance:
    def test_passes_below_threshold(self, spark):
        from powerdp.dq.rules import check_cross_source_variance
        df = _make_gold_df(spark, [{"cross_source_delta_pct": Decimal("1.5")}])
        results = check_cross_source_variance(spark, df, "run-1")
        assert all(r.passed for r in results)

    def test_warns_above_threshold(self, spark):
        from powerdp.dq.rules import check_cross_source_variance
        df = _make_gold_df(spark, [{"cross_source_delta_pct": Decimal("5.0"), "secondary_source_code": "WRLDC"}])
        results = check_cross_source_variance(spark, df, "run-1")
        assert any(not r.passed for r in results)
