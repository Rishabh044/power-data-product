"""
Agent tool implementations — read-only DuckDB queries over gold Parquet export.

Three tools:
  get_state_daily      — energy/peak metrics for a state over a date range
  get_quality_notes    — quality flags and known limitations for a state/range
  compare_sources      — silver observations across sources for one (state, date)
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import duckdb
from pydantic import BaseModel, field_validator

from powerdp.config import get_settings


# ── Input validation models ───────────────────────────────────────────────────

VALID_STATE_CODES = {"IN-MH", "IN-PB", "IN-KL"}
VALID_METRICS = {
    "energy_requirement_mu", "energy_supplied_mu", "energy_shortage_mu",
    "energy_shortage_pct", "peak_demand_mw", "peak_demand_met_mw", "peak_shortage_mw",
    "cross_source_delta_pct",
}


class StateDailyInput(BaseModel):
    state: str
    start_date: date
    end_date: date
    metrics: list[str]

    @field_validator("state")
    @classmethod
    def _validate_state(cls, v: str) -> str:
        if v not in VALID_STATE_CODES:
            raise ValueError(f"State {v!r} not in curated dataset {VALID_STATE_CODES}")
        return v

    @field_validator("metrics")
    @classmethod
    def _validate_metrics(cls, v: list[str]) -> list[str]:
        invalid = set(v) - VALID_METRICS
        if invalid:
            raise ValueError(f"Metrics not available: {invalid}. Available: {VALID_METRICS}")
        return v


class QualityNotesInput(BaseModel):
    state: str
    start_date: date
    end_date: date

    @field_validator("state")
    @classmethod
    def _validate_state(cls, v: str) -> str:
        if v not in VALID_STATE_CODES:
            raise ValueError(f"State {v!r} not in curated dataset")
        return v


class CompareSourcesInput(BaseModel):
    state: str
    data_date: date

    @field_validator("state")
    @classmethod
    def _validate_state(cls, v: str) -> str:
        if v not in VALID_STATE_CODES:
            raise ValueError(f"State {v!r} not in curated dataset")
        return v


# ── DuckDB connection factory ─────────────────────────────────────────────────

def _get_conn(data_dir: Path) -> duckdb.DuckDBPyConnection:
    return duckdb.connect(database=":memory:", read_only=False)


def _register_gold(conn: duckdb.DuckDBPyConnection, data_dir: Path) -> bool:
    """Register gold Parquet export as a DuckDB view. Returns False if not available."""
    gold_parquet = data_dir / "export" / "gold_fact_state_daily_power.parquet"
    if not gold_parquet.exists():
        # Try the Delta table directory via DuckDB's delta extension
        gold_delta = data_dir / "gold" / "fact_state_daily_power"
        if gold_delta.exists():
            try:
                conn.execute(f"INSTALL delta; LOAD delta;")
                conn.execute(
                    f"CREATE OR REPLACE VIEW gold AS "
                    f"SELECT * FROM delta_scan('{gold_delta}') WHERE is_current = true"
                )
                return True
            except Exception:
                pass
        return False
    conn.execute(
        f"CREATE OR REPLACE VIEW gold AS "
        f"SELECT * FROM read_parquet('{gold_parquet}') WHERE is_current = true"
    )
    return True


def _register_silver(conn: duckdb.DuckDBPyConnection, data_dir: Path) -> bool:
    silver_parquet = data_dir / "export" / "silver_state_daily_observation.parquet"
    if not silver_parquet.exists():
        silver_delta = data_dir / "silver" / "state_daily_observation"
        if silver_delta.exists():
            try:
                conn.execute("INSTALL delta; LOAD delta;")
                conn.execute(
                    f"CREATE OR REPLACE VIEW silver AS SELECT * FROM delta_scan('{silver_delta}')"
                )
                return True
            except Exception:
                pass
        return False
    conn.execute(
        f"CREATE OR REPLACE VIEW silver AS SELECT * FROM read_parquet('{silver_parquet}')"
    )
    return True


def _register_dq(conn: duckdb.DuckDBPyConnection, data_dir: Path) -> bool:
    dq_parquet = data_dir / "export" / "dq_results.parquet"
    if not dq_parquet.exists():
        return False
    conn.execute(
        f"CREATE OR REPLACE VIEW dq_results AS SELECT * FROM read_parquet('{dq_parquet}')"
    )
    return True


# ── Tool implementations ──────────────────────────────────────────────────────

def get_state_daily(inp: StateDailyInput, data_dir: Path) -> dict[str, Any]:
    """
    Return daily energy/peak metrics for a state over a date range.
    Result includes source_code, source_version and quality_flags on every row.
    """
    conn = _get_conn(data_dir)
    if not _register_gold(conn, data_dir):
        return {"error": "Gold data not available. Run `powerdp build` first."}

    metric_cols = ", ".join(inp.metrics)
    query = f"""
        SELECT
            state_code,
            data_date,
            {metric_cols},
            source_code,
            source_version,
            is_requirement_derived,
            quality_status,
            quality_flags,
            is_fallback
        FROM gold
        WHERE state_code = ?
          AND data_date BETWEEN ? AND ?
        ORDER BY data_date
        LIMIT 500
    """
    rows = conn.execute(query, [inp.state, inp.start_date, inp.end_date]).fetchall()
    cols = (
        ["state_code", "data_date"] + inp.metrics +
        ["source_code", "source_version", "is_requirement_derived",
         "quality_status", "quality_flags", "is_fallback"]
    )
    return {
        "data": [dict(zip(cols, row)) for row in rows],
        "row_count": len(rows),
        "note": (
            "energy_requirement_mu is derived from (supplied + shortage) for NLDC rows. "
            "quality_flags lists any active warnings. "
            "is_fallback=true means NLDC was unavailable and an RLDC observation was used."
        ),
    }


def get_quality_notes(inp: QualityNotesInput, data_dir: Path) -> dict[str, Any]:
    """Return DQ check results and known limitations for a state/range."""
    conn = _get_conn(data_dir)
    notes: list[dict[str, Any]] = []

    if _register_dq(conn, data_dir):
        query = """
            SELECT check_name, severity, state_code, data_date, observed, expected, passed
            FROM dq_results
            WHERE (state_code = ? OR state_code IS NULL)
              AND (data_date BETWEEN ? AND ? OR data_date IS NULL)
            ORDER BY data_date, check_name
            LIMIT 200
        """
        rows = conn.execute(query, [inp.state, inp.start_date, inp.end_date]).fetchall()
        cols = ["check_name", "severity", "state_code", "data_date", "observed", "expected", "passed"]
        notes = [dict(zip(cols, row)) for row in rows]

    # Append static known limitations
    settings = get_settings()
    state_entry = settings.states.states.get(inp.state)
    rldc = state_entry.rldc if state_entry else "unknown"

    limitations = [
        "energy_requirement_mu is DERIVED for NLDC rows (= supplied + shortage). "
        "It assumes all unmet demand is captured in energy_shortage_mu.",

        f"Cross-check source is {rldc}. Differences may reflect definitional variance "
        "(NLDC uses control-area boundaries; RLDC may use different aggregation).",

        "If is_fallback=true, the row comes from RLDC, not NLDC. "
        "RLDC data has not been fully validated against NLDC for this window.",
    ]
    if rldc == "SRLDC":
        limitations.append(
            "SRLDC access may be blocked by IP whitelisting (SRPC 243rd OCC, Oct 2026). "
            "Kerala cross-check data may be absent."
        )

    return {
        "dq_results": notes,
        "known_limitations": limitations,
        "dq_result_count": len(notes),
    }


def compare_sources(inp: CompareSourcesInput, data_dir: Path) -> dict[str, Any]:
    """Return silver observations from all sources for one (state, date)."""
    conn = _get_conn(data_dir)
    if not _register_silver(conn, data_dir):
        return {"error": "Silver data not available. Run `powerdp build` first."}

    query = """
        SELECT
            source_code, source_version, file_id,
            energy_supplied_mu, energy_shortage_mu,
            energy_requirement_mu, is_requirement_from_source,
            energy_requirement_derived_mu,
            peak_demand_met_mw, peak_shortage_mw,
            quality_status, quality_flags
        FROM silver
        WHERE state_code = ?
          AND data_date = ?
        ORDER BY source_code, source_version
    """
    rows = conn.execute(query, [inp.state, inp.data_date]).fetchall()
    cols = [
        "source_code", "source_version", "file_id",
        "energy_supplied_mu", "energy_shortage_mu",
        "energy_requirement_mu", "is_requirement_from_source",
        "energy_requirement_derived_mu",
        "peak_demand_met_mw", "peak_shortage_mw",
        "quality_status", "quality_flags",
    ]
    return {
        "observations": [dict(zip(cols, row)) for row in rows],
        "count": len(rows),
        "note": (
            "energy_requirement_mu is only populated when the source provides it directly "
            "(is_requirement_from_source=true). "
            "energy_requirement_derived_mu = supplied + shortage for all rows."
        ),
    }
