"""Pydantic row contracts for bronze, silver and gold layers."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, Field, field_validator


# ── Bronze ────────────────────────────────────────────────────────────────────

class FileManifestRow(BaseModel):
    """One row in audit.file_manifest — one per fetch attempt."""

    file_id: str                    # SHA-256 hex of downloaded bytes
    source_code: str
    url: str
    local_path: str
    http_status: int | None
    bytes_: int | None = Field(None, alias="bytes")
    retrieved_at_utc: datetime
    listing_published_at: datetime | None = None
    data_date: date | None = None   # None for failed fetches
    version_rank: int = 1           # 1 = first version for this (source, data_date)
    superseded_by: str | None = None
    error: str | None = None        # populated on 4xx/5xx/parse failure

    model_config = {"populate_by_name": True}


class RawRow(BaseModel):
    """One verbatim extracted row stored in bronze.raw_rows."""

    file_id: str
    source_code: str
    data_date: date
    sheet_or_page: str
    row_idx: int
    raw_label: str                              # normalised header label
    raw_values: dict[str, str]                  # column_header → raw cell string
    parser_version: str


# ── Silver ────────────────────────────────────────────────────────────────────

QualityStatus = Literal["PASS", "WARN", "FAIL_QUARANTINED", "MISSING"]


class SilverObservation(BaseModel):
    """One typed, resolved observation — one per (source, state, data_date, file_id)."""

    source_code: str
    state_code: str                             # ISO 3166-2:IN
    data_date: date
    file_id: str
    source_version: int

    energy_supplied_mu: Decimal | None = None
    energy_shortage_mu: Decimal | None = None
    peak_demand_met_mw: Decimal | None = None
    peak_shortage_mw: Decimal | None = None

    # RLDC-only: may carry an explicit requirement figure
    energy_requirement_mu: Decimal | None = None
    is_requirement_from_source: bool = False    # True only when source provides it directly

    # Derived on silver write
    energy_requirement_derived_mu: Decimal | None = None  # supplied + shortage

    quality_status: QualityStatus = "PASS"
    quality_flags: list[str] = Field(default_factory=list)

    ingested_at: datetime = Field(default_factory=datetime.utcnow)

    @field_validator("state_code")
    @classmethod
    def _validate_iso(cls, v: str) -> str:
        if not v.startswith("IN-"):
            raise ValueError(f"state_code must be ISO 3166-2:IN, got {v!r}")
        return v


class QuarantineRow(BaseModel):
    """A silver row that failed a DQ check — written to silver.quarantine."""

    source_code: str
    state_code: str
    data_date: date
    file_id: str
    check_name: str
    observed: str
    expected: str | None = None
    pipeline_run_id: str
    quarantined_at: datetime = Field(default_factory=datetime.utcnow)


# ── Gold ──────────────────────────────────────────────────────────────────────

class GoldRow(BaseModel):
    """One reconciled fact row — grain: (state_code, data_date), SCD2."""

    state_code: str
    data_date: date

    energy_requirement_mu: Decimal | None = None
    energy_supplied_mu: Decimal | None = None
    energy_shortage_mu: Decimal | None = None
    energy_shortage_pct: Decimal | None = None

    peak_demand_mw: Decimal | None = None
    peak_demand_met_mw: Decimal | None = None
    peak_shortage_mw: Decimal | None = None

    is_requirement_derived: bool = True
    is_peak_demand_derived: bool = True

    # Winning source
    source_code: str
    source_file_id: str
    source_version: int
    is_fallback: bool = False

    # Cross-check (region-matched RLDC)
    secondary_source_code: str | None = None
    secondary_energy_supplied_mu: Decimal | None = None
    rldc_energy_requirement_mu: Decimal | None = None   # direct from RLDC if available
    cross_source_delta_pct: Decimal | None = None

    quality_status: QualityStatus = "PASS"
    quality_flags: list[str] = Field(default_factory=list)

    # SCD2 knowledge-time versioning
    valid_from_ts: datetime = Field(default_factory=datetime.utcnow)
    valid_to_ts: datetime | None = None
    is_current: bool = True

    pipeline_run_id: str
    ingested_at: datetime = Field(default_factory=datetime.utcnow)


class DQResult(BaseModel):
    """One DQ check result — written to audit.dq_results."""

    run_id: str
    check_name: str
    severity: Literal["FAIL", "WARN", "INFO"]
    source_code: str | None = None
    state_code: str | None = None
    data_date: date | None = None
    observed: str | None = None
    expected: str | None = None
    passed: bool
    checked_at: datetime = Field(default_factory=datetime.utcnow)
