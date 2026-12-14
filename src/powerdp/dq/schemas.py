"""
Pandera DataFrameModel for silver observations.

Pandera with PySpark collects all errors into df.pandera.errors
rather than raising immediately, suiting our quarantine pattern.
"""

from __future__ import annotations

import pandera.pyspark as pa
from pandera.pyspark import DataFrameModel, Field
from pyspark.sql import functions as F


class SilverObservationModel(DataFrameModel):
    """Schema contract for silver.state_daily_observation."""

    source_code: str = Field(nullable=False, isin=["NLDC", "WRLDC", "NRLDC", "SRLDC"])
    state_code: str = Field(nullable=False, str_startswith="IN-")
    data_date: pa.dtypes.Date = Field(nullable=False)
    file_id: str = Field(nullable=False)
    source_version: int = Field(nullable=False, ge=1)

    # Energy fields — nullable (source may not publish all fields)
    energy_supplied_mu: pa.dtypes.Decimal = Field(nullable=True, ge=0)
    energy_shortage_mu: pa.dtypes.Decimal = Field(nullable=True, ge=0)
    peak_demand_met_mw: pa.dtypes.Decimal = Field(nullable=True, ge=0)
    peak_shortage_mw: pa.dtypes.Decimal = Field(nullable=True, ge=0)
    energy_requirement_mu: pa.dtypes.Decimal = Field(nullable=True, ge=0)

    is_requirement_from_source: bool = Field(nullable=False)
    energy_requirement_derived_mu: pa.dtypes.Decimal = Field(nullable=True, ge=0)
    quality_status: str = Field(nullable=False, isin=["PASS", "WARN", "FAIL_QUARANTINED", "MISSING"])

    class Config:
        name = "SilverObservationModel"
        strict = False         # allow extra columns
        coerce = False         # types are already cast in silver.py
