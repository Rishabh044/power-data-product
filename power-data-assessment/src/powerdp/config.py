"""Pydantic settings — loaded once at startup from conf/ YAML files."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field, field_validator
from pydantic_settings import BaseSettings

_CONF_DIR = Path(__file__).parents[2] / "conf"


# ── Source config ─────────────────────────────────────────────────────────────

class NLDCConfig(BaseModel):
    source_code: str
    publisher: str
    report_name: str
    priority: int
    granularity: str
    format: str
    listing_url: str
    listing_payload_template: dict[str, str]
    cdn_base_url: str
    licence_note: str
    lag_median_hours: float
    lag_p90_hours: float


class RLDCConfig(BaseModel):
    source_code: str
    publisher: str
    report_name: str
    priority: int
    granularity: str
    format: str
    portal_url: str
    region: str
    states: list[str]
    licence_note: str
    has_requirement_column: bool | None = None
    access_note: str | None = None


SourceConfig = NLDCConfig | RLDCConfig


def _load_sources() -> dict[str, SourceConfig]:
    raw: dict[str, Any] = yaml.safe_load((_CONF_DIR / "sources.yaml").read_text())
    result: dict[str, SourceConfig] = {}
    for code, data in raw["sources"].items():
        if code == "NLDC":
            result[code] = NLDCConfig(**data)
        else:
            result[code] = RLDCConfig(**data)
    return result


# ── State catalog ─────────────────────────────────────────────────────────────

class StateEntry(BaseModel):
    state_code: str
    canonical_name: str
    region: str
    rldc: str
    is_control_area: bool
    valid_from: str
    aliases: dict[str, list[str]]  # source_code → list of raw label strings


class StateCatalog(BaseModel):
    states: dict[str, StateEntry]
    non_state_patterns: list[str]

    @property
    def alias_map(self) -> dict[str, dict[str, str]]:
        """Return {source_code: {alias_text: state_code}} for fast lookup."""
        result: dict[str, dict[str, str]] = {}
        for state_code, entry in self.states.items():
            for src, aliases in entry.aliases.items():
                result.setdefault(src, {})
                for alias in aliases:
                    result[src][alias.strip().upper()] = state_code
        return result


def _load_states() -> StateCatalog:
    raw: dict[str, Any] = yaml.safe_load((_CONF_DIR / "states.yaml").read_text())
    states = {k: StateEntry(**v) for k, v in raw["states"].items()}
    return StateCatalog(states=states, non_state_patterns=raw["non_state_patterns"])


# ── DQ thresholds ─────────────────────────────────────────────────────────────

class DQThresholds(BaseModel):
    cross_source_warn_pct: float = 3.0
    cross_source_investigate_pct: float = 10.0
    plausibility_low_multiplier: float = 0.5
    plausibility_high_multiplier: float = 1.5
    peak_energy_upper_slack: float = 1.05
    peak_energy_lower_ratio: float = 0.40
    rldc_identity_tolerance_mu: float = 0.5
    min_xls_bytes: int = 2048
    min_pdf_bytes: int = 4096


def _load_dq_thresholds() -> DQThresholds:
    raw: dict[str, Any] = yaml.safe_load((_CONF_DIR / "dq_thresholds.yaml").read_text())
    return DQThresholds(**raw["thresholds"])


# ── App settings ──────────────────────────────────────────────────────────────

class Settings(BaseSettings):
    """Runtime settings — overridable via env vars."""

    data_dir: Path = Path("data")
    samples_dir: Path = Path("samples/v1")
    offline: bool = False
    pipeline_run_id: str = ""  # auto-set by CLI if empty

    # Loaded from YAML (not env)
    sources: dict[str, SourceConfig] = Field(default_factory=_load_sources)
    states: StateCatalog = Field(default_factory=_load_states)
    dq: DQThresholds = Field(default_factory=_load_dq_thresholds)

    @field_validator("data_dir", "samples_dir", mode="before")
    @classmethod
    def _to_path(cls, v: Any) -> Path:
        return Path(v)

    class Config:
        env_prefix = "POWERDP_"


_settings: Settings | None = None


def get_settings() -> Settings:
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings


def reset_settings(new: Settings | None = None) -> None:
    """Replace the cached settings — used in tests."""
    global _settings
    _settings = new
