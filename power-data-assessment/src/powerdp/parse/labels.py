"""
Label normalisation and variant mapping for NLDC and RLDC header cells.

NLDC header text has drifted across years:
  - 2023: "Peak Shortage (MW)", rows shifted, different capitalisation
  - 2026: "Shortage during maximum Demand (MW)", "Energy Shortage (MU)"

We match by normalised label (strip, upper, collapse whitespace) against a
variants dict, never by column position.
"""

from __future__ import annotations

import re
from typing import Final

# ── Normalisation ─────────────────────────────────────────────────────────────

def normalise(text: str) -> str:
    """Strip, uppercase, collapse internal whitespace."""
    return re.sub(r"\s+", " ", text.strip().upper())


# ── NLDC label variants ───────────────────────────────────────────────────────
# Maps canonical field name → set of normalised label variants seen in the wild.

NLDC_LABEL_VARIANTS: Final[dict[str, set[str]]] = {
    "energy_supplied_mu": {
        "ENERGY MET (MU)",
        "ENERGY MET(MU)",
        "ENERGY SUPPLIED (MU)",
        "ENERGY SUPPLIED(MU)",
    },
    "energy_shortage_mu": {
        "ENERGY SHORTAGE (MU)",
        "ENERGY SHORTAGE(MU)",
        "SHORTAGE (MU)",
        "ENERGY NOT SUPPLIED (MU)",
        "ENERGY DEFICIT (MU)",
    },
    "peak_demand_met_mw": {
        "MAX.DEMAND MET DURING THE DAY (MW)",
        "MAX. DEMAND MET DURING THE DAY (MW)",
        "MAXIMUM DEMAND MET (MW)",
        "MAX DEMAND MET (MW)",
        "PEAK MET (MW)",
        "PEAK DEMAND MET (MW)",
    },
    "peak_shortage_mw": {
        "SHORTAGE DURING MAXIMUM DEMAND (MW)",
        "SHORTAGE DURING MAX. DEMAND (MW)",
        "SHORTAGE DURING MAX DEMAND (MW)",
        "PEAK SHORTAGE (MW)",
        "SHORTAGE AT PEAK (MW)",
        "PEAK DEFICIT (MW)",
    },
    "drawal_schedule_mu": {
        "DRAWAL SCHEDULE (MU)",
        "DRAWAL SCHEDULE(MU)",
        "SCHEDULED DRAWAL (MU)",
    },
    "od_ud_mu": {
        "OD(+)/UD(-) (MU)",
        "OD (+)/UD (-) (MU)",
        "OVERDRAWAL/UNDERDRAWAL (MU)",
    },
    "max_od_mw": {
        "MAX OD (MW)",
        "MAX. OD (MW)",
        "MAXIMUM OD (MW)",
    },
}

# Region header patterns — appears as a merged cell in the middle row of each block
NLDC_REGION_PATTERNS: Final[set[str]] = {
    "NORTHERN REGION",
    "NR",
    "WESTERN REGION",
    "WR",
    "SOUTHERN REGION",
    "SR",
    "EASTERN REGION",
    "ER",
    "NORTH EASTERN REGION",
    "NER",
    "NORTH-EASTERN REGION",
}

# ── RLDC label variants ───────────────────────────────────────────────────────

RLDC_LABEL_VARIANTS: Final[dict[str, set[str]]] = {
    "energy_supplied_mu": {
        "ENERGY MET (MU)",
        "ENERGY MET(MU)",
        "ENERGY SUPPLIED (MU)",
        "ENERGY CATERED (MU)",
        "ENERGY CATERED(MUS)",
    },
    "energy_shortage_mu": {
        "ENERGY SHORTAGE (MU)",
        "ENERGY NOT SUPPLIED (MU)",
        "SHORTAGE (MU)",
        "DEFICIT (MU)",
    },
    "energy_requirement_mu": {
        "ENERGY REQUIREMENT (MU)",
        "ENERGY REQUIREMENT(MU)",
        "ENERGY REQUIRED (MU)",
        "REQUIREMENT (MU)",
        "DEMAND (MU)",
    },
    "peak_demand_met_mw": {
        "MAXIMUM DEMAND MET (MW)",
        "MAX DEMAND MET (MW)",
        "PEAK MET (MW)",
        "DEMAND MET (MW)",
    },
    "peak_shortage_mw": {
        "SHORTAGE AT PEAK (MW)",
        "PEAK SHORTAGE (MW)",
        "PEAK DEFICIT (MW)",
        "DEMAND NOT MET (MW)",
    },
    "peak_demand_mw": {
        "MAXIMUM DEMAND (MW)",
        "PEAK DEMAND (MW)",
        "MAX DEMAND (MW)",
        "DEMAND (MW)",
    },
}


# ── Lookup helpers ────────────────────────────────────────────────────────────

def _build_reverse(variants: dict[str, set[str]]) -> dict[str, str]:
    """Return {normalised_label: canonical_field}."""
    rev: dict[str, str] = {}
    for field, labels in variants.items():
        for lbl in labels:
            rev[normalise(lbl)] = field
    return rev


_NLDC_REVERSE: dict[str, str] = _build_reverse(NLDC_LABEL_VARIANTS)
_RLDC_REVERSE: dict[str, str] = _build_reverse(RLDC_LABEL_VARIANTS)


def resolve_nldc_label(raw: str) -> str | None:
    return _NLDC_REVERSE.get(normalise(raw))


def resolve_rldc_label(raw: str) -> str | None:
    return _RLDC_REVERSE.get(normalise(raw))


def is_region_header(raw: str) -> bool:
    return normalise(raw) in NLDC_REGION_PATTERNS
