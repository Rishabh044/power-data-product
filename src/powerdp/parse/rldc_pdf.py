"""
RLDC Daily PSP PDF parser.

All three RLDC Daily Operation Reports (SRLDC, NRLDC, WRLDC) have the same
general structure on page 1:
  Section 2(A) — State's Load Details, one row per state/constituent
  Section 2(B) — State Demand Met (peak MW figures)

We parse section 2(A) to get daily energy figures and section 2(B) for peak MW.
Column positions differ by source (documented in the parse functions).
"""

from __future__ import annotations

import re
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pdfplumber

from powerdp.config import get_settings
from powerdp.models import RawRow

PARSER_VERSION = "rldc_pdf_v1"


def _extract_printed_date(text: str) -> date | None:
    """
    Extract the data date from header text like:
    "Power Supply Position in ... Region For 06-Dec-2026 Date of Reporting: 07-Dec-2026"
    Returns the "For" date (the data date, not the reporting date).
    """
    # Match "For DD-Mon-YYYY" or "For DD/MM/YYYY"
    m = re.search(r"[Ff]or\s+(\d{1,2})[-/\s]([A-Za-z]{3,}|\d{1,2})[-/\s](\d{4})", text)
    if m:
        d_num = int(m.group(1))
        mo_raw = m.group(2)
        yr = int(m.group(3))
        months = {
            "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
            "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
        }
        if mo_raw.isdigit():
            mo = int(mo_raw)
        else:
            mo = months.get(mo_raw[:3].lower(), 0)
        if mo:
            try:
                return date(yr, mo, d_num)
            except ValueError:
                pass
    return None


def _get_page1_text(path: Path) -> str:
    with pdfplumber.open(str(path)) as pdf:
        return pdf.pages[0].extract_text() or ""


def _clean(text: str) -> str:
    """Remove non-ASCII characters (Hindi/Devanagari in WRLDC headers)."""
    return re.sub(r'[^\x00-\x7F]+', '', text)


def _parse_numbers(s: str) -> list[str]:
    """Extract all number tokens (possibly with commas, negative) from a string."""
    return re.findall(r'-?[\d,]+\.?\d*', s)


def _to_float(s: str) -> float | None:
    try:
        return float(s.replace(',', ''))
    except (ValueError, AttributeError):
        return None


def _find_section_boundary(lines: list[str], section_a_pat: str, section_b_pat: str) -> tuple[int, int]:
    """Return (start_line, end_line) for section 2A."""
    start = end = -1
    for i, line in enumerate(lines):
        clean = _clean(line)
        if start == -1 and re.search(section_a_pat, clean, re.IGNORECASE):
            start = i
        elif start != -1 and end == -1 and re.search(section_b_pat, clean, re.IGNORECASE):
            end = i
            break
    return start, end if end != -1 else len(lines)


def _find_section_b_boundary(lines: list[str]) -> tuple[int, int]:
    """Return (start_line, end_line) for section 2B."""
    start = end = -1
    for i, line in enumerate(lines):
        clean = _clean(line)
        if start == -1 and (
            re.search(r'2\s*[\(\[]?\s*B\s*[\)\]]?\s*(State|Demand)', clean, re.IGNORECASE)
            or re.match(r'\s*2\s*\(\s*B\s*\)', clean)  # WRLDC: 2(B) at line start, Hindi follows
        ):
            start = i
        elif start != -1 and end == -1 and re.search(r'2\s*[\(\[]?\s*C\s*[\)\]]?', clean, re.IGNORECASE):
            end = i
            break
    return start, end if end != -1 else len(lines)


def _find_state_row(lines: list[str], state_name: str, start: int, end: int) -> str | None:
    """
    Find the data row for a state within lines[start:end].
    Multi-line state names (like ANDHRA / PRADESH, HIMACHAL / PRADESH) are joined.
    """
    state_up = state_name.upper()
    for i in range(start, min(end, len(lines))):
        clean = _clean(lines[i]).strip()
        if not clean:
            continue
        # Check if this line starts with (or contains) the state name
        if re.match(r'\s*' + re.escape(state_up) + r'\b', clean.upper()):
            # Might need to merge with next line if split across lines
            row = clean
            # If the row has very few numbers, check if next line continues
            nums = _parse_numbers(row[len(state_name):])
            if len(nums) < 3 and i + 1 < end:
                next_clean = _clean(lines[i + 1]).strip()
                # Next line should start with numbers or state suffix (e.g. "PRADESH")
                if next_clean and (next_clean[0].isdigit() or next_clean[0] == '-' or
                                   re.match(r'^[A-Z]+\s+[-\d]', next_clean)):
                    row = row + ' ' + next_clean
            return row
    return None


# ── Source-specific parsers ───────────────────────────────────────────────────

def _parse_srldc(path: Path, file_id: str, data_date: date) -> list[RawRow]:
    """
    SRLDC Daily Operation Report.

    Section 2A columns (after STATE name, 12 numbers):
    [0] THERMAL  [1] HYDRO  [2] WIND  [3] SOLAR  [4] GAS/NAPTHA  [5] OTHERS
    [6] NetSCH  [7] Drawal  [8] UI  [9] Availability  [10] DemandMet  [11] Shortage

    No explicit Requirement column -> derive = DemandMet + Shortage.

    Section 2B columns (after STATE name):
    [0] EveningPeak DemandMet  [1] Shortage  [2] Requirement ...
    """
    settings = get_settings()
    alias_map = settings.states.alias_map.get("SRLDC", {})

    text = _get_page1_text(path)
    printed_date = _extract_printed_date(text)
    lines = text.split('\n')

    # Find 2A and 2B boundaries
    a_start, a_end = _find_section_boundary(
        lines,
        r"2\s*[\(\[]?\s*A\s*[\)\]]?.*[Ss]tate.*[Ll]oad",
        r"2\s*[\(\[]?\s*B\s*[\)\]]?",
    )
    b_start, b_end = _find_section_b_boundary(lines)

    output: list[RawRow] = []
    date_mismatch = printed_date is not None and printed_date != data_date

    for alias, state_code in alias_map.items():
        row_text = _find_state_row(lines, alias, a_start if a_start != -1 else 0, a_end if a_end != -1 else len(lines))
        if row_text is None:
            continue

        # Strip state name from beginning
        row_tail = re.sub(re.escape(alias.upper()), '', row_text.upper(), count=1).strip()
        nums = _parse_numbers(row_tail)

        raw_values: dict[str, str] = {"_source_section": "2A", "_region": "SOUTHERN"}
        if date_mismatch:
            raw_values["_date_mismatch"] = f"printed={printed_date},manifest={data_date}"

        if len(nums) >= 12:
            raw_values["energy_supplied_mu"] = nums[10]   # DemandMet
            raw_values["energy_shortage_mu"] = nums[11]   # Shortage
            # No explicit requirement in SRLDC 2A
        elif len(nums) >= 2:
            raw_values["energy_supplied_mu"] = nums[-2]
            raw_values["energy_shortage_mu"] = nums[-1]

        # Section 2B: evening peak
        peak_row = _find_state_row(lines, alias, b_start if b_start != -1 else 0, b_end if b_end != -1 else len(lines))
        if peak_row:
            peak_tail = re.sub(re.escape(alias.upper()), '', peak_row.upper(), count=1).strip()
            peak_nums = _parse_numbers(peak_tail)
            if len(peak_nums) >= 2:
                raw_values["peak_demand_met_mw"] = peak_nums[0]
                raw_values["peak_shortage_mw"] = peak_nums[1]

        output.append(RawRow(
            file_id=file_id,
            source_code="SRLDC",
            data_date=data_date,
            sheet_or_page="page1",
            row_idx=0,
            raw_label=alias,
            raw_values=raw_values,
            parser_version=PARSER_VERSION,
        ))

    return output


def _parse_nrldc(path: Path, file_id: str, data_date: date) -> list[RawRow]:
    """
    NRLDC Daily Operation Report.

    Section 2A columns (after STATE name, 13 numbers):
    [0] Thermal  [1] Hydro  [2] Gas  [3] Solar  [4] Wind  [5] Others  [6] Total
    [7] DrawalSch  [8] ActDrawal  [9] UI
    [10] Requirement  [11] Shortage  [12] Consumption
    """
    settings = get_settings()
    alias_map = settings.states.alias_map.get("NRLDC", {})

    text = _get_page1_text(path)
    printed_date = _extract_printed_date(text)
    lines = text.split('\n')

    a_start, a_end = _find_section_boundary(
        lines,
        r"2\s*[\(\[]?\s*A\s*[\)\]]?.*[Ss]tate.*[Ll]oad",
        r"2\s*[\(\[]?\s*B\s*[\)\]]?",
    )
    b_start, b_end = _find_section_b_boundary(lines)

    output: list[RawRow] = []
    date_mismatch = printed_date is not None and printed_date != data_date

    for alias, state_code in alias_map.items():
        row_text = _find_state_row(lines, alias, a_start if a_start != -1 else 0, a_end if a_end != -1 else len(lines))
        if row_text is None:
            continue

        row_tail = re.sub(re.escape(alias.upper()), '', row_text.upper(), count=1).strip()
        nums = _parse_numbers(row_tail)

        raw_values: dict[str, str] = {"_source_section": "2A", "_region": "NORTHERN"}
        if date_mismatch:
            raw_values["_date_mismatch"] = f"printed={printed_date},manifest={data_date}"

        if len(nums) >= 13:
            raw_values["energy_requirement_mu"] = nums[10]  # Requirement (explicit!)
            raw_values["energy_shortage_mu"] = nums[11]     # Shortage
            raw_values["energy_supplied_mu"] = nums[12]     # Consumption
        elif len(nums) >= 3:
            raw_values["energy_requirement_mu"] = nums[-3]
            raw_values["energy_shortage_mu"] = nums[-2]
            raw_values["energy_supplied_mu"] = nums[-1]

        # Section 2B: evening peak
        peak_row = _find_state_row(lines, alias, b_start if b_start != -1 else 0, b_end if b_end != -1 else len(lines))
        if peak_row:
            # Filter out time tokens like "10:00", "18:15"
            peak_tail = re.sub(re.escape(alias.upper()), '', peak_row.upper(), count=1).strip()
            peak_tail_no_times = re.sub(r'\d{1,2}:\d{2}', '', peak_tail)
            peak_nums = _parse_numbers(peak_tail_no_times)
            if len(peak_nums) >= 2:
                raw_values["peak_demand_met_mw"] = peak_nums[0]
                raw_values["peak_shortage_mw"] = peak_nums[1]

        output.append(RawRow(
            file_id=file_id,
            source_code="NRLDC",
            data_date=data_date,
            sheet_or_page="page1",
            row_idx=0,
            raw_label=alias,
            raw_values=raw_values,
            parser_version=PARSER_VERSION,
        ))

    return output


def _parse_wrldc(path: Path, file_id: str, data_date: date) -> list[RawRow]:
    """
    WRLDC Daily Operation Report (bilingual — Hindi + English headers).

    Section 2A columns (after STATE name, 14 numbers):
    [0] THERMAL  [1] HYDRO  [2] Gas  [3] WIND  [4] SOLAR  [5] OTHERS  [6] TOTAL
    [7] NetSCH  [8] Drawal  [9] UI  [10] Availability
    [11] Requirement  [12] Shortage  [13] Consumption
    """
    settings = get_settings()
    alias_map = settings.states.alias_map.get("WRLDC", {})

    text = _get_page1_text(path)
    cleaned_text = _clean(text)
    printed_date = _extract_printed_date(cleaned_text)
    lines = cleaned_text.split('\n')

    a_start, a_end = _find_section_boundary(
        lines,
        r"2\s*[\(\[]?\s*A\s*[\)\]]?.*[Ll]oad",
        r"2\s*[\(\[]?\s*B\s*[\)\]]?",
    )
    b_start, b_end = _find_section_b_boundary(lines)

    output: list[RawRow] = []
    date_mismatch = printed_date is not None and printed_date != data_date

    for alias, state_code in alias_map.items():
        row_text = _find_state_row(lines, alias, a_start if a_start != -1 else 0, a_end if a_end != -1 else len(lines))
        if row_text is None:
            continue

        row_tail = re.sub(re.escape(alias.upper()), '', row_text.upper(), count=1).strip()
        nums = _parse_numbers(row_tail)

        raw_values: dict[str, str] = {"_source_section": "2A", "_region": "WESTERN"}
        if date_mismatch:
            raw_values["_date_mismatch"] = f"printed={printed_date},manifest={data_date}"

        if len(nums) >= 14:
            raw_values["energy_requirement_mu"] = nums[11]  # Requirement (explicit!)
            raw_values["energy_shortage_mu"] = nums[12]     # Shortage
            raw_values["energy_supplied_mu"] = nums[13]     # Consumption
        elif len(nums) >= 3:
            raw_values["energy_requirement_mu"] = nums[-3]
            raw_values["energy_shortage_mu"] = nums[-2]
            raw_values["energy_supplied_mu"] = nums[-1]

        # Section 2B: evening peak (may contain "-" for missing)
        peak_row = _find_state_row(lines, alias, b_start if b_start != -1 else 0, b_end if b_end != -1 else len(lines))
        if peak_row:
            peak_tail = re.sub(re.escape(alias.upper()), '', peak_row.upper(), count=1).strip()
            # Replace lone '-' with nothing (missing value placeholder in WRLDC)
            peak_tail_clean = re.sub(r'(?<!\d)-(?!\d)', ' ', peak_tail)
            peak_nums = _parse_numbers(peak_tail_clean)
            if len(peak_nums) >= 2:
                raw_values["peak_demand_met_mw"] = peak_nums[0]
                raw_values["peak_shortage_mw"] = peak_nums[1]

        output.append(RawRow(
            file_id=file_id,
            source_code="WRLDC",
            data_date=data_date,
            sheet_or_page="page1",
            row_idx=0,
            raw_label=alias,
            raw_values=raw_values,
            parser_version=PARSER_VERSION,
        ))

    return output


# ── Public entry point ────────────────────────────────────────────────────────

def parse(path: Path, source_code: str, file_id: str, data_date: date) -> list[RawRow]:
    """
    Dispatch to the correct per-source parser.
    """
    if source_code == "SRLDC":
        return _parse_srldc(path, file_id, data_date)
    elif source_code == "NRLDC":
        return _parse_nrldc(path, file_id, data_date)
    elif source_code == "WRLDC":
        return _parse_wrldc(path, file_id, data_date)
    else:
        raise ValueError(f"Unknown RLDC source_code: {source_code!r}")
