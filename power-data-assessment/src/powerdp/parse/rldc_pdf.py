"""
RLDC Daily PSP PDF parser — covers WRLDC, NRLDC, SRLDC.

Each RLDC formats its PDF slightly differently.  We dispatch on source_code
and fall back to a generic table scan.  pdfplumber is the primary tool;
camelot is imported lazily as a fallback.
"""

from __future__ import annotations

import re
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pdfplumber

from powerdp.models import RawRow
from powerdp.parse.labels import normalise, resolve_rldc_label, is_region_header

PARSER_VERSION = "rldc_pdf_v1"


def _extract_printed_date(text: str) -> date | None:
    """Scan PDF text for a date string; return data_date = printed − 1."""
    # Patterns: "09/10/2026", "09-10-2026", "09.10.2026", "09 Oct 2026"
    patterns = [
        r"(\d{1,2})[/\-\.](\d{1,2})[/\-\.](\d{4})",
        r"(\d{1,2})\s+([A-Za-z]{3})\s+(\d{4})",
    ]
    months = {
        "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
        "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
    }
    for pat in patterns:
        m = re.search(pat, text)
        if m:
            g = m.groups()
            try:
                if g[1].isalpha():
                    d_num, mo, yr = int(g[0]), months.get(g[1].upper(), 0), int(g[2])
                else:
                    d_num, mo, yr = int(g[0]), int(g[1]), int(g[2])
                return date(yr, mo, d_num) - timedelta(days=1)
            except (ValueError, KeyError):
                continue
    return None


def _tables_from_pdf(path: Path) -> list[list[list[str]]]:
    """Extract all tables from PDF using pdfplumber."""
    tables: list[list[list[str]]] = []
    with pdfplumber.open(str(path)) as pdf:
        for page in pdf.pages:
            extracted = page.extract_tables()
            if extracted:
                tables.extend(extracted)
    return tables


def _tables_from_pdf_camelot(path: Path) -> list[list[list[str]]]:
    """Fallback: extract tables with camelot (optional dependency)."""
    try:
        import camelot  # type: ignore[import-untyped]
        tables = camelot.read_pdf(str(path), pages="all", flavor="lattice")
        result: list[list[list[str]]] = []
        for t in tables:
            df = t.df
            result.append([list(row) for row in df.values])
        return result
    except ImportError:
        return []


def _normalise_cell(v: Any) -> str:
    if v is None:
        return ""
    return str(v).strip().replace("\n", " ")


def _find_state_table(
    tables: list[list[list[str]]],
) -> tuple[list[list[str]], dict[str, int]] | None:
    """
    Identify which table contains state-level energy/demand data.
    Returns (rows, col_map) where col_map maps field → column index.
    """
    for table in tables:
        if not table:
            continue
        # Scan rows for a header containing recognisable RLDC labels
        for row_idx, row in enumerate(table):
            col_map: dict[str, int] = {}
            for col_idx, cell in enumerate(row):
                label = _normalise_cell(cell)
                field = resolve_rldc_label(label)
                if field:
                    col_map[field] = col_idx
                # State-name column heuristics
                if normalise(label) in {"STATE", "STATES", "UTILITY", "UTILITIES"}:
                    col_map["_state_label"] = col_idx

            # Need at least energy_supplied_mu + state label
            if "energy_supplied_mu" in col_map and "_state_label" in col_map:
                return table[row_idx:], col_map  # return from header row onward

    return None


def _parse_tables(
    tables: list[list[list[str]]],
    source_code: str,
    file_id: str,
    data_date: date,
) -> list[RawRow]:
    result_data = _find_state_table(tables)
    if result_data is None:
        return []

    rows, col_map = result_data
    output: list[RawRow] = []
    current_region = ""

    from powerdp.config import get_settings
    non_state = {normalise(p) for p in get_settings().states.non_state_patterns}

    for row_idx, row in enumerate(rows[1:], start=1):  # skip header row
        if not any(_normalise_cell(c) for c in row):
            continue

        # Detect region row
        for col_idx, cell in enumerate(row[:5]):
            cell_text = _normalise_cell(cell)
            if is_region_header(cell_text):
                current_region = normalise(cell_text)
                break

        state_col = col_map.get("_state_label", 0)
        raw_state = _normalise_cell(row[state_col]) if state_col < len(row) else ""
        if not raw_state or raw_state.isdigit():
            continue
        if any(pat in normalise(raw_state) for pat in non_state):
            continue

        raw_values: dict[str, str] = {"_region": current_region}
        for field, col_idx in col_map.items():
            if col_idx < len(row):
                raw_values[field] = _normalise_cell(row[col_idx])

        output.append(
            RawRow(
                file_id=file_id,
                source_code=source_code,
                data_date=data_date,
                sheet_or_page="pdf",
                row_idx=row_idx,
                raw_label=raw_state,
                raw_values=raw_values,
                parser_version=PARSER_VERSION,
            )
        )

    return output


def parse(path: Path, source_code: str, file_id: str, data_date: date) -> list[RawRow]:
    """
    Parse one RLDC daily PSP PDF.  Returns list[RawRow].
    Falls back to camelot if pdfplumber extracts no tables.
    """
    tables = _tables_from_pdf(path)
    if not tables:
        tables = _tables_from_pdf_camelot(path)
    if not tables:
        raise ValueError(f"No tables extracted from {path}")

    # Verify date if extractable from PDF text
    with pdfplumber.open(str(path)) as pdf:
        full_text = " ".join(
            page.extract_text() or "" for page in pdf.pages[:2]
        )
    printed_date = _extract_printed_date(full_text)

    rows = _parse_tables(tables, source_code, file_id, data_date)

    # Tag date mismatch on all rows
    if printed_date and printed_date != data_date:
        for row in rows:
            row.raw_values["_date_mismatch"] = f"printed={printed_date},manifest={data_date}"

    return rows
