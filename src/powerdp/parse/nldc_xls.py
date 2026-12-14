"""
NLDC Daily PSP XLS/XLSX parser.

Layout (section C: "Power Supply Position in States"):
- Each region block has a region-name row (merged cell, middle row of block).
- Then a header row with column labels.
- Then one state row per state in the region.
- Non-state entities (Railways, DVC, Bulk Consumer) are mixed in.

We parse by:
1. Locating section C header row (contains "Energy Met" or similar).
2. Reading column positions from that header row.
3. Walking rows; detecting region-name rows by text; forward-filling region.
4. Skipping non-state entities via patterns in states.yaml.
"""

from __future__ import annotations

import re
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import xlrd
import openpyxl
from openpyxl.cell import MergedCell

from powerdp.config import get_settings
from powerdp.models import RawRow
from powerdp.parse.labels import (
    normalise,
    resolve_nldc_label,
    is_region_header,
    NLDC_LABEL_VARIANTS,
)

PARSER_VERSION = "nldc_xls_v1"

# Columns we always capture (even if not in NLDC_LABEL_VARIANTS)
_ALWAYS_CAPTURE = {"STATE", "STATES", "SL.NO", "SL NO", "REGION"}


def _open_sheet(path: Path) -> tuple[list[list[Any]], str]:
    """
    Return (rows_as_list_of_lists, sheet_name).
    Rows are lists of raw cell values (strings or numbers).
    Handles both .xls (xlrd) and .xlsx (openpyxl).
    """
    suffix = path.suffix.lower()

    if suffix == ".xls":
        wb = xlrd.open_workbook(str(path))
        # Find section C sheet — typically named 'Sheet1' or 'PSP' or similar
        sheet = wb.sheets()[0]
        rows = [
            [sheet.cell_value(r, c) for c in range(sheet.ncols)]
            for r in range(sheet.nrows)
        ]
        return rows, sheet.name

    # .xlsx
    wb_xl = openpyxl.load_workbook(str(path), data_only=True, read_only=False)
    sheet_xl = wb_xl.active or wb_xl.worksheets[0]
    rows = []
    for row in sheet_xl.iter_rows(values_only=True):
        rows.append([v if v is not None else "" for v in row])
    return rows, sheet_xl.title or "Sheet1"


def _extract_printed_date(rows: list[list[Any]]) -> date | None:
    """
    Scan the first 10 rows for a printed date like "Date of Reporting: 10.10.2026".
    Data date = printed date − 1 day.
    """
    for row in rows[:10]:
        for cell in row:
            s = str(cell).strip()
            m = re.search(r"(\d{1,2})[./](\d{1,2})[./](\d{2,4})", s)
            if m:
                d_num, mo, yr = int(m.group(1)), int(m.group(2)), int(m.group(3))
                if yr < 100:
                    yr += 2000
                try:
                    printed = date(yr, mo, d_num)
                    return printed - timedelta(days=1)
                except ValueError:
                    continue
    return None


def _find_header_row(rows: list[list[Any]]) -> tuple[int, dict[str, int]] | None:
    """
    Find the row index of the state table header and map field → column index.
    Returns None if not found.
    """
    for row_idx, row in enumerate(rows):
        normalised = [normalise(str(c)) for c in row]
        col_map: dict[str, int] = {}
        found_target = False

        for col_idx, label in enumerate(normalised):
            field = resolve_nldc_label(label)
            if field:
                col_map[field] = col_idx
                found_target = True
            # Always capture the state-name column
            if label in _ALWAYS_CAPTURE:
                col_map["_state_label"] = col_idx

        # We need at least energy_supplied_mu + a state-label col to be useful
        if found_target and "energy_supplied_mu" in col_map and "_state_label" in col_map:
            return row_idx, col_map

    return None


def _cell_to_str(v: Any) -> str:
    if isinstance(v, float):
        # xlrd returns numbers as float; strip .0 for integers
        return str(int(v)) if v == int(v) else str(v)
    return str(v).strip()


def parse(path: Path, file_id: str, data_date: date) -> list[RawRow]:
    """
    Parse one NLDC XLS/XLSX file.  Returns one RawRow per (state, region) pair.
    Unknown state labels are included with raw_label preserved — alias resolution
    happens in silver.
    """
    settings = get_settings()
    non_state = {normalise(p) for p in settings.states.non_state_patterns}

    rows, sheet_name = _open_sheet(path)
    printed_date = _extract_printed_date(rows)

    # Warn if printed date doesn't match manifest data_date (DQ check 2)
    # We don't raise here — record and let the DQ layer decide.
    date_mismatch = printed_date is not None and printed_date != data_date

    result = _find_header_row(rows)
    if result is None:
        raise ValueError(f"Could not locate state table header in {path}")
    header_row_idx, col_map = result

    output: list[RawRow] = []
    current_region = ""

    for row_idx in range(header_row_idx + 1, len(rows)):
        row = rows[row_idx]
        if not any(str(c).strip() for c in row):
            continue  # blank row

        # Check for region header (merged cell carrying region name)
        # Region label is typically in the first few columns
        for col in range(min(5, len(row))):
            cell_text = str(row[col]).strip()
            if cell_text and is_region_header(cell_text):
                current_region = normalise(cell_text)
                break

        # Extract state label
        state_col = col_map.get("_state_label", 0)
        raw_state = str(row[state_col]).strip() if state_col < len(row) else ""
        if not raw_state or raw_state.isdigit():
            continue  # serial number row or blank

        # Skip non-state entities
        if any(pat in normalise(raw_state) for pat in non_state):
            continue

        # Build raw_values dict: field → cell string
        raw_values: dict[str, str] = {"_region": current_region}
        for field, col_idx in col_map.items():
            if col_idx < len(row):
                raw_values[field] = _cell_to_str(row[col_idx])

        # Tag date mismatch
        if date_mismatch:
            raw_values["_date_mismatch"] = f"printed={printed_date},manifest={data_date}"

        output.append(
            RawRow(
                file_id=file_id,
                source_code="NLDC",
                data_date=data_date,
                sheet_or_page=sheet_name,
                row_idx=row_idx,
                raw_label=raw_state,
                raw_values=raw_values,
                parser_version=PARSER_VERSION,
            )
        )

    return output
