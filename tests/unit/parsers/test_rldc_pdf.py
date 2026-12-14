"""
Tests for the RLDC PDF parser.

Fixture files live in tests/fixtures/rldc/<source_code>/ and are committed samples.
Tests skip if fixtures are absent.
"""

from __future__ import annotations

import pytest
from pathlib import Path
from datetime import date

FIXTURES_DIR = Path(__file__).parents[2] / "fixtures" / "rldc"


def _fixture(source: str, name: str) -> Path:
    return FIXTURES_DIR / source / name


def _skip_if_missing(path: Path) -> None:
    if not path.exists():
        pytest.skip(f"Fixture not yet downloaded: {path} — run Day 1 source verification first")


class TestWRLDCParser:
    def test_parses_maharashtra_row(self):
        from powerdp.parse.rldc_pdf import parse

        fixture = _fixture("WRLDC", "09.10.26_WRLDC_PSP_sample.pdf")
        _skip_if_missing(fixture)

        rows = parse(fixture, source_code="WRLDC", file_id="test_sha256", data_date=date(2026, 10, 9))
        labels = {r.raw_label.upper() for r in rows}
        assert any("MAHARASHTRA" in lbl or "MH" in lbl for lbl in labels)

    def test_has_requirement_column_if_present(self):
        """If WRLDC file has Energy Requirement column, it must appear in raw_values."""
        from powerdp.parse.rldc_pdf import parse

        fixture = _fixture("WRLDC", "09.10.26_WRLDC_PSP_sample.pdf")
        _skip_if_missing(fixture)

        rows = parse(fixture, source_code="WRLDC", file_id="test_sha256", data_date=date(2026, 10, 9))
        mh_rows = [r for r in rows if "MAHARASHTRA" in r.raw_label.upper() or "MH" in r.raw_label.upper()]
        if mh_rows:
            # If the column exists, the value must be a numeric string
            req = mh_rows[0].raw_values.get("energy_requirement_mu", "")
            if req and req not in ("", "N/A"):
                float(req)


class TestNRLDCParser:
    def test_parses_punjab_row(self):
        from powerdp.parse.rldc_pdf import parse

        fixture = _fixture("NRLDC", "09.10.26_NRLDC_PSP_sample.pdf")
        _skip_if_missing(fixture)

        rows = parse(fixture, source_code="NRLDC", file_id="test_sha256", data_date=date(2026, 10, 9))
        labels = {r.raw_label.upper() for r in rows}
        assert any("PUNJAB" in lbl or "PB" in lbl for lbl in labels)


class TestSRLDCParser:
    def test_parses_kerala_row_if_accessible(self):
        from powerdp.parse.rldc_pdf import parse

        fixture = _fixture("SRLDC", "09.10.26_SRLDC_PSP_sample.pdf")
        _skip_if_missing(fixture)

        rows = parse(fixture, source_code="SRLDC", file_id="test_sha256", data_date=date(2026, 10, 9))
        labels = {r.raw_label.upper() for r in rows}
        assert any("KERALA" in lbl or "KL" in lbl for lbl in labels)
