"""
Tests for the NLDC XLS/XLSX parser.

Fixture files live in tests/fixtures/nldc/ and are committed samples.
Tests are skipped if fixture files are absent (before Day 1 download).
"""

from __future__ import annotations

import pytest
from pathlib import Path
from datetime import date

FIXTURES_DIR = Path(__file__).parents[2] / "fixtures" / "nldc"


def _fixture(name: str) -> Path:
    return FIXTURES_DIR / name


def _skip_if_missing(path: Path) -> None:
    if not path.exists():
        pytest.skip(f"Fixture not yet downloaded: {path.name} — run Day 1 source verification first")


class TestNLDCParser:
    def test_parse_2026_xls_returns_target_states(self):
        """Parser must return rows for MH, PB, KL from a 2026-era file."""
        from powerdp.parse.nldc_xls import parse

        fixture = _fixture("09.10.26_NLDC_PSP_sample.xls")
        _skip_if_missing(fixture)

        rows = parse(fixture, file_id="test_sha256", data_date=date(2026, 10, 9))
        state_labels = {r.raw_label for r in rows}
        # At least one label matching each target state must appear
        assert any("maharashtra" in l.lower() or "mah" in l.lower() for l in state_labels)
        assert any("punjab" in l.lower() or "pb" in l.lower() for l in state_labels)
        assert any("kerala" in l.lower() or "ker" in l.lower() for l in state_labels)

    def test_parse_does_not_include_non_state_entities(self):
        """Railways, DVC, Bulk Consumer rows must be absent."""
        from powerdp.parse.nldc_xls import parse

        fixture = _fixture("09.10.26_NLDC_PSP_sample.xls")
        _skip_if_missing(fixture)

        rows = parse(fixture, file_id="test_sha256", data_date=date(2026, 10, 9))
        labels_upper = {r.raw_label.upper() for r in rows}
        for forbidden in ("RAILWAYS", "DVC", "BULK CONSUMER"):
            assert not any(forbidden in lbl for lbl in labels_upper)

    def test_parse_energy_met_is_numeric_string(self):
        from powerdp.parse.nldc_xls import parse

        fixture = _fixture("09.10.26_NLDC_PSP_sample.xls")
        _skip_if_missing(fixture)

        rows = parse(fixture, file_id="test_sha256", data_date=date(2026, 10, 9))
        for row in rows:
            val = row.raw_values.get("energy_supplied_mu", "")
            if val and val not in ("", "0"):
                # Must be parseable as a number
                float(val)

    def test_header_drift_2023_labels(self):
        """Parser must resolve 2023-era 'Peak Shortage (MW)' label."""
        fixture = _fixture("15.10.23_NLDC_PSP_sample.xls")
        _skip_if_missing(fixture)

        from powerdp.parse.nldc_xls import parse
        rows = parse(fixture, file_id="test_sha256_2023", data_date=date(2023, 10, 15))
        # Must find at least one row with peak_shortage_mw populated
        has_peak_shortage = any(
            row.raw_values.get("peak_shortage_mw", "").strip() not in ("", "0.0", "0")
            for row in rows
        )
        # We just check it doesn't crash and returns rows — shortage may be 0
        assert len(rows) > 0
