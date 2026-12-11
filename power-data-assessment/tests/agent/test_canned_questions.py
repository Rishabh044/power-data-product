"""
Canned-question evaluation for the agent tools layer.

These tests verify that tool functions return structurally correct responses
with the right fields — they don't call the LLM.
Tests skip if gold data has not been built yet.
"""

from __future__ import annotations

import pytest
from datetime import date
from pathlib import Path

DATA_DIR = Path("data")
GOLD_PATH = DATA_DIR / "gold" / "fact_state_daily_power"


def _gold_available() -> bool:
    return GOLD_PATH.exists()


@pytest.fixture
def data_dir():
    if not _gold_available():
        pytest.skip("Gold table not built. Run `make all` first.")
    return DATA_DIR


@pytest.mark.agent
class TestGetStateDaily:
    def test_punjab_shortage_window(self, data_dir):
        from powerdp.agent.tools import StateDailyInput, get_state_daily
        inp = StateDailyInput(
            state="IN-PB",
            start_date=date(2026, 10, 9),
            end_date=date(2026, 10, 15),
            metrics=["energy_supplied_mu", "energy_shortage_mu", "energy_shortage_pct"],
        )
        result = get_state_daily(inp, data_dir)
        assert "data" in result
        assert "note" in result
        # Must include source metadata on every row
        for row in result["data"]:
            assert "source_code" in row
            assert "source_version" in row
            assert "quality_flags" in row

    def test_maharashtra_peak_metrics(self, data_dir):
        from powerdp.agent.tools import StateDailyInput, get_state_daily
        inp = StateDailyInput(
            state="IN-MH",
            start_date=date(2026, 10, 9),
            end_date=date(2026, 10, 15),
            metrics=["peak_demand_mw", "peak_demand_met_mw", "peak_shortage_mw"],
        )
        result = get_state_daily(inp, data_dir)
        assert "data" in result

    def test_invalid_state_raises(self, data_dir):
        from powerdp.agent.tools import StateDailyInput
        with pytest.raises(Exception):
            StateDailyInput(
                state="IN-TN",  # not in curated dataset
                start_date=date(2026, 10, 9),
                end_date=date(2026, 10, 15),
                metrics=["energy_supplied_mu"],
            )

    def test_invalid_metric_raises(self, data_dir):
        from powerdp.agent.tools import StateDailyInput
        with pytest.raises(Exception):
            StateDailyInput(
                state="IN-MH",
                start_date=date(2026, 10, 9),
                end_date=date(2026, 10, 15),
                metrics=["nonexistent_column"],
            )


@pytest.mark.agent
class TestGetQualityNotes:
    def test_returns_limitations_always(self, data_dir):
        from powerdp.agent.tools import QualityNotesInput, get_quality_notes
        inp = QualityNotesInput(
            state="IN-KL",
            start_date=date(2026, 10, 9),
            end_date=date(2026, 10, 15),
        )
        result = get_quality_notes(inp, data_dir)
        assert "known_limitations" in result
        # Kerala should mention SRLDC access risk
        limitations_text = " ".join(result["known_limitations"])
        assert "SRLDC" in limitations_text or "IP" in limitations_text

    def test_punjab_mentions_derived_requirement(self, data_dir):
        from powerdp.agent.tools import QualityNotesInput, get_quality_notes
        inp = QualityNotesInput(
            state="IN-PB",
            start_date=date(2026, 10, 9),
            end_date=date(2026, 10, 15),
        )
        result = get_quality_notes(inp, data_dir)
        text = " ".join(result["known_limitations"])
        assert "derived" in text.lower() or "requirement" in text.lower()


@pytest.mark.agent
class TestCompareSources:
    def test_maharashtra_cross_source(self, data_dir):
        from powerdp.agent.tools import CompareSourcesInput, compare_sources
        inp = CompareSourcesInput(state="IN-MH", data_date=date(2026, 10, 12))
        result = compare_sources(inp, data_dir)
        assert "observations" in result
        assert "note" in result
        # Note must mention derived requirement
        assert "derived" in result["note"].lower()
