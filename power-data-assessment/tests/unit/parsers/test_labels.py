"""Tests for label normalisation and variant resolution."""

import pytest
from powerdp.parse.labels import normalise, resolve_nldc_label, resolve_rldc_label, is_region_header


class TestNormalise:
    def test_strips_and_uppercases(self):
        assert normalise("  energy met (MU)  ") == "ENERGY MET (MU)"

    def test_collapses_whitespace(self):
        assert normalise("max.  demand   met (MW)") == "MAX. DEMAND MET (MW)"


class TestNLDCLabelResolution:
    @pytest.mark.parametrize("raw,expected", [
        ("Energy Met (MU)", "energy_supplied_mu"),
        ("ENERGY MET(MU)", "energy_supplied_mu"),
        ("Energy Shortage (MU)", "energy_shortage_mu"),
        ("Shortage (MU)", "energy_shortage_mu"),
        ("Max.Demand met during the day (MW)", "peak_demand_met_mw"),
        ("Shortage during maximum Demand (MW)", "peak_shortage_mw"),
        ("Peak Shortage (MW)", "peak_shortage_mw"),        # 2023 label
        ("Drawal Schedule (MU)", "drawal_schedule_mu"),
        ("OD(+)/UD(-) (MU)", "od_ud_mu"),
    ])
    def test_known_labels(self, raw: str, expected: str):
        assert resolve_nldc_label(raw) == expected

    def test_unknown_label_returns_none(self):
        assert resolve_nldc_label("Some random header") is None


class TestRLDCLabelResolution:
    @pytest.mark.parametrize("raw,expected", [
        ("Energy Requirement (MU)", "energy_requirement_mu"),
        ("Requirement (MU)", "energy_requirement_mu"),
        ("Energy Supplied (MU)", "energy_supplied_mu"),
        ("Maximum Demand Met (MW)", "peak_demand_met_mw"),
        ("Peak Shortage (MW)", "peak_shortage_mw"),
    ])
    def test_known_labels(self, raw: str, expected: str):
        assert resolve_rldc_label(raw) == expected


class TestRegionHeader:
    @pytest.mark.parametrize("raw", [
        "Northern Region", "WESTERN REGION", "NR", "WR", "SR", "ER", "NER",
    ])
    def test_is_region(self, raw: str):
        assert is_region_header(raw)

    def test_non_region(self):
        assert not is_region_header("Maharashtra")
        assert not is_region_header("Energy Met (MU)")
