# Known Limitations

## 1. Derived energy requirement (NLDC)

**What:** `energy_requirement_mu` for NLDC rows is derived as `supplied + shortage`.
NLDC does not publish a "requirement" column in its state table.

**Implication:** If a state's utilities under-report load shedding to the NLDC,
the derived requirement will undercount true demand. The figure is equivalent
to the CEA convention ("Energy Requirement = Energy Supplied + Energy not Supplied").

**Signal in data:** `is_requirement_derived = true` on all NLDC rows.
If `rldc_energy_requirement_mu` is populated (WRLDC-sourced rows for Maharashtra),
`requirement_delta_pct` in `analysis/queries.sql` measures the gap.

## 2. SRLDC access (Kerala cross-check)

**What:** The SRLDC portal (`dailyreport.srldc.in`) implemented IP whitelisting per
the SRPC 243rd OCC (October 2026). Automated access from public IPs may be blocked.

**Implication:** Kerala (`IN-KL`) may have no RLDC cross-check rows in silver.
`cross_source_delta_pct` will be NULL for Kerala rows, and `secondary_source_code`
will be NULL.

**Signal in data:** Kerala rows with `secondary_source_code IS NULL`.
`docs/source_registry.md` documents the access note for SRLDC.

**Workaround:** Manual download from a whitelisted IP. Files can be placed in
`samples/v1/SRLDC/<date>/` and the pipeline re-run in offline mode.

## 3. RLDC format variation (Day 1 verification required)

**What:** WRLDC, NRLDC and SRLDC format their daily PSP PDFs differently. The parser
(`parse/rldc_pdf.py`) dispatches on `source_code` and falls back to a generic table scan.

**Implication:** Until Day 1 source verification confirms the actual column layouts,
some RLDC rows may have NULL metric values despite the file being successfully parsed.
Check `silver.quarantine` for `alias_resolution` and `non_negativity` failures.

**Signal:** Parser tests in `tests/unit/parsers/test_rldc_pdf.py` will skip until
fixtures are populated.

## 4. NLDC listing API is undocumented

**What:** The Grid-India listing API (`webapi.grid-india.in/api/v1/file`) is not
documented publicly. Its shape was verified by a third-party scraper in November 2026.

**Implication:** The API may change without notice. The pipeline stores listing
responses in `bronze/raw_files/` and can operate in `--offline` mode against
committed `samples/`.

## 5. Grid-India licence

**What:** Grid-India's website does not state an open data licence.

**Implication:** Committed `samples/` are for reproducibility only. Any redistribution
of the downloaded files requires legal clearance. Where the same data appears on
`data.gov.in`, the Government Open Data Licence – India (GODL) applies
(attribution: provider, source, licence URL).

## 6. NLDC header label drift

**What:** Column labels in the NLDC state table have changed across years.
"Peak Shortage (MW)" (2023) became "Shortage during maximum Demand (MW)" (2026).

**Mitigation:** `parse/labels.py` resolves by normalised label text, never column
position. `NLDC_LABEL_VARIANTS` lists all known variants. Unknown new columns produce
a `schema_drift` WARN in `audit.dq_results`.

## 7. Non-state entities in NLDC

**What:** The NLDC table includes rows for Railways, DVC, Bulk Consumers, and
Damodar Valley Corporation alongside states.

**Mitigation:** These are routed to `silver.non_state_entity` via the
`non_state_patterns` list in `conf/states.yaml`. They are never promoted to gold.

## 8. J&K and Ladakh combined

**What:** Jammu & Kashmir and Ladakh are reported as a single control area in NLDC.
They are not in this dataset's scope.

## 9. Aggregator-informed state selection

**What:** Shortage statistics for state selection (Section 4 of the design) used
`energymap.in` aggregator data as a proxy. Aggregators may misassign dates or
restate values.

**Mitigation:** The Day 1 profiling step re-verifies shortage days against official
NLDC files. If the window lacks shortage days, it is documented as a gap.
