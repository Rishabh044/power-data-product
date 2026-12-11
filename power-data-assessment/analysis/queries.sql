-- Analysis queries for the power data product
-- Run against gold Parquet export with DuckDB, or against the Delta table with Spark SQL.
--
-- To run with DuckDB:
--   duckdb -c "CREATE VIEW gold AS SELECT * FROM read_parquet('data/export/gold_fact_state_daily_power.parquet') WHERE is_current; <query>"

-- ── Q1: Daily energy shortage % by state ─────────────────────────────────────
-- Shows which states had the most acute energy shortages across the window.
SELECT
    state_code,
    data_date,
    energy_supplied_mu,
    energy_shortage_mu,
    energy_shortage_pct,
    source_code,
    quality_status
FROM gold
ORDER BY state_code, data_date;


-- ── Q2: Peak vs energy shortage contrast ─────────────────────────────────────
-- peak_shortage_pct vs energy_shortage_pct distinguishes evening-peak capacity
-- deficits from all-day energy deficits (Punjab vs Kerala pattern).
SELECT
    state_code,
    data_date,
    energy_shortage_pct,
    CASE
        WHEN peak_demand_mw > 0
        THEN ROUND(peak_shortage_mw / peak_demand_mw * 100, 3)
    END AS peak_shortage_pct,
    energy_shortage_mu,
    peak_shortage_mw,
    source_code
FROM gold
ORDER BY state_code, data_date;


-- ── Q3: Cross-source variance (NLDC vs RLDC) ─────────────────────────────────
-- Rows where NLDC and RLDC energy met differ by more than the warn threshold.
SELECT
    state_code,
    data_date,
    energy_supplied_mu              AS nldc_energy_supplied_mu,
    secondary_energy_supplied_mu    AS rldc_energy_supplied_mu,
    secondary_source_code           AS rldc_source,
    cross_source_delta_pct,
    quality_flags
FROM gold
WHERE cross_source_delta_pct IS NOT NULL
ORDER BY cross_source_delta_pct DESC NULLS LAST;


-- ── Q4: RLDC-based requirement validation ─────────────────────────────────────
-- If RLDC provided an explicit requirement, compare it to the NLDC-derived value.
-- A large delta indicates the derivation assumption may undercount unmet demand.
SELECT
    state_code,
    data_date,
    energy_requirement_mu               AS nldc_derived_requirement_mu,
    rldc_energy_requirement_mu,
    ROUND(
        ABS(rldc_energy_requirement_mu - energy_requirement_mu)
        / NULLIF(rldc_energy_requirement_mu, 0) * 100, 3
    )                                   AS requirement_delta_pct,
    source_code,
    secondary_source_code
FROM gold
WHERE rldc_energy_requirement_mu IS NOT NULL
ORDER BY requirement_delta_pct DESC NULLS LAST;


-- ── Q5: Data completeness heatmap ────────────────────────────────────────────
SELECT
    state_code,
    data_date,
    quality_status,
    source_code,
    is_fallback,
    array_to_string(quality_flags, ', ') AS flags
FROM gold
ORDER BY state_code, data_date;


-- ── Q6: Corrections detected (REVISED flag) ──────────────────────────────────
SELECT
    state_code,
    data_date,
    source_version,
    valid_from_ts,
    valid_to_ts,
    is_current,
    array_to_string(quality_flags, ', ') AS flags
FROM gold
WHERE array_contains(quality_flags, 'REVISED')
   OR NOT is_current
ORDER BY state_code, data_date, valid_from_ts;


-- ── Q7: 7-day summary by state ───────────────────────────────────────────────
SELECT
    state_code,
    COUNT(*) AS days,
    ROUND(SUM(energy_supplied_mu), 1)   AS total_energy_supplied_mu,
    ROUND(SUM(energy_shortage_mu), 1)   AS total_energy_shortage_mu,
    ROUND(AVG(energy_shortage_pct), 2)  AS avg_shortage_pct,
    MAX(peak_shortage_mw)               AS max_peak_shortage_mw,
    COUNT(CASE WHEN energy_shortage_mu > 0 THEN 1 END) AS shortage_days
FROM gold
GROUP BY state_code
ORDER BY state_code;
