# Data Dictionary — `gold.fact_state_daily_power`

Grain: one row per `(state_code, data_date)`. `is_current = true` rows are the
latest reconciled version. Historical versions are retained via SCD2.

## Dimensions

| Column | Type | Description |
|---|---|---|
| `state_code` | STRING | ISO 3166-2:IN code — `IN-MH`, `IN-PB`, `IN-KL` |
| `data_date` | DATE | The calendar day the measurements cover |

## Energy metrics (MU = Million Units = GWh = 10⁶ kWh)

| Column | Type | Null | Derivation | Source field |
|---|---|---|---|---|
| `energy_requirement_mu` | DECIMAL(10,3) | YES | **Derived** = `energy_supplied_mu + energy_shortage_mu` | NLDC has no requirement column |
| `energy_supplied_mu` | DECIMAL(10,3) | YES | Direct | NLDC "Energy Met (MU)" |
| `energy_shortage_mu` | DECIMAL(10,3) | YES | Direct; NULL ≠ 0 | NLDC "Energy Shortage (MU)" |
| `energy_shortage_pct` | DECIMAL(6,3) | YES | Derived = `shortage / requirement × 100` | — |

> **Note:** `energy_requirement_mu` being derived means it assumes NLDC
> "Energy Shortage" captures all unmet demand. Load shedding not reported
> by states is invisible. `is_requirement_derived = true` on all NLDC rows.

## Peak metrics (MW = Megawatts)

| Column | Type | Null | Notes |
|---|---|---|---|
| `peak_demand_mw` | DECIMAL(10,1) | YES | Derived = `peak_demand_met_mw + peak_shortage_mw` |
| `peak_demand_met_mw` | DECIMAL(10,1) | YES | NLDC "Max.Demand met during the day (MW)" — daily maximum |
| `peak_shortage_mw` | DECIMAL(10,1) | YES | NLDC "Shortage during maximum Demand (MW)" |

## Derivation flags

| Column | Type | Description |
|---|---|---|
| `is_requirement_derived` | BOOLEAN | `true` for all NLDC rows; `false` only if RLDC provided requirement directly |
| `is_peak_demand_derived` | BOOLEAN | Always `true` — `peak_demand_mw` = met + shortage |

## Source provenance

| Column | Type | Description |
|---|---|---|
| `source_code` | STRING | Winning source: `NLDC`, `WRLDC`, `NRLDC`, `SRLDC` |
| `source_file_id` | STRING | SHA-256 of the source file (FK → `audit.file_manifest`) |
| `source_version` | INT | Version rank within (source, data_date); 1 = first upload |
| `is_fallback` | BOOLEAN | `true` if NLDC was absent and RLDC was used as fallback |

## Cross-source check

| Column | Type | Description |
|---|---|---|
| `secondary_source_code` | STRING | Region-matched RLDC code |
| `secondary_energy_supplied_mu` | DECIMAL(10,3) | RLDC's energy met value |
| `rldc_energy_requirement_mu` | DECIMAL(10,3) | RLDC's direct requirement (if available); validates derivation |
| `cross_source_delta_pct` | DECIMAL(6,3) | `abs(NLDC_met - RLDC_met) / NLDC_met × 100` |

## Quality

| Column | Type | Values | Description |
|---|---|---|---|
| `quality_status` | STRING | `PASS`, `WARN`, `FAIL_QUARANTINED`, `MISSING` | Overall status for this row |
| `quality_flags` | ARRAY<STRING> | — | Individual flags, e.g. `cross_source_delta>3pct`, `REVISED`, `date_mismatch` |

## SCD2 / bitemporal

| Column | Type | Description |
|---|---|---|
| `valid_from_ts` | TIMESTAMP | When this version was first loaded (UTC) |
| `valid_to_ts` | TIMESTAMP | When this version was superseded; NULL if still current |
| `is_current` | BOOLEAN | `true` for the most recent version |

## Audit

| Column | Type | Description |
|---|---|---|
| `pipeline_run_id` | STRING | UUID of the pipeline run that wrote this row |
| `ingested_at` | TIMESTAMP | Write timestamp (UTC) |

---

## `audit.file_manifest`

| Column | Description |
|---|---|
| `file_id` | SHA-256 hex of downloaded bytes — primary key |
| `source_code` | `NLDC`, `WRLDC`, `NRLDC`, `SRLDC` |
| `url` | Download URL |
| `local_path` | Path on disk |
| `http_status` | HTTP response code; NULL for listing failures |
| `bytes` | File size in bytes; NULL for failed downloads |
| `retrieved_at_utc` | Download timestamp |
| `data_date` | Date the file covers (NULL for failures) |
| `version_rank` | 1 = first upload for this (source, data_date) |
| `superseded_by` | SHA-256 of the newer version that replaced this one |
| `error` | Error code if download failed: `http_404`, `too_small`, `html_response`, `no_listing_entry`, etc. |
